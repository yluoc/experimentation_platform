"""The SQL analysis engine: DuckDB over the sink's Parquet (v2, phase 12).

Runs ``analysis/sql/NN_*.sql`` in order for one run date. All row-level work
and closed-form arithmetic happens in those files:

    00_inputs         parameter tables (registry, metric catalogue)
    01_events         read Parquet, prune date= partitions, dedupe by event_id
    02_exposure_table first exposure, variant, first conflicting exposure
    03_unit_metrics   per-unit cumulative metrics and pre-period covariates
    04_suffstats      per (experiment, variant, metric, as-of day) sums
    05_scorecard      means, effects, SEs, Welch df, statistics, SRM χ²

Python then does only what SQL can't (DECISIONS.md D71):

- distribution functions with scipy: p-values and CI quantiles (Student-t
  with the Welch df for mean metrics, normal for ratio metrics and relative
  lifts), and the χ² survival function for SRM;
- CUPED, mSPRT and Benjamini-Hochberg from the SQL sums, with the reference
  library ``analysis.stats``, and the guardrail verdicts.

The output rows have exactly ``analysis.results.RESULT_COLUMNS`` and are
written as ``date=D/{suffstats,results}.parquet``,
``summary.json``, temp-then-swap), so ``analysis.store`` loads them
unchanged. Parameters are always bound, never formatted into SQL.

DuckDB settings: ``ABP_DUCKDB_THREADS`` (default: all cores),
``ABP_DUCKDB_MEMORY_LIMIT`` (default: DuckDB's, 80% of RAM) and
``ABP_DUCKDB_TEMP`` (spill directory; default: a temporary directory).
"""

from __future__ import annotations

import datetime as dt
import math
import os
import re
import tempfile
import time
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

import duckdb
from scipy import stats as sps

from analysis import store
from analysis.metrics import METRICS, RAW_METRICS
from analysis.results import COLUMN_NAMES, RESULT_COLUMNS, Options, _decide, _f, _pre_scale
from analysis.spec import ExperimentSpec
from analysis.stats.cuped import CovariateSums, compare_cuped, fit
from analysis.stats.moments import check_precision, mean_var
from analysis.stats.msprt import always_valid_p, tau2_from_pre_mean
from analysis.stats.srm import SRM_ALPHA

SQL_DIR = Path(__file__).parent / "sql"


def sql_version() -> str:
    """A short hash of the stage files (``analysis/sql/*.sql``, in name order):
    which SQL produced a results row (provenance, migration 0007)."""
    import hashlib

    h = hashlib.sha256()
    for f in sorted(SQL_DIR.glob("*.sql")):
        h.update(f.name.encode() + b"\0" + f.read_bytes() + b"\0")
    return h.hexdigest()[:12]


def provenance(run_date: dt.date, input_fingerprint: str | None = None) -> dict:
    """The provenance columns of the results rows a run loads (analysis/store.py)."""
    return {
        "engine": "sql",
        "engine_version": f"duckdb {duckdb.__version__}",
        "sql_version": sql_version(),
        "run_date": run_date.isoformat(),
        "input_fingerprint": input_fingerprint,
    }


STAGES = sorted(p.name for p in SQL_DIR.glob("[0-9][0-9]_*.sql"))

SUFFSTATS_COLUMNS = [
    ("experiment_id", "BIGINT"),
    ("variant", "VARCHAR"),
    ("metric", "VARCHAR"),
    ("kind", "VARCHAR"),
    ("as_of_date", "DATE"),
    ("n", "BIGINT"),
    ("n_multi_variant", "BIGINT"),
    ("n_no_pre", "BIGINT"),
    *[
        (c, "DOUBLE")
        for c in ("sum_y", "sum_y2", "sum_x", "sum_x2", "sum_xy", "sum_d", "sum_d2", "sum_yd")
    ],
]
_DUCK_TYPES = {
    "bigint": "BIGINT",
    "text": "VARCHAR",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "double precision": "DOUBLE",
}
_PARAM = re.compile(r"\$([a-z_]+)")
_FILE_LISTS = ("exposure_files", "metric_files")


@dataclass
class SqlRun:
    """What one run produced: suffstats and results rows, timings, counts."""

    suffstats: list[dict]
    results: list[dict]
    summary: dict = field(default_factory=dict)
    con: duckdb.DuckDBPyConnection | None = None  # stage tables, for tests and inspection


def active_specs(specs: list[ExperimentSpec], run_date: dt.date) -> list[ExperimentSpec]:
    return [s for s in specs if s.as_of_dates(run_date)]


def read_range(specs: list[ExperimentSpec], run_date: dt.date) -> tuple[dt.date, dt.date]:
    """The date= partitions a run reads, inclusive: one day before the
    earliest pre-period (an event whose clock ran ahead of ingest can sit in
    an earlier partition) up to the run date."""
    lo = min(s.pre_start for s in specs).date() - dt.timedelta(days=1)
    return lo, run_date


def list_files(root: Path, topic: str, lo: dt.date, hi: dt.date) -> list[str]:
    """``<root>/<topic>/date=D/hour=H/*.parquet`` for D in [lo, hi], sorted.

    ``late/`` is a sibling of the topic directories, so it is never listed;
    a crashed writer's ``*.parquet.tmp`` does not match ``*.parquet``.
    """
    out = []
    for d in sorted(Path(root, topic).glob("date=*")):
        try:
            day = dt.date.fromisoformat(d.name.removeprefix("date="))
        except ValueError:
            continue
        if lo <= day <= hi:
            out += sorted(str(f) for f in d.glob("hour=*/*.parquet"))
    return out


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET preserve_insertion_order = false")
    if t := os.environ.get("ABP_DUCKDB_THREADS"):
        con.execute("SET threads = $t", {"t": int(t)})
    if m := os.environ.get("ABP_DUCKDB_MEMORY_LIMIT"):
        con.execute("SET memory_limit = $m", {"m": m})
    temp = os.environ.get("ABP_DUCKDB_TEMP") or tempfile.mkdtemp(prefix="abp-duckdb-")
    con.execute("SET temp_directory = $t", {"t": temp})
    return con


def statements(sql: str) -> list[str]:
    """Split a stage file into statements (``;`` at the end of a line)."""
    body = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
    return [s.strip() for s in re.split(r";\s*$", body, flags=re.M) if s.strip()]


def run_stage(con, name: str, params: dict) -> None:
    """Execute one ``analysis/sql`` file, binding the parameters each statement uses."""
    for stmt in statements((SQL_DIR / name).read_text()):
        used = set(_PARAM.findall(stmt))
        if any(k in used and not params[k] for k in _FILE_LISTS):
            continue  # nothing to read; the table stays empty
        con.execute(stmt, {k: params[k] for k in used})


def load_inputs(con, specs: list[ExperimentSpec], run_date: dt.date) -> None:
    """Fill the stage 0 tables from the registry and analysis.metrics."""
    run_stage(con, "00_inputs.sql", {})
    exps, variants, metrics = [], [], []
    for i, s in enumerate(specs):
        dates = s.as_of_dates(run_date)
        utc = lambda t: t.astimezone(dt.UTC).replace(tzinfo=None)  # noqa: E731
        exps.append(
            (
                s.experiment_id,
                s.unit_type,
                utc(s.started_at),
                utc(s.end(dates[-1])),
                utc(s.pre_start),
                dates[-1],
                i,
            )
        )
        variants += [
            (s.experiment_id, v.key, v.weight, v.is_control, j) for j, v in enumerate(s.variants)
        ]
        metrics += [(s.experiment_id, m, j) for j, m in enumerate(s.metrics)]
    con.executemany("INSERT INTO spec_experiments VALUES (?, ?, ?, ?, ?, ?, ?)", exps)
    con.executemany("INSERT INTO spec_variants VALUES (?, ?, ?, ?, ?)", variants)
    con.executemany("INSERT INTO spec_metrics VALUES (?, ?, ?)", metrics)
    con.executemany(
        "INSERT INTO metric_catalog VALUES (?, ?, ?, ?, ?)",
        [(m.name, m.kind, m.numerator, m.denominator, i) for i, m in enumerate(METRICS.values())],
    )
    con.executemany("INSERT INTO raw_metrics VALUES (?)", [(r,) for r in RAW_METRICS])


def _rows(con, sql: str) -> list[dict]:
    cur = con.execute(sql)
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


def compute(
    root: Path, specs: list[ExperimentSpec], run_date: dt.date, opts: Options | None = None
) -> SqlRun:
    """Suffstats and results for every experiment and as-of day up to ``run_date``."""
    opts = opts or Options()
    specs = active_specs(specs, run_date)
    if not specs:
        return SqlRun([], [], {"run_date": run_date.isoformat(), "experiments": 0})
    t0 = time.monotonic()
    con = connect()
    load_inputs(con, specs, run_date)
    lo, hi = read_range(specs, run_date)
    params = {
        "lo": lo,
        "hi": hi,
        "exposure_files": list_files(root, "exposures", lo, hi),
        "metric_files": list_files(root, "metrics", lo, hi),
    }
    timings = {}
    for name in STAGES[1:]:
        t = time.monotonic()
        run_stage(con, name, params)
        timings[name.removesuffix(".sql")] = round(time.monotonic() - t, 3)
    suff = suffstats_rows(con)
    card = scorecard_rows(con)
    counts = read_counts(con)
    t_sql = time.monotonic() - t0
    results = finalize(specs, suff, card, opts)
    summary = {
        "run_date": run_date.isoformat(),
        "engine": "sql",
        "read_dates": [lo.isoformat(), hi.isoformat()],
        "input_files": len(params["exposure_files"]) + len(params["metric_files"]),
        **counts,
        "stage_seconds": timings,
        "sql_seconds": round(t_sql, 2),
        "stats_seconds": round(time.monotonic() - t0 - t_sql, 3),
    }
    return SqlRun(suff, results, summary, con)


def _p_and_ci(c: dict, alpha: float) -> dict:
    """p-value and CIs from the SQL statistic (D71): Student-t(df) when the
    scorecard gives a Welch df, normal otherwise; relative lifts are normal."""
    if c["abs_effect"] is None:
        return {}
    dist = sps.norm if c["df"] is None else sps.t(c["df"])
    q = float(dist.ppf(1 - alpha / 2))
    se = c["se"]
    p = float(2 * dist.sf(abs(c["stat"]))) if c["stat"] is not None else math.nan
    out = {
        "abs_effect": _f(c["abs_effect"]),
        "abs_ci_low": _f(c["abs_effect"] - q * se),
        "abs_ci_high": _f(c["abs_effect"] + q * se),
        "p_value": _f(p),
        "rel_effect": None,
        "rel_ci_low": None,
        "rel_ci_high": None,
    }
    if c["rel_effect"] is not None:
        z = float(sps.norm.ppf(1 - alpha / 2))
        out.update(
            rel_effect=_f(c["rel_effect"]),
            rel_ci_low=_f(c["rel_effect"] - z * c["rel_se"]),
            rel_ci_high=_f(c["rel_effect"] + z * c["rel_se"]),
        )
    return out


def _guard_precision(suff: list[dict]) -> None:
    """The reference library refuses variances that lost too many digits to
    cancellation (analysis.stats.moments); the SQL path refuses them too."""
    for r in suff:
        if r["n"] >= 2:
            for s, ss in (("sum_y", "sum_y2"), ("sum_x", "sum_x2"), ("sum_d", "sum_d2")):
                if r[s] is not None:
                    check_precision(r[ss], r[ss] - r[s] * (r[s] / r["n"]))


def finalize(
    specs: list[ExperimentSpec], suff: list[dict], card: list[dict], opts: Options
) -> list[dict]:
    """Scorecard rows -> results rows (RESULT_COLUMNS): distribution functions,
    SRM p, CUPED, mSPRT, BH and guardrails, in the reference's row order."""
    _guard_precision(suff)
    by_exp = {s.experiment_id: s for s in specs}
    # sums[(experiment, as_of)][metric][variant] = suffstats row
    sums: dict = defaultdict(lambda: defaultdict(dict))
    for r in suff:
        sums[(r["experiment_id"], r["as_of_date"])][r["metric"]][r["variant"]] = r

    cells: dict = defaultdict(list)  # (experiment, as_of) -> scorecard rows in order
    for c in card:
        cells[(c["experiment_id"], c["as_of_date"])].append(c)

    out: list[dict] = []
    for s in specs:
        tau2: dict[str, float] = {}
        looks: dict = defaultdict(lambda: ([], []))
        days = sorted(d for (e, d) in cells if e == s.experiment_id)
        for as_of in days:
            by_metric = sums[(s.experiment_id, as_of)]
            day_rows = []
            fitted = {}
            for c in cells[(s.experiment_id, as_of)]:
                metric = METRICS[c["metric"]]
                if metric.name not in tau2:
                    t2 = tau2_from_pre_mean(_pre_scale(metric, by_metric), opts.mde_rel)
                    if not math.isnan(t2):
                        tau2[metric.name] = t2
                if metric.kind == "mean" and metric.name not in fitted:
                    fitted[metric.name] = _cuped_fit(by_metric.get(metric.name, {}))
                chi2 = c["srm_chi2"]
                srm_p = float(sps.chi2.sf(chi2, c["srm_df"])) if chi2 is not None else math.nan
                row = {
                    "experiment_id": s.experiment_id,
                    "experiment_key": s.key,
                    "variant": c["variant"],
                    "is_control": c["is_control"],
                    "metric": metric.name,
                    "metric_kind": metric.kind,
                    "metric_role": s.role(metric.name),
                    "as_of_date": as_of,
                    "n": c["n"],
                    "mean": _f(c["mean"]),
                    "control_n": c["control_n"],
                    "control_mean": _f(c["control_mean"]),
                    "srm_p_value": _f(srm_p),
                    "srm_flag": bool(srm_p < SRM_ALPHA) if not math.isnan(srm_p) else False,
                    "n_multi_variant": c["n_multi_variant"],
                    "n_no_pre": c["n_no_pre"],
                    "alpha": opts.alpha,
                }
                row.update(_p_and_ci(c, opts.alpha))
                if c["abs_effect"] is not None:
                    row["decision_basis"] = "raw"
                    looks[(c["variant"], metric.name)][0].append(c["abs_effect"])
                    looks[(c["variant"], metric.name)][1].append(c["se"] ** 2)
                if metric.kind == "mean":
                    _add_cuped(row, c, fitted[metric.name], by_metric[metric.name], s, opts)
                day_rows.append(row)
            for r in day_rows:
                key = (r["variant"], r["metric"])
                if not r["is_control"] and key in looks and r["metric"] in tau2:
                    deltas, variances = looks[key]
                    r["msprt_tau2"] = tau2[r["metric"]]
                    r["always_valid_p"] = _f(
                        always_valid_p(deltas, variances, tau2[r["metric"]])[-1]
                    )
            _decide(s, day_rows)
            out += day_rows
    assert set(by_exp) >= {r["experiment_id"] for r in out}
    return [{c: r.get(c) for c in COLUMN_NAMES} for r in out]


def _groups(per_v: dict) -> dict[str, CovariateSums]:
    return {
        v: CovariateSums(r["n"], r["sum_y"], r["sum_y2"], r["sum_x"], r["sum_x2"], r["sum_xy"])
        for v, r in per_v.items()
        if r["n"] >= 2
    }


def _cuped_fit(per_v: dict):
    """CUPED fit over the variants with n >= 2, or None when the covariate
    has no variance (no pre-period data: CUPED not applicable, D62)."""
    groups = _groups(per_v)
    has_cov = any(g.sxx - g.sx * g.sx / g.n > 0 for g in groups.values())
    return fit(groups) if groups and has_cov else None


def _add_cuped(row: dict, c: dict, fitted, per_v: dict, s: ExperimentSpec, opts: Options) -> None:
    """The advanced CUPED columns of one mean-metric row (analysis.stats.cuped)."""
    if fitted is None or c["group_n"] is None or c["group_n"] == 0:
        return
    v, ctrl = c["variant"], s.control
    if v in fitted.adjusted:
        row["cuped_mean"] = _f(fitted.adjusted[v].mean)
        row["cuped_theta"] = _f(fitted.theta)
    if ctrl in fitted.adjusted:
        row["cuped_control_mean"] = _f(fitted.adjusted[ctrl].mean)
    if c["abs_effect"] is None:
        return
    t, k = per_v[v], per_v[ctrl]
    cc = compare_cuped(
        fitted,
        mean_var(t["n"], t["sum_y"], t["sum_y2"]),
        mean_var(k["n"], k["sum_y"], k["sum_y2"]),
        v,
        ctrl,
        opts.alpha,
    )
    a = cc.adjusted
    row.update(
        cuped_abs_effect=_f(a.diff),
        cuped_abs_ci_low=_f(a.ci_low),
        cuped_abs_ci_high=_f(a.ci_high),
        cuped_rel_effect=_f(a.rel),
        cuped_rel_ci_low=_f(a.rel_ci_low),
        cuped_rel_ci_high=_f(a.rel_ci_high),
        cuped_p_value=_f(a.p_value),
        variance_reduction=_f(cc.variance_reduction),
        decision_basis="cuped",
    )


# --- stage tables between processes (pipeline/, phase 13) -----------------

_TABLE = re.compile(r"^[a-z_]+$")


def save_table(con, table: str, path: Path) -> int:
    """Write one stage table to a Parquet file (temp then swap). Returns its rows."""
    assert _TABLE.match(table), table
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    tmp = store.temp_path(path)
    con.table(table).write_parquet(str(tmp))
    store.swap_into_place(tmp, path)
    return con.execute(f"SELECT count(*) FROM {table}").fetchall()[0][0]  # name checked above


def load_table(con, table: str, path: Path) -> None:
    """Recreate a stage table from the file :func:`save_table` wrote (types kept)."""
    assert _TABLE.match(table), table
    con.execute(
        f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM read_parquet($p)", {"p": str(path)}
    )


def suffstats_rows(con) -> list[dict]:
    """The suffstats table in output order (what :func:`compute` returns)."""
    return _rows(
        con,
        "SELECT s.* FROM suffstats s JOIN metric_catalog c USING (metric) "
        "ORDER BY experiment_id, variant, as_of_date, c.ord",
    )


def scorecard_rows(con) -> list[dict]:
    return _rows(
        con,
        "SELECT c.* FROM scorecard c JOIN spec_experiments e USING (experiment_id) "
        "ORDER BY e.ord, as_of_date, metric_ord, variant_ord",
    )


def read_counts(con) -> dict:
    return {
        r["topic"]: {"rows_read": r["rows_read"], "duplicates_removed": r["duplicates_removed"]}
        for r in _rows(con, "SELECT * FROM read_counts")
    }


# --- output ---------------------------------------------------------------


def _write_parquet(con, rows: list[dict], columns: list[tuple[str, str]], path: Path) -> None:
    """Rows -> one Parquet directory at ``path`` (``part-00000.parquet``), temp then swap."""
    cols = ", ".join(f'"{c}" {t}' for c, t in columns)
    con.execute(f"CREATE OR REPLACE TEMP TABLE _out ({cols})")  # names are constants
    if rows:
        marks = ", ".join("?" for _ in columns)
        con.executemany(
            f"INSERT INTO _out VALUES ({marks})", [[r[c] for c, _ in columns] for r in rows]
        )
    tmp = store.temp_path(path)
    tmp.mkdir()
    con.table("_out").write_parquet(str(tmp / "part-00000.parquet"))
    store.swap_into_place(tmp, path)


def write_run(con, root: Path, date: dt.date, run: SqlRun, summary: dict) -> Path:
    """Same layout as analysis.store.write_run: suffstats, results, summary."""
    d = store.run_dir(root, date)
    d.mkdir(parents=True, exist_ok=True)
    _write_parquet(con, run.suffstats, SUFFSTATS_COLUMNS, d / "suffstats.parquet")
    results_cols = [(c, _DUCK_TYPES[t]) for c, t in RESULT_COLUMNS]
    _write_parquet(con, run.results, results_cols, d / "results.parquet")
    store.write_json(summary, d / "summary.json")
    return d
