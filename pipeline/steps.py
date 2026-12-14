"""The daily pipeline, one function per step, with no Airflow imports (phase 13).

    begin ─► freshness, schema ─► exposure_table ─► unit_metrics ─► suffstats ─► results ─► load
    (blocking checks)                                                                        │
                    finish ◄── volume, duplicates, srm, guardrails (warning checks) ◄────────┘

Every step takes the run date D (a UTC day) and a :class:`~pipeline.config.Config`
and is idempotent: it recomputes from the sink's Parquet and the previous
step's output and overwrites its own output as a whole (temp then swap,
D39). The run for D recomputes every daily snapshot of every experiment from
its start up to D, exactly as ``python -m analysis --date D``
does: the analysis steps run the same ``analysis/sql`` stages, one DuckDB
process per step, and pass the stage tables on as Parquet files in
``<results_root>/date=D/stages/``. The outputs are the CLI's
(``suffstats.parquet``, ``results.parquet``, ``summary.json``) plus:

- ``inputs.json``: the input fingerprint (also in ``pipeline_runs``);
- ``exposure_table.json``, ``unit_metrics.json``, ``suffstats.json``: rows
  read, duplicates removed, stage timings;
- ``srm_checks.json``, ``guardrail_checks.json``: the verdicts;
- ``checks/<name>.json`` and ``load.json``: this run's step outcomes, which
  ``finish`` turns into the ``pipeline_runs`` status. ``begin`` deletes them,
  so a marker is never left over from an earlier run.

Blocking checks (freshness, schema) raise :class:`BlockingCheckFailed` after
alerting, and nothing downstream runs. Warning checks (volume, duplicates,
SRM, guardrails) return their outcome and alert; the DAG turns a failed
warning into :class:`WarningCheckFailed`, which never affects the run's
status. The SRM step sets ``results.trust_status`` either way.
"""

from __future__ import annotations

import datetime as dt
import json
import shutil
import time
from pathlib import Path

from analysis import sqlengine, store
from analysis.__main__ import experiment_summary
from analysis.results import Options
from analysis.store import read_rows  # noqa: F401  (re-exported: pipeline.steps.read_rows)
from pipeline import fingerprint, quality, runs, trust
from pipeline.config import Config

BLOCKING = ("freshness", "schema")
WARNING = ("volume", "duplicates", "srm", "guardrails")
TOPICS = ("exposures", "metrics")
CHECK_DESCRIPTIONS = {
    "freshness": "Newest hour partition of the topic is at most N hours before the end of the "
    "day (blocking).",
    "schema": "Required columns present and key columns non-null in the day's partition "
    "(blocking).",
    "volume": "Rows within ±Y% of the trailing 7-day median (warning).",
    "duplicates": "Share of rows repeating an event_id below the threshold (warning).",
    "srm": "No experiment has a sample-ratio mismatch on its latest day; a failure marks its "
    "results untrusted (warning).",
    "guardrails": "No guardrail metric FAILs on an experiment's latest day (warning).",
}
# What each analysis step hands to the next (analysis/sql stage tables).
EXPOSURE_TABLES = ("exposure_table",)
UNIT_TABLES = ("unit_metrics", "unit_pre", "analysis_metrics")


class BlockingCheckFailed(Exception):
    """A blocking data-quality check failed: the alert was sent, stop the run."""


class WarningCheckFailed(Exception):
    """A warning check failed: the alert was sent, the results stand."""


class RunFailed(Exception):
    """``finish`` found the run failed (a step already raised and alerted)."""


# --- helpers ----------------------------------------------------------------


def _jsonable(x):
    if isinstance(x, dict):
        return {str(k): _jsonable(v) for k, v in x.items()}
    if isinstance(x, list | tuple):
        return [_jsonable(v) for v in x]
    if isinstance(x, dt.date):
        return x.isoformat()
    return x


def _read_json(path: Path) -> dict:
    return json.loads(Path(path).read_text())


def _mark(cfg: Config, day: dt.date, name: str, obj: dict) -> None:
    d = cfg.run_dir(day) / "checks"
    d.mkdir(exist_ok=True)
    store.write_json(_jsonable(obj), d / f"{name}.json")


def _session(cfg: Config, day: dt.date):
    """A DuckDB connection with the stage 0 tables for the experiments active on ``day``."""
    specs = sqlengine.active_specs(cfg.specs(), day)
    if not specs:
        return None, specs
    con = sqlengine.connect()
    sqlengine.load_inputs(con, specs, day)
    return con, specs


def _params(cfg: Config, specs, day: dt.date, topic: str) -> dict:
    lo, hi = sqlengine.read_range(specs, day)
    files = sqlengine.list_files(Path(cfg.data_root), topic, lo, hi)
    return {
        "lo": lo,
        "hi": hi,
        "exposure_files": files if topic == "exposures" else [],
        "metric_files": files if topic == "metrics" else [],
    }


def _stage(con, name: str, params: dict, timings: dict) -> None:
    t = time.monotonic()
    sqlengine.run_stage(con, name, params)
    timings[name.removesuffix(".sql")] = round(time.monotonic() - t, 3)


# --- run bookkeeping ----------------------------------------------------------


def begin(cfg: Config, day: dt.date, run_id: str = "", trigger: str = "manual") -> dict:
    """Fingerprint the inputs (before any step reads them), clear this run's
    markers and record the run in ``pipeline_runs``. Returns the row id and
    the fingerprint."""
    d = cfg.run_dir(day)
    inp = fingerprint.inputs(Path(cfg.data_root), cfg.specs(), day)
    fingerprint.save(d / fingerprint.INPUTS_FILE, inp)
    shutil.rmtree(d / "checks", ignore_errors=True)
    (d / "load.json").unlink(missing_ok=True)
    row = runs.begin(cfg.database_url, inp, run_id, trigger) if cfg.database_url else None
    return {
        "row_id": row,
        "run_date": day.isoformat(),
        "fingerprint": inp.fingerprint,
        "input_files": inp.files,
    }


def finish(cfg: Config, day: dt.date, row_id: int | None, error: str = "") -> dict:
    """The run's status from this run's markers: ``success`` when the results
    were loaded and every warning check ran (passing or not), else ``failed``."""
    d = cfg.run_dir(day)
    checks = {}
    for name in BLOCKING + WARNING:
        f = d / "checks" / f"{name}.json"
        if f.exists():
            checks[name] = "passed" if _read_json(f)["passed"] else (
                "failed" if name in BLOCKING else "warning"
            )  # fmt: skip
        else:
            checks[name] = "not_run"
    loaded = (d / "load.json").exists()
    ok = loaded and all(checks[n] != "not_run" for n in WARNING)
    if not ok and not error:
        failed = [n for n in BLOCKING if checks[n] == "failed"]
        missing = [n for n in WARNING if checks[n] == "not_run"]
        error = (
            f"blocking check failed: {', '.join(failed)}"
            if failed
            else "results not loaded"
            if not loaded
            else f"warning check did not complete: {', '.join(missing)}"
        )
    status = "success" if ok else "failed"
    if cfg.database_url and row_id is not None:
        runs.finish(cfg.database_url, row_id, status, checks, error)
    return {"status": status, "checks": checks, "error": error}


# --- data-quality checks --------------------------------------------------------


def _outcomes(cfg: Config, day: dt.date, name: str) -> dict[str, quality.Outcome]:
    root = Path(cfg.data_root)
    if name == "freshness":
        return {t: quality.freshness(root, t, day, cfg.freshness_max_lag_hours) for t in TOPICS}
    if name == "schema":
        return {t: quality.schema(root, t, day) for t in TOPICS}
    if name == "volume":
        return {
            t: quality.volume(root, t, day, cfg.volume_tolerance, cfg.volume_history_days)
            for t in TOPICS
        }
    if name == "duplicates":
        return {t: quality.duplicates(root, t, day, cfg.duplicate_rate_max) for t in TOPICS}
    raise ValueError(f"unknown check {name}")


def raw_check(cfg: Config, day: dt.date, name: str) -> dict:
    """One data-quality check on both topics. Alerts on every failing topic
    (the phase 5 payload); a blocking check then raises."""
    blocking = name in BLOCKING
    out = _outcomes(cfg, day, name)
    for topic, o in out.items():
        if not o.passed:
            cfg.alert(
                "error" if blocking else "warn",
                f"{topic} {name} check failed for {day}"
                + (" (blocking: downstream tasks skipped)" if blocking else ""),
                {
                    "partition": day.isoformat(),
                    "check": name,
                    "description": o.description,
                    **_jsonable(o.metadata),
                },
            )
    result = {
        "check": name,
        "blocking": blocking,
        "passed": all(o.passed for o in out.values()),
        "topics": {
            t: {"passed": o.passed, "description": o.description, **_jsonable(o.metadata)}
            for t, o in out.items()
        },
    }
    _mark(cfg, day, name, result)
    if blocking and not result["passed"]:
        failing = [t for t, o in out.items() if not o.passed]
        raise BlockingCheckFailed(
            f"{name} check failed for {day} ({', '.join(failing)}): "
            + "; ".join(out[t].description for t in failing)
        )
    return result


# --- analysis ---------------------------------------------------------------------


def exposure_table(cfg: Config, day: dt.date) -> dict:
    """Stages 01 (exposures only) and 02: first exposure, variant, first
    conflicting exposure per (experiment, unit), deduped by event_id."""
    t0 = time.monotonic()
    d = cfg.run_dir(day)
    con, specs = _session(cfg, day)
    summary: dict = {"experiments": len(specs)}
    if con is not None:
        params = _params(cfg, specs, day, "exposures")
        timings: dict = {}
        _stage(con, "01_events.sql", params, timings)
        _stage(con, "02_exposure_table.sql", params, timings)
        units = sqlengine.save_table(con, "exposure_table", d / "stages" / "exposure_table.parquet")
        counts = sqlengine.read_counts(con)
        summary |= {
            "read_dates": [params["lo"].isoformat(), params["hi"].isoformat()],
            "input_files": len(params["exposure_files"]),
            "exposures": counts["exposures"],
            "units": units,
            "stage_seconds": timings,
        }
    summary["seconds"] = round(time.monotonic() - t0, 2)
    store.write_json(summary, d / "exposure_table.json")
    return summary


def unit_metrics(cfg: Config, day: dt.date) -> dict:
    """Stages 01 (metrics only) and 03: per-unit metric changes by day and
    pre-period covariates, joined to the saved exposure table."""
    t0 = time.monotonic()
    d = cfg.run_dir(day)
    con, specs = _session(cfg, day)
    summary: dict = {"experiments": len(specs)}
    if con is not None:
        params = _params(cfg, specs, day, "metrics")
        timings: dict = {}
        _stage(con, "01_events.sql", params, timings)
        for t in EXPOSURE_TABLES:
            sqlengine.load_table(con, t, d / "stages" / f"{t}.parquet")
        _stage(con, "03_unit_metrics.sql", params, timings)
        rows = {t: sqlengine.save_table(con, t, d / "stages" / f"{t}.parquet") for t in UNIT_TABLES}
        summary |= {
            "input_files": len(params["metric_files"]),
            "metrics": sqlengine.read_counts(con)["metrics"],
            "unit_metric_rows": rows["unit_metrics"],
            "stage_seconds": timings,
        }
    summary["seconds"] = round(time.monotonic() - t0, 2)
    store.write_json(summary, d / "unit_metrics.json")
    return summary


def suffstats(cfg: Config, day: dt.date) -> dict:
    """Stage 04: n and the sums per (experiment, variant, metric, as-of day)."""
    t0 = time.monotonic()
    d = cfg.run_dir(day)
    con, specs = _session(cfg, day)
    timings: dict = {}
    rows: list[dict] = []
    if con is not None:
        for t in EXPOSURE_TABLES + UNIT_TABLES:
            sqlengine.load_table(con, t, d / "stages" / f"{t}.parquet")
        _stage(con, "04_suffstats.sql", {}, timings)
        rows = sqlengine.suffstats_rows(con)
    out = con or sqlengine.connect()
    sqlengine._write_parquet(out, rows, sqlengine.SUFFSTATS_COLUMNS, d / "suffstats.parquet")
    summary = {
        "rows": len(rows),
        "stage_seconds": timings,
        "seconds": round(time.monotonic() - t0, 2),
    }
    store.write_json(summary, d / "suffstats.json")
    return summary


def results(cfg: Config, day: dt.date) -> dict:
    """Stage 05 and the Python finish (distribution functions, CUPED, mSPRT,
    guardrails; DECISIONS.md D71): results.parquet and summary.json, the same
    files ``python -m analysis`` writes."""
    t0 = time.monotonic()
    d = cfg.run_dir(day)
    all_specs = cfg.specs()
    con, specs = _session(cfg, day)
    opts = Options(alpha=cfg.alpha, mde_rel=cfg.mde)
    timings: dict = {}
    suff: list[dict] = []
    res: list[dict] = []
    if con is not None:
        sqlengine.load_table(con, "suffstats", d / "suffstats.parquet" / "part-00000.parquet")
        _stage(con, "05_scorecard.sql", {}, timings)
        suff = sqlengine.suffstats_rows(con)
        card = sqlengine.scorecard_rows(con)
        t_stats = time.monotonic()
        res = sqlengine.finalize(specs, suff, card, opts)
        timings["stats"] = round(time.monotonic() - t_stats, 3)
    out = con or sqlengine.connect()
    results_cols = [(c, sqlengine._DUCK_TYPES[t]) for c, t in sqlengine.RESULT_COLUMNS]
    sqlengine._write_parquet(out, res, results_cols, d / "results.parquet")
    summary = _summary(d, day, specs, all_specs, suff, res, timings)
    store.write_json(summary, d / "summary.json")
    return {"rows": len(res), "seconds": round(time.monotonic() - t0, 2)}


def _summary(d: Path, day, specs, all_specs, suff, res, timings) -> dict:
    """summary.json with the CLI's keys (analysis/__main__.py run_sql); the
    timings are the steps' own."""
    if not specs:
        return {"run_date": day.isoformat(), "suffstats_rows": 0, "results_rows": 0,
                "experiments": {}}  # fmt: skip
    et, um = _read_json(d / "exposure_table.json"), _read_json(d / "unit_metrics.json")
    ss = _read_json(d / "suffstats.json")
    stage_seconds = et["stage_seconds"] | um["stage_seconds"] | ss["stage_seconds"] | timings
    stage_seconds["01_events"] = round(
        et["stage_seconds"]["01_events"] + um["stage_seconds"]["01_events"], 3
    )
    stats = stage_seconds.pop("stats", 0.0)
    return {
        "run_date": day.isoformat(),
        "engine": "sql",
        "read_dates": et["read_dates"],
        "input_files": et["input_files"] + um["input_files"],
        "exposures": et["exposures"],
        "metrics": um["metrics"],
        "stage_seconds": stage_seconds,
        "sql_seconds": round(sum(stage_seconds.values()), 2),
        "stats_seconds": stats,
        "suffstats_rows": len(suff),
        "results_rows": len(res),
        "experiments": {
            s.key: experiment_summary(s, res, day) for s in all_specs if s.as_of_dates(day)
        },
    }


def load(cfg: Config, day: dt.date) -> dict:
    """Upsert results.parquet into the Postgres results table (analysis/store.py),
    with provenance: the engine and SQL version, this run date and the input
    fingerprint recorded by ``begin`` (migration 0007)."""
    d = cfg.run_dir(day)
    rows = read_rows(d / "results.parquet")
    inp = fingerprint.recorded(d / fingerprint.INPUTS_FILE)
    prov = sqlengine.provenance(day, inp.fingerprint if inp else None)
    loaded = store.write_postgres(rows, cfg.database_url, prov) if cfg.database_url else 0
    out = {"rows": len(rows), "postgres_rows": loaded, "database": bool(cfg.database_url)}
    store.write_json(out, d / "load.json")
    return out


# --- checks on the results ----------------------------------------------------------


def srm_checks(cfg: Config, day: dt.date) -> dict:
    """SRM verdict per experiment and as-of day; sets results.trust_status."""
    d = cfg.run_dir(day)
    verdicts = trust.srm_verdicts(read_rows(d / "results.parquet"))
    updated = trust.write_postgres(verdicts, cfg.database_url) if cfg.database_url else 0
    store.write_json(_jsonable(verdicts), d / "srm_checks.json")
    last = trust.latest(verdicts)
    bad = [v for v in last if v["untrusted"]]
    desc = (
        "SRM on "
        + ", ".join(f"{v['experiment_key']} (p={v['srm_p_value']:.2g}, {v['units']})" for v in bad)
        + ": results marked untrusted"
        if bad
        else f"no SRM on the latest day of {len(last)} experiments"
    )
    if bad:
        cfg.alert("warn", f"SRM for {day}: results untrusted",
                  {"partition": day.isoformat(), "description": desc})  # fmt: skip
    result = {
        "check": "srm",
        "passed": not bad,
        "description": desc,
        "untrusted_experiments": [v["experiment_key"] for v in bad],
        "multi_variant_above_0.1pct": [
            v["experiment_key"] for v in last if v["multi_variant_rate"] > trust.MULTI_VARIANT_WARN
        ],
        "postgres_rows_updated": updated,
    }
    _mark(cfg, day, "srm", result)
    return result


def guardrail_checks(cfg: Config, day: dt.date) -> dict:
    """Guardrail status of every treatment variant on each experiment's latest day."""
    d = cfg.run_dir(day)
    g = trust.guardrails(read_rows(d / "results.parquet"))
    store.write_json(_jsonable(g), d / "guardrail_checks.json")
    failing = [x for x in g if x["status"] == "FAIL"]
    counts = {s: sum(x["status"] == s for x in g) for s in ("PASS", "FAIL", "INCONCLUSIVE")}
    desc = (
        "guardrail FAIL: "
        + ", ".join(f"{x['experiment_key']}/{x['variant']} {x['metric']}" for x in failing)
        if failing
        else f"{counts}"
    )
    if failing:
        cfg.alert(
            "warn",
            f"guardrail failed for {day}",
            {"partition": day.isoformat(), "failing": _jsonable(failing)},
        )
    result = {"check": "guardrails", "passed": not failing, "description": desc, **counts}
    _mark(cfg, day, "guardrails", result)
    return result


# --- everything, in order (tests, the CLI) ----------------------------------------------

ANALYSIS = (exposure_table, unit_metrics, suffstats, results, load)


def run_date(cfg: Config, day: dt.date, run_id: str = "", trigger: str = "manual") -> dict:
    """All steps for one date in DAG order, in this process. Warnings never
    stop it; a blocking failure stops the analysis, and ``finish`` records it."""
    b = begin(cfg, day, run_id, trigger)
    err = ""
    try:
        for name in BLOCKING:
            raw_check(cfg, day, name)
        for step in ANALYSIS:
            step(cfg, day)
        for name in ("volume", "duplicates"):
            raw_check(cfg, day, name)
        srm_checks(cfg, day)
        guardrail_checks(cfg, day)
    except BlockingCheckFailed as e:
        err = str(e)
    return finish(cfg, day, b["row_id"], err) | {"fingerprint": b["fingerprint"]}
