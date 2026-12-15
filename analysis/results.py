"""Sufficient statistics -> results rows (pure Python; no SQL engine needed).

One row per (experiment, variant, metric, as_of_date). Control rows carry the
control's own n and means; effect columns are null there.

Which estimate drives decisions (``decision_basis``): for mean metrics the
CUPED-adjusted comparison (it is unbiased and never wider in expectation), for
ratio metrics
the raw delta-method comparison (CUPED for ratios is not implemented,
DECISIONS.md D25). When the covariate has no variance at all (no unit has
pre-period data for the metric, e.g. a dataset without a pre-period), CUPED
is not applicable: the ``cuped_*`` columns and ``variance_reduction`` stay
null and the basis is the raw comparison (D62). ``p_value_bh`` and
``guardrail_status`` use that basis.
Raw columns are always reported. The always-valid p-value uses the raw
estimate, so its τ and its looks do not depend on a θ re-fitted every day.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass

from analysis.metrics import METRICS
from analysis.spec import ExperimentSpec
from analysis.stats.compare import Comparison, compare, welch
from analysis.stats.cuped import CovariateSums, compare_cuped, fit
from analysis.stats.guardrail import guardrail_status
from analysis.stats.moments import mean_var
from analysis.stats.msprt import DEFAULT_MDE_REL, always_valid_p, tau2_from_pre_mean
from analysis.stats.multiple import benjamini_hochberg
from analysis.stats.ratio import ratio_estimate
from analysis.stats.srm import srm_test

# (column, Postgres type). The single source for the Parquet schema, the
# results table (assignment/migrations/0002_results.sql) and the loader.
RESULT_COLUMNS: list[tuple[str, str]] = [
    ("experiment_id", "bigint"),
    ("experiment_key", "text"),
    ("variant", "text"),
    ("is_control", "boolean"),
    ("metric", "text"),
    ("metric_kind", "text"),
    ("metric_role", "text"),
    ("as_of_date", "date"),
    ("n", "bigint"),
    ("mean", "double precision"),
    ("control_n", "bigint"),
    ("control_mean", "double precision"),
    ("abs_effect", "double precision"),
    ("abs_ci_low", "double precision"),
    ("abs_ci_high", "double precision"),
    ("rel_effect", "double precision"),
    ("rel_ci_low", "double precision"),
    ("rel_ci_high", "double precision"),
    ("p_value", "double precision"),
    ("cuped_mean", "double precision"),
    ("cuped_control_mean", "double precision"),
    ("cuped_abs_effect", "double precision"),
    ("cuped_abs_ci_low", "double precision"),
    ("cuped_abs_ci_high", "double precision"),
    ("cuped_rel_effect", "double precision"),
    ("cuped_rel_ci_low", "double precision"),
    ("cuped_rel_ci_high", "double precision"),
    ("cuped_p_value", "double precision"),
    ("cuped_theta", "double precision"),
    ("variance_reduction", "double precision"),
    ("decision_basis", "text"),
    ("p_value_bh", "double precision"),
    ("always_valid_p", "double precision"),
    ("msprt_tau2", "double precision"),
    ("srm_p_value", "double precision"),
    ("srm_flag", "boolean"),
    ("guardrail_status", "text"),
    ("n_multi_variant", "bigint"),
    ("n_no_pre", "bigint"),
    ("alpha", "double precision"),
]
COLUMN_NAMES = [c for c, _ in RESULT_COLUMNS]


@dataclass(frozen=True)
class Options:
    alpha: float = 0.05
    mde_rel: float = DEFAULT_MDE_REL


def _f(x):
    """NaN/inf -> None (SQL NULL)."""
    if x is None:
        return None
    x = float(x)
    return x if math.isfinite(x) else None


def _effect_cols(c: Comparison, prefix: str = "") -> dict:
    return {
        f"{prefix}abs_effect": _f(c.diff),
        f"{prefix}abs_ci_low": _f(c.ci_low),
        f"{prefix}abs_ci_high": _f(c.ci_high),
        f"{prefix}rel_effect": _f(c.rel),
        f"{prefix}rel_ci_low": _f(c.rel_ci_low),
        f"{prefix}rel_ci_high": _f(c.rel_ci_high),
        f"{prefix}p_value": _f(c.p_value),
    }


def _pre_scale(metric, rows_by_metric: dict) -> float:
    """Pooled pre-period mean (mean metrics) or pre-period ratio (ratio metrics)."""

    def pooled(raw):
        rs = rows_by_metric.get(raw, {}).values()
        n = sum(r["n"] for r in rs)
        sx = sum(r["sum_x"] or 0.0 for r in rs)
        return sx, n

    if metric.kind == "mean":
        sx, n = pooled(metric.numerator)
        return sx / n if n else math.nan
    num, _ = pooled(metric.numerator)
    den, _ = pooled(metric.denominator)
    return num / den if den else math.nan


def analyze(spec: ExperimentSpec, suffstats: list[dict], opts: Options = Options()) -> list[dict]:
    """Results rows for one experiment from its suffstats rows (any as-of days)."""
    ctrl = spec.control
    vkeys = [v.key for v in spec.variants]
    weights = [v.weight for v in spec.variants]
    # rows[as_of][metric][variant]
    rows: dict = defaultdict(lambda: defaultdict(dict))
    for r in suffstats:
        if r["experiment_id"] == spec.experiment_id and r["variant"] in vkeys:
            rows[r["as_of_date"]][r["metric"]][r["variant"]] = r

    tau2: dict[str, float] = {}  # fixed at the first look where it is defined
    looks: dict = defaultdict(lambda: ([], []))  # (variant, metric) -> (deltas, variances)
    out: list[dict] = []
    for as_of in sorted(rows):
        by_metric = rows[as_of]
        any_metric = next(iter(by_metric.values()))
        n_of = {v: (any_metric[v]["n"] if v in any_metric else 0) for v in vkeys}
        excl = {v: (any_metric[v]["n_multi_variant"] if v in any_metric else 0) for v in vkeys}
        nopre = {v: (any_metric[v]["n_no_pre"] if v in any_metric else 0) for v in vkeys}
        srm = srm_test([n_of[v] for v in vkeys], weights)
        day_rows: list[dict] = []
        for metric in (METRICS[name] for name in spec.metrics):
            per_v = by_metric.get(metric.name, {})
            if metric.name not in tau2:
                t2 = tau2_from_pre_mean(_pre_scale(metric, by_metric), opts.mde_rel)
                if not math.isnan(t2):
                    tau2[metric.name] = t2
            common = {
                "experiment_id": spec.experiment_id,
                "experiment_key": spec.key,
                "metric": metric.name,
                "metric_kind": metric.kind,
                "metric_role": spec.role(metric.name),
                "as_of_date": as_of,
                "srm_p_value": _f(srm.p_value),
                "srm_flag": srm.flagged,
                "alpha": opts.alpha,
                "control_n": n_of[ctrl],
            }
            if metric.kind == "mean":
                day_rows += _mean_rows(spec, metric, per_v, n_of, common, opts, looks)
            else:
                day_rows += _ratio_rows(spec, metric, per_v, n_of, common, opts, looks)
        for r in day_rows:
            r["n_multi_variant"] = excl[r["variant"]]
            r["n_no_pre"] = nopre[r["variant"]]
            key = (r["variant"], r["metric"])
            if not r["is_control"] and key in looks and r["metric"] in tau2:
                deltas, variances = looks[key]
                r["msprt_tau2"] = tau2[r["metric"]]
                r["always_valid_p"] = _f(always_valid_p(deltas, variances, tau2[r["metric"]])[-1])
        _decide(spec, day_rows)
        out += day_rows
    return [{c: r.get(c) for c in COLUMN_NAMES} for r in out]


def _mean_rows(spec, metric, per_v, n_of, common, opts, looks) -> list[dict]:
    ctrl = spec.control
    groups = {
        v: CovariateSums(r["n"], r["sum_y"], r["sum_y2"], r["sum_x"], r["sum_x2"], r["sum_xy"])
        for v, r in per_v.items()
        if r["n"] >= 2
    }
    # CUPED needs a covariate that varies (D62); without one it is not applicable.
    has_cov = any(g.sxx - g.sx * g.sx / g.n > 0 for g in groups.values())
    fitted = fit(groups) if groups and has_cov else None
    out = []
    for v in (x.key for x in spec.variants):
        r = per_v.get(v)
        row = dict(common, variant=v, is_control=v == ctrl, n=n_of[v])
        if r is None or r["n"] == 0:
            out.append(row)
            continue
        raw = mean_var(r["n"], r["sum_y"], r["sum_y2"])
        row["mean"] = _f(raw.mean)
        row["control_mean"] = None
        if fitted and v in fitted.adjusted:
            row["cuped_mean"] = _f(fitted.adjusted[v].mean)
            row["cuped_theta"] = _f(fitted.theta)
        c = per_v.get(ctrl)
        if c is not None and c["n"] >= 2:
            row["control_mean"] = _f(c["sum_y"] / c["n"])
            if fitted and ctrl in fitted.adjusted:
                row["cuped_control_mean"] = _f(fitted.adjusted[ctrl].mean)
        if v != ctrl and v in groups and ctrl in groups and fitted is None:
            g = groups[ctrl]
            cmp = welch(raw, mean_var(g.n, g.sy, g.syy), opts.alpha)
            row.update(_effect_cols(cmp))
            row["decision_basis"] = "raw"
            looks[(v, metric.name)][0].append(cmp.diff)
            looks[(v, metric.name)][1].append(cmp.se**2)
        if v != ctrl and v in groups and ctrl in groups and fitted is not None:
            g = groups[ctrl]
            raw_c = mean_var(g.n, g.sy, g.syy)
            cc = compare_cuped(fitted, raw, raw_c, v, ctrl, opts.alpha)
            row.update(_effect_cols(cc.raw))
            row.update(_effect_cols(cc.adjusted, "cuped_"))
            row["variance_reduction"] = _f(cc.variance_reduction)
            row["decision_basis"] = "cuped"
            looks[(v, metric.name)][0].append(cc.raw.diff)
            looks[(v, metric.name)][1].append(cc.raw.se**2)
        out.append(row)
    return out


def _ratio_rows(spec, metric, per_v, n_of, common, opts, looks) -> list[dict]:
    ctrl = spec.control
    est = {
        v: ratio_estimate(r["n"], r["sum_y"], r["sum_y2"], r["sum_d"], r["sum_d2"], r["sum_yd"])
        for v, r in per_v.items()
        if r["n"] > 0
    }
    out = []
    for v in (x.key for x in spec.variants):
        row = dict(common, variant=v, is_control=v == ctrl, n=n_of[v])
        e = est.get(v)
        if e is not None:
            row["mean"] = _f(e.ratio)
        if ctrl in est:
            row["control_mean"] = _f(est[ctrl].ratio)
        if v != ctrl and e is not None and ctrl in est:
            c = est[ctrl]
            if all(math.isfinite(x) for x in (e.ratio, e.var, c.ratio, c.var)):
                cmp = compare(e.ratio, e.var, c.ratio, c.var, alpha=opts.alpha)
                row.update(_effect_cols(cmp))
                row["decision_basis"] = "raw"
                looks[(v, metric.name)][0].append(cmp.diff)
                looks[(v, metric.name)][1].append(cmp.se**2)
        out.append(row)
    return out


def _decide(spec: ExperimentSpec, day_rows: list[dict]) -> None:
    """BH over secondary metrics per variant; guardrail verdicts. In place."""

    def basis(r, field):
        prefix = "cuped_" if r.get("decision_basis") == "cuped" else ""
        return r.get(prefix + field)

    by_variant = defaultdict(list)
    for r in day_rows:
        if not r["is_control"]:
            by_variant[r["variant"]].append(r)
    for rs in by_variant.values():
        sec = [r for r in rs if r["metric_role"] == "secondary"]
        ps = [basis(r, "p_value") for r in sec]
        adj = benjamini_hochberg([math.nan if p is None else p for p in ps])
        for r, q in zip(sec, adj, strict=True):
            r["p_value_bh"] = _f(q)
        for r in rs:
            if r["metric_role"] != "guardrail":
                continue
            m = METRICS[r["metric"]]
            lo, hi = basis(r, "rel_ci_low"), basis(r, "rel_ci_high")
            r["guardrail_status"] = guardrail_status(
                math.nan if lo is None else lo,
                math.nan if hi is None else hi,
                m.harmful or "increase",
                m.tolerance,
            )


def analyze_all(specs: list[ExperimentSpec], suffstats: list[dict], opts: Options = Options()):
    out = []
    for s in specs:
        out += analyze(s, suffstats, opts)
    return out
