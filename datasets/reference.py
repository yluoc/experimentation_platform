"""The naive reference analysis, straight from the raw CSV with pandas/scipy.

It does not import the platform's analysis code: Welch's t-test is
``scipy.stats.ttest_ind(equal_var=False)`` on the per-unit outcome columns,
the relative lift uses the first-order delta method written out here, and a
ratio metric (Σ numerator / Σ denominator per arm) uses the per-unit delta
method with a normal CI. The pipeline must reproduce these numbers
(``python -m datasets check``).
"""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
from scipy import stats

Z = stats.norm.ppf(0.975)
RATIOS = {"conversion_per_visit": ("conversion", "visit")}


def _rel(mt, vt, mc, vc):
    """Relative lift mt/mc − 1 and its delta-method standard error."""
    rel = mt / mc - 1
    se = math.sqrt(vt / mc**2 + mt**2 * vc / mc**4)
    return rel, se


def mean_metric(t: np.ndarray, c: np.ndarray) -> dict:
    res = stats.ttest_ind(t, c, equal_var=False)
    ci = res.confidence_interval(0.95)
    mt, mc = float(t.mean()), float(c.mean())
    vt, vc = float(t.var(ddof=1)) / len(t), float(c.var(ddof=1)) / len(c)
    rel, rel_se = _rel(mt, vt, mc, vc)
    return {
        "n_t": len(t),
        "n_c": len(c),
        "mean_t": mt,
        "mean_c": mc,
        "diff": mt - mc,
        "ci_low": float(ci.low),
        "ci_high": float(ci.high),
        "p_value": float(res.pvalue),
        "rel": rel,
        "rel_ci_low": rel - Z * rel_se,
        "rel_ci_high": rel + Z * rel_se,
        "test": "Welch t (scipy.stats.ttest_ind, equal_var=False)",
    }


def _ratio(y: np.ndarray, d: np.ndarray) -> tuple[float, float]:
    n = len(y)
    r = y.sum() / d.sum()
    md = d.mean()
    vy, vd = y.var(ddof=1), d.var(ddof=1)
    cyd = np.cov(y, d, ddof=1)[0, 1]
    return float(r), float((vy - 2 * r * cyd + r * r * vd) / (n * md * md))


def ratio_metric(yt, dt_, yc, dc) -> dict:
    rt, vt = _ratio(yt, dt_)
    rc, vc = _ratio(yc, dc)
    se = math.sqrt(vt + vc)
    diff = rt - rc
    rel, rel_se = _rel(rt, vt, rc, vc)
    return {
        "n_t": len(yt),
        "n_c": len(yc),
        "mean_t": rt,
        "mean_c": rc,
        "diff": diff,
        "ci_low": diff - Z * se,
        "ci_high": diff + Z * se,
        "p_value": float(2 * stats.norm.sf(abs(diff) / se)),
        "rel": rel,
        "rel_ci_low": rel - Z * rel_se,
        "rel_ci_high": rel + Z * rel_se,
        "test": "delta method (per-unit), normal",
    }


def analyze(units: pd.DataFrame, control: str, metrics: list[str]) -> list[dict]:
    """One row per (treatment arm, metric)."""
    out = []
    c = units[units["variant"] == control]
    for arm in sorted(set(units["variant"]) - {control}):
        t = units[units["variant"] == arm]
        for m in metrics:
            if m in RATIOS:
                y, d = RATIOS[m]
                r = ratio_metric(
                    t[y].to_numpy(float),
                    t[d].to_numpy(float),
                    c[y].to_numpy(float),
                    c[d].to_numpy(float),
                )
            else:
                r = mean_metric(t[m].to_numpy(float), c[m].to_numpy(float))
            out.append({"variant": arm, "metric": m, **r})
    return out


def srm_chi2(counts: dict[str, int], weights: dict[str, float]) -> dict:
    """Pearson χ² of arm sizes against the intended split."""
    keys = sorted(counts)
    obs = np.array([counts[k] for k in keys], float)
    w = np.array([weights[k] for k in keys], float)
    exp = obs.sum() * w / w.sum()
    res = stats.chisquare(obs, exp)
    return {"chi2": float(res.statistic), "p_value": float(res.pvalue), "df": len(keys) - 1}
