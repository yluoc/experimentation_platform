"""Statistical checks on the real datasets (docs/DATASET_RESULTS.md).

    python -m datasets realchecks [--runs 1000] [--criteo-name criteo_uplift-s0.05]

The checks run the platform's own stats library (``analysis.stats``) on the
same per-arm sums the SQL engine produces; ``python -m datasets check`` shows
the pipeline equals that library on these data to ~1e-12, so this is the
pipeline's statistics without rerunning the pipeline 1,000 times.

1. **Placebo A/A**: split the *control* arm at random into two fake arms
   (50/50), compare them, 1,000 times per dataset; report the false-positive
   rate at α = 0.05 per metric with a 95% Clopper–Pearson CI. Spend and game
   rounds are heavy-tailed real outcomes; this checks Welch's test (and CUPED
   on Hillstrom spend) holds up on them.
2. **Semi-synthetic recovery** (Hillstrom spend): same placebo split, then
   multiply one fake arm's spend by 1.05, so the true relative lift is +5%
   by construction; report the mean estimate and the coverage of the 95% CI
   of the relative lift, raw and with CUPED.
3. **Delta method vs bootstrap** for ``conversion_per_visit`` (Hillstrom
   arms vs control; Criteo on the sample): the delta-method CI of the
   difference in ratios against a percentile bootstrap (2,000 resamples of
   units within each arm).
"""

from __future__ import annotations

import argparse
import json
import time

import numpy as np
import pandas as pd
from scipy import stats as sps

from analysis.stats.compare import compare, welch
from analysis.stats.cuped import CovariateSums, compare_cuped, fit
from analysis.stats.moments import mean_var
from analysis.stats.ratio import ratio_estimate
from datasets.catalog import REPO
from datasets.experiments import EXPERIMENTS

DATA = REPO / "data" / "datasets"
OUT = REPO / "docs" / "results" / "datasets"
ALPHA = 0.05
SEED = 20261206


def clopper_pearson(k: int, n: int, level: float = 0.95) -> tuple[float, float]:
    a = 1 - level
    lo = 0.0 if k == 0 else float(sps.beta.ppf(a / 2, k, n - k + 1))
    hi = 1.0 if k == n else float(sps.beta.ppf(1 - a / 2, k + 1, n - k))
    return lo, hi


def rate(k: int, n: int) -> dict:
    lo, hi = clopper_pearson(k, n)
    return {"k": k, "n": n, "rate": k / n, "ci95": [lo, hi]}


def units(name: str) -> pd.DataFrame:
    return pd.read_csv(DATA / name / "units.csv.gz")


def mean_cmp(y: np.ndarray, mask: np.ndarray):
    """Welch test of y[mask] (fake treatment) vs y[~mask] from sums, like the pipeline."""
    t = mean_var(mask.sum(), y[mask].sum(), (y[mask] ** 2).sum())
    c = mean_var((~mask).sum(), y[~mask].sum(), (y[~mask] ** 2).sum())
    return welch(t, c, ALPHA)


def sums(y, x, m) -> CovariateSums:
    return CovariateSums(
        int(m.sum()),
        y[m].sum(),
        (y[m] ** 2).sum(),
        x[m].sum(),
        (x[m] ** 2).sum(),
        (x[m] * y[m]).sum(),
    )


def cuped_cmp(y: np.ndarray, x: np.ndarray, mask: np.ndarray):
    g = {"t": sums(y, x, mask), "c": sums(y, x, ~mask)}
    f = fit(g)
    raw_t = mean_var(g["t"].n, g["t"].sy, g["t"].syy)
    raw_c = mean_var(g["c"].n, g["c"].sy, g["c"].syy)
    return compare_cuped(f, raw_t, raw_c, "t", "c", ALPHA)


def ratio_cmp(yn, yd, mask):
    def est(m):
        a, b = yn[m], yd[m]
        return ratio_estimate(
            m.sum(), a.sum(), (a * a).sum(), b.sum(), (b * b).sum(), (a * b).sum()
        )

    e, c = est(mask), est(~mask)
    return compare(e.ratio, e.var, c.ratio, c.var, alpha=ALPHA)


def placebo(
    df: pd.DataFrame, control: str, metrics: list[str], runs: int, rng, cuped_x=None
) -> dict:
    c = df[df["variant"] == control].reset_index(drop=True)
    hits = dict.fromkeys(metrics, 0)
    hits_cuped = 0
    for _ in range(runs):
        mask = rng.random(len(c)) < 0.5
        for m in metrics:
            if m == "conversion_per_visit":
                p = ratio_cmp(
                    c["conversion"].to_numpy(float), c["visit"].to_numpy(float), mask
                ).p_value
            else:
                p = mean_cmp(c[m].to_numpy(float), mask).p_value
            hits[m] += p < ALPHA
        if cuped_x is not None:
            cc = cuped_cmp(c["spend"].to_numpy(float), c[cuped_x].to_numpy(float), mask)
            hits_cuped += cc.adjusted.p_value < ALPHA
    out = {
        "control_units": len(c),
        "runs": runs,
        "fpr": {m: rate(int(h), runs) for m, h in hits.items()},
    }
    if cuped_x is not None:
        out["fpr"]["spend (CUPED)"] = rate(int(hits_cuped), runs)
    return out


def semisynthetic(df: pd.DataFrame, runs: int, rng, lift: float = 1.05) -> dict:
    """Hillstrom control split in two; one half's spend × lift; true rel. lift = lift − 1."""
    c = df[df["variant"] == "no_email"].reset_index(drop=True)
    y0, x = c["spend"].to_numpy(float), c["history"].to_numpy(float)
    truth = lift - 1
    est, cov_raw, cov_cuped, est_cuped = [], 0, 0, []
    for _ in range(runs):
        mask = rng.random(len(c)) < 0.5
        y = np.where(mask, y0 * lift, y0)
        r = mean_cmp(y, mask)
        cc = cuped_cmp(y, x, mask)
        # Truth for this split: E[lift·Y | half] / E[Y | half] − 1 = lift − 1
        # because both halves are random halves of the same population.
        est.append(r.rel)
        est_cuped.append(cc.adjusted.rel)
        cov_raw += r.rel_ci_low <= truth <= r.rel_ci_high
        cov_cuped += cc.adjusted.rel_ci_low <= truth <= cc.adjusted.rel_ci_high
    return {
        "metric": "spend",
        "units": len(c),
        "runs": runs,
        "true_relative_lift": truth,
        "mean_estimate_raw": float(np.mean(est)),
        "mean_estimate_cuped": float(np.mean(est_cuped)),
        "median_estimate_raw": float(np.median(est)),
        "median_estimate_cuped": float(np.median(est_cuped)),
        # Relative lift = ratio of two means: E[1/mean] > 1/E[mean] (Jensen),
        # bias ≈ CV² of a half's mean = var(spend) / (mean² · n/2).
        "ratio_bias_approx": float(y0.var(ddof=1) / (y0.mean() ** 2 * (len(c) / 2))),
        "coverage_raw": rate(cov_raw, runs),
        "coverage_cuped": rate(cov_cuped, runs),
        "note": "truth +5% by construction; coverage is over splits. The mean estimate "
        "is biased up by the ratio-of-means (Jensen) term ratio_bias_approx: spend "
        "is non-zero for ~0.6% of units, so each half's mean is noisy",
    }


def bootstrap_ratio_diff(t: pd.DataFrame, c: pd.DataFrame, b: int, rng) -> tuple[float, float]:
    """Percentile CI of R_t − R_c, resampling units within each arm (Poisson weights)."""

    def reps(df):
        yn, yd = df["conversion"].to_numpy(float), df["visit"].to_numpy(float)
        out = np.empty(b)
        for lo in range(0, b, 100):
            w = rng.poisson(1.0, size=(min(100, b - lo), len(df)))
            out[lo : lo + len(w)] = (w @ yn) / (w @ yd)
        return out

    d = reps(t) - reps(c)
    return float(np.quantile(d, 0.025)), float(np.quantile(d, 0.975))


def delta_vs_bootstrap(df: pd.DataFrame, control: str, b: int, rng) -> list[dict]:
    c = df[df["variant"] == control]
    out = []
    for arm in sorted(set(df["variant"]) - {control}):
        t = df[df["variant"] == arm]
        both = pd.concat([t, c])
        mask = np.r_[np.ones(len(t), bool), np.zeros(len(c), bool)]
        d = ratio_cmp(both["conversion"].to_numpy(float), both["visit"].to_numpy(float), mask)
        lo, hi = bootstrap_ratio_diff(t, c, b, rng)
        out.append(
            {
                "arm": arm,
                "diff": d.diff,
                "delta_ci": [d.ci_low, d.ci_high],
                "bootstrap_ci": [lo, hi],
                "delta_width": d.ci_high - d.ci_low,
                "bootstrap_width": hi - lo,
                "width_ratio": (d.ci_high - d.ci_low) / (hi - lo),
                "resamples": b,
            }
        )
    return out


def _json(o):
    if isinstance(o, np.integer | np.bool_):
        return int(o)
    if isinstance(o, np.floating):
        return float(o)
    raise TypeError(type(o).__name__)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m datasets realchecks")
    p.add_argument("--runs", type=int, default=1000)
    p.add_argument("--bootstrap", type=int, default=2000)
    p.add_argument("--criteo-name", default="criteo_uplift-s0.05")
    a = p.parse_args(argv)
    OUT.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(SEED)
    res: dict = {"seed": SEED, "alpha": ALPHA, "placebo": {}, "delta_vs_bootstrap": {}}
    t = time.monotonic()
    names = {"hillstrom": "hillstrom", "cookie_cats": "cookie_cats", "criteo_uplift": a.criteo_name}
    for key, name in names.items():
        if not (DATA / name / "units.csv.gz").exists():
            print(f"{key}: {DATA / name} missing (run `python -m datasets adapt`); skipped")
            continue
        df = units(name)
        x = EXPERIMENTS[key]
        mets = [m for m in x.metrics]
        res["placebo"][name] = placebo(
            df, x.control, mets, a.runs, rng, cuped_x="history" if key == "hillstrom" else None
        )
        if key == "hillstrom":
            res["semisynthetic"] = semisynthetic(df, a.runs, rng)
        if "conversion_per_visit" in mets:
            res["delta_vs_bootstrap"][name] = delta_vs_bootstrap(df, x.control, a.bootstrap, rng)
        print(f"{name}: done ({time.monotonic() - t:.0f} s)")
    res["seconds"] = round(time.monotonic() - t, 1)
    text = json.dumps(res, indent=1, default=_json) + "\n"
    (OUT / "realchecks.json").write_text(text)
    print(text, end="")
    return 0
