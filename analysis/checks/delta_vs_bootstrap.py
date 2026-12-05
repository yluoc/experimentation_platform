"""Delta method vs bootstrap for a ratio metric (CTR), and naive per-impression coverage.

    uv run python -m analysis.checks.delta_vs_bootstrap [--seed N]

Data: user-level clicks and impressions from the simulator's behaviour model
(DESIGN.md §12, simulator/configs/e2e.toml defaults): propensity
λ ~ LogNormal(−σ²/2, σ) with σ = 0.9; sessions ~ Poisson(λ · 0.8/day · 14 days);
impressions ~ Poisson(8 per session); per-user CTR ~ Beta with mean p and
concentration 40; clicks ~ Binomial(impressions, CTR). CTR is independent of
λ, so the population ratio E[clicks]/E[impressions] is exactly p: the true
effect is known.

Part 1: for datasets of several sizes, the delta-method SE of R̂ and of
R̂_t − R̂_c against a user-level bootstrap SE (B resamples of users within each
arm), and the delta 95% CI against the bootstrap percentile CI.
Part 2: coverage of the 95% CI for R_t − R_c over many replications, for the
delta method, the naive per-impression binomial test, and (fewer reps) the
bootstrap percentile CI.
"""

from __future__ import annotations

import argparse
import math
import time

import numpy as np
from scipy import stats as sps

from analysis.stats.ratio import naive_proportion, ratio_estimate

SIGMA, SESSIONS, DAYS, IMPS, CONC = 0.9, 0.8, 14, 8.0, 40.0
Z = float(sps.norm.ppf(0.975))


def users(rng, n, p):
    lam = rng.lognormal(-(SIGMA**2) / 2, SIGMA, n)
    sessions = rng.poisson(lam * SESSIONS * DAYS)
    imps = rng.poisson(IMPS * sessions)
    ctr = rng.beta(p * CONC, (1 - p) * CONC, n)
    clicks = rng.binomial(imps, ctr)
    return clicks.astype(float), imps.astype(float)


def delta(y, x):
    n = len(y)
    return ratio_estimate(n, y.sum(), (y * y).sum(), x.sum(), (x * x).sum(), (x * y).sum())


def boot_ratios(rng, y, x, b):
    idx = rng.integers(0, len(y), size=(b, len(y)))
    return y[idx].sum(axis=1) / x[idx].sum(axis=1)


def part1(rng, sizes, b, reps):
    lines = [
        f"Part 1: delta-method vs user-level bootstrap SE (B = {b} resamples per arm), "
        f"p_c = 0.05, p_t = 0.051",
        "Bootstrap SE has Monte Carlo relative error ≈ 1/sqrt(2B) = "
        f"{100 / math.sqrt(2 * b):.1f}%. Tolerance: |SE_delta/SE_boot − 1| ≤ 5% for n ≥ 2000.",
        "",
        f"{'n/arm':>6} {'rep':>3} {'R_c':>8} {'SE_delta(R_c)':>14} {'SE_boot(R_c)':>13} "
        f"{'ratio':>6} {'SE_delta(Δ)':>12} {'SE_boot(Δ)':>11} {'ratio':>6} "
        f"{'delta 95% CI (Δ)':>22} {'bootstrap pct CI (Δ)':>22}",
    ]
    worst = {}
    for n in sizes:
        for rep in range(reps):
            yc, xc = users(rng, n, 0.05)
            yt, xt = users(rng, n, 0.051)
            dc, dt_ = delta(yc, xc), delta(yt, xt)
            bc, bt = boot_ratios(rng, yc, xc, b), boot_ratios(rng, yt, xt, b)
            bd = bt - bc
            se_c, sb_c = math.sqrt(dc.var), bc.std(ddof=1)
            se_d, sb_d = math.sqrt(dc.var + dt_.var), bd.std(ddof=1)
            d = dt_.ratio - dc.ratio
            lo, hi = np.percentile(bd, [2.5, 97.5])
            r1, r2 = se_c / sb_c, se_d / sb_d
            worst[n] = max(worst.get(n, 0), abs(r1 - 1), abs(r2 - 1))
            lines.append(
                f"{n:>6} {rep:>3} {dc.ratio:8.5f} {se_c:14.6f} {sb_c:13.6f} {r1:6.3f} "
                f"{se_d:12.6f} {sb_d:11.6f} {r2:6.3f} "
                f"  [{d - Z * se_d:+.5f}, {d + Z * se_d:+.5f}]   [{lo:+.5f}, {hi:+.5f}]"
            )
    lines.append("")
    for n, w in worst.items():
        ok = "ok" if (w <= 0.05 or n < 2000) else "FAIL"
        lines.append(f"n = {n:>6}: max |SE_delta/SE_boot − 1| = {100 * w:.1f}%  {ok}")
    return lines, all(w <= 0.05 for n, w in worst.items() if n >= 2000)


def part2(rng, n, reps, boot_reps, b):
    true = 0.051 - 0.05
    cov_d = cov_n = 0
    width_d = width_n = 0.0
    for _ in range(reps):
        yc, xc = users(rng, n, 0.05)
        yt, xt = users(rng, n, 0.051)
        dc, dt_ = delta(yc, xc), delta(yt, xt)
        d = dt_.ratio - dc.ratio
        se = math.sqrt(dc.var + dt_.var)
        cov_d += abs(d - true) <= Z * se
        width_d += 2 * Z * se
        (pc, vc), (pt, vt) = (
            naive_proportion(yc.sum(), xc.sum()),
            naive_proportion(yt.sum(), xt.sum()),
        )
        sen = math.sqrt(vc + vt)
        cov_n += abs((pt - pc) - true) <= Z * sen
        width_n += 2 * Z * sen
    cov_b = 0
    for _ in range(boot_reps):
        yc, xc = users(rng, n, 0.05)
        yt, xt = users(rng, n, 0.051)
        bd = boot_ratios(rng, yt, xt, b) - boot_ratios(rng, yc, xc, b)
        lo, hi = np.percentile(bd, [2.5, 97.5])
        cov_b += lo <= true <= hi

    def ci(k, m):
        r = sps.binomtest(k, m).proportion_ci(0.95, method="wilson")
        return f"{k / m:.4f}  (95% CI {r.low:.4f}–{r.high:.4f}, {m} reps)"

    wd, wn = width_d / reps, width_n / reps
    return [
        f"Part 2: coverage of the 95% CI for R_t − R_c (true Δ = {true:+.4f}), n = {n} users/arm",
        f"  delta method (users independent):       {ci(cov_d, reps)}, mean width {wd:.5f}",
        f"  naive per-impression binomial:          {ci(cov_n, reps)}, mean width {wn:.5f}",
        f"  bootstrap percentile (B = {b}):          {ci(cov_b, boot_reps)}",
        f"  naive SE / delta SE (mean width ratio): {width_n / width_d:.3f}",
    ], (cov_d, reps, cov_n)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m analysis.checks.delta_vs_bootstrap")
    p.add_argument("--seed", type=int, default=20261204)
    p.add_argument("--b", type=int, default=2000)
    p.add_argument("--reps", type=int, default=2000)
    a = p.parse_args(argv)
    rng = np.random.default_rng(a.seed)
    t0 = time.monotonic()
    print(
        f"# seed {a.seed}; model: λ~LogNormal(σ={SIGMA}), sessions~Poisson(λ·{SESSIONS}·{DAYS}), "
        f"impressions~Poisson({IMPS}/session), CTR~Beta(mean p, concentration {CONC})"
    )
    l1, ok1 = part1(rng, [500, 2000, 10000], a.b, 3)
    print("\n".join(l1))
    print()
    l2, (cov_d, reps, cov_n) = part2(rng, 2000, a.reps, 200, 500)
    print("\n".join(l2))
    lo_d = sps.binomtest(cov_d, reps).proportion_ci(0.95, method="wilson")
    ok2 = lo_d.low <= 0.95 <= lo_d.high and cov_n / reps < 0.90
    print()
    print(
        f"delta SE within tolerance of bootstrap: {'yes' if ok1 else 'NO'}; "
        f"delta coverage consistent with 95%: {'yes' if lo_d.low <= 0.95 <= lo_d.high else 'NO'}; "
        f"naive under-covers: {'yes' if cov_n / reps < 0.90 else 'NO'}"
    )
    print(f"# {time.monotonic() - t0:.1f}s")
    return 0 if ok1 and ok2 else 1


if __name__ == "__main__":
    raise SystemExit(main())
