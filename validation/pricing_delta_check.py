"""Independent check of the delta method on the pricing demand model (phase 17).

    python -m validation.pricing_delta_check > docs/results/v2/pricing/delta-check.txt

Draws the pricing-sim demand model in numpy (quotes 1 + Poisson(1.5); booking
probability 0.06 + 0.48 Beta(4, 4), minus 2 pp under treatment; 8% of
bookings cancelled), 3,000 replications of 5,000 riders per arm, and checks
the delta-method SE (the formula the SQL engine implements; matched to 1e-12
in analysis/tests/test_pricing_metrics.py) against the spread of the
estimates, and its 95% CI coverage of the true effect. No Go, Kafka or SQL:
it separates the statistics from the simulator and the pipeline.
"""

from __future__ import annotations

import numpy as np
from scipy import stats as sps

REPS, N = 3000, 5000


def ratio(y: np.ndarray, d: np.ndarray) -> tuple[float, float]:
    r = y.sum() / d.sum()
    return r, float(np.var(y - r * d, ddof=1) / (len(y) * d.mean() ** 2))


def main() -> None:
    rng = np.random.default_rng(11)
    print(f"# python -m validation.pricing_delta_check   ({REPS} replications, {N} riders per arm)")
    for name, truth in (("booking_conversion", -0.02), ("cancellation_rate", 0.0)):
        diffs, ses, cover = [], [], 0
        for _ in range(REPS):
            est = []
            for shift in (-0.02, 0.0):
                q = 1 + rng.poisson(1.5, N)
                b = rng.binomial(q, 0.06 + 0.48 * rng.beta(4, 4, N) + shift).astype(float)
                c = rng.binomial(b.astype(int), 0.08).astype(float)
                conv = name == "booking_conversion"
                est.append(ratio(b, q.astype(float)) if conv else ratio(c, b))
            (rt, vt), (rc, vc) = est
            d, se = rt - rc, np.sqrt(vt + vc)
            diffs.append(d)
            ses.append(se)
            cover += abs(d - truth) <= 1.959964 * se
        ci = sps.binomtest(cover, REPS).proportion_ci(method="exact")
        print(
            f"{name:20s} truth {truth:+.3f}: sd(estimate)/mean SE = "
            f"{np.std(diffs, ddof=1) / np.mean(ses):.3f}; 95% CI coverage = {cover / REPS:.3f} "
            f"[{ci.low:.3f}, {ci.high:.3f}]"
        )


if __name__ == "__main__":
    main()
