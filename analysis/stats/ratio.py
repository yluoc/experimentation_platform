"""Ratio metrics with user-level randomization (delta method).

A ratio metric such as CTR is ``R = ΣY / ΣX`` over all units of a variant
(clicks / impressions). Units are the independent observations, and the
impressions of one user are not. Treating impressions as independent
underestimates the variance, which is what :func:`naive_proportion` does on
purpose so validation can show it under-covers.

References
- A. Deng, U. Knoblich, J. Lu, "Applying the Delta Method in Metric
  Analytics: A Practical Guide with Novel Ideas", KDD 2018, §3 (eq. 3).
- Casella & Berger, *Statistical Inference*, 2nd ed., §5.5.4 (bivariate delta
  method).
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from analysis.stats.moments import cov, mean_var


@dataclass(frozen=True)
class RatioEstimate:
    """``R̂ = Ȳ/X̄`` and its delta-method variance for one variant."""

    n: int
    ratio: float
    var: float  # Var(R̂), the squared standard error
    mean_y: float
    mean_x: float


def ratio_estimate(
    n: float, sy: float, syy: float, sx: float, sxx: float, sxy: float
) -> RatioEstimate:
    """Delta-method variance of ``R̂ = ΣY/ΣX`` from unit-level sums.

    With unit means ``μ_x, μ_y``, sample variances ``σ_x², σ_y²`` and covariance
    ``σ_xy`` (all ddof = 1):

        Var(R̂) ≈ (1 / (n μ_x²)) · [σ_y² − 2 R σ_xy + R² σ_x²]

    This is the first-order Taylor expansion of ``f(Ȳ, X̄) = Ȳ/X̄`` around
    ``(μ_y, μ_x)``, with gradient ``(1/μ_x, −μ_y/μ_x²)`` and
    ``Cov(Ȳ, X̄) = Σ/n`` (Deng et al. 2018, eq. 3).
    """
    n = int(n)
    my = mean_var(n, sy, syy)
    mx = mean_var(n, sx, sxx)
    if n < 2 or sx == 0:
        return RatioEstimate(n, math.nan, math.nan, my.mean, mx.mean)
    r = sy / sx
    c = cov(n, sx, sy, sxy)
    var = (my.var - 2 * r * c + r * r * mx.var) / (n * mx.mean**2)
    return RatioEstimate(n, r, max(var, 0.0), my.mean, mx.mean)


def naive_proportion(successes: float, trials: float) -> tuple[float, float]:
    """The *wrong* per-trial variance: ``p = ΣY/ΣX``, ``Var = p(1 − p)/ΣX``.

    Treats every denominator unit (each impression) as an independent
    Bernoulli trial. Correct only if trials are independent; with
    user-level randomization they are not, and this under-covers
    (docs/results/phase3-delta-vs-bootstrap.txt). Kept for comparison only.
    """
    if trials <= 0:
        return math.nan, math.nan
    p = successes / trials
    return p, p * (1 - p) / trials
