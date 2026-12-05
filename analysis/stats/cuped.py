"""CUPED: variance reduction with a pre-experiment covariate.

Reference: A. Deng, Y. Xu, R. Kohavi, T. Walker, "Improving the Sensitivity
of Online Controlled Experiments by Utilizing Pre-Experiment Data", WSDM 2013,
§3.

For each unit, ``Y`` is the metric after first exposure and ``X`` the same
metric in the pre-period (DESIGN.md §9, D9). With θ pooled across variants,

    Y'_i = Y_i − θ (X_i − X̄)

is compared with Welch's test. Because X is pre-treatment, ``E[X̄_t − X̄_c] = 0``
and the adjusted difference stays unbiased for any fixed θ.

θ is the **pooled within-variant** regression slope (DECISIONS.md D25):

    θ = Σ_k Σ_{i∈k} (X_i − X̄_k)(Y_i − Ȳ_k) / Σ_k Σ_{i∈k} (X_i − X̄_k)²

With this θ the adjusted difference ``(Ȳ_t − Ȳ_c) − θ(X̄_t − X̄_c)`` is exactly
the OLS coefficient on the treatment dummy in ``Y ~ 1 + T + X``
(Frisch–Waugh–Lovell), which the tests check against statsmodels. The
"total" slope ``Cov(X, Y)/Var(X)`` over all units ignoring variants differs
from it only by a between-variant term of order (effect × covariate
imbalance), so both are consistent; the within-variant one makes the
regression identity exact.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass

from analysis.stats.compare import Comparison, compare, welch, welch_df
from analysis.stats.moments import Moments, cov, mean_var


@dataclass(frozen=True)
class CovariateSums:
    """Per-variant sums of the outcome Y and the covariate X."""

    n: int
    sy: float
    syy: float
    sx: float
    sxx: float
    sxy: float


@dataclass(frozen=True)
class CupedFit:
    theta: float
    x_mean: float  # pooled covariate mean X̄ over all variants
    adjusted: dict[str, Moments]  # per variant: mean and variance of Y'


def fit(groups: Mapping[str, CovariateSums]) -> CupedFit:
    """Pooled within-variant θ and per-variant moments of ``Y' = Y − θ(X − X̄)``.

    ``mean(Y'_k) = Ȳ_k − θ(X̄_k − X̄)``,
    ``var(Y'_k) = s²_{y,k} − 2θ s_{xy,k} + θ² s²_{x,k}`` (ddof = 1).
    θ = 0 when the covariate has no within-variant variance.
    """
    num = den = 0.0
    n_all = sx_all = 0.0
    for g in groups.values():
        if g.n < 1:
            continue
        num += g.sxy - g.sx * g.sy / g.n
        den += g.sxx - g.sx * g.sx / g.n
        n_all += g.n
        sx_all += g.sx
    theta = num / den if den > 0 else 0.0
    x_mean = sx_all / n_all if n_all > 0 else math.nan
    adjusted = {}
    for k, g in groups.items():
        y = mean_var(g.n, g.sy, g.syy)
        x = mean_var(g.n, g.sx, g.sxx)
        if g.n < 2:
            adjusted[k] = Moments(g.n, math.nan, math.nan)
            continue
        cxy = cov(g.n, g.sx, g.sy, g.sxy)
        var = y.var - 2 * theta * cxy + theta * theta * x.var
        adjusted[k] = Moments(g.n, y.mean - theta * (x.mean - x_mean), max(var, 0.0))
    return CupedFit(theta, x_mean, adjusted)


@dataclass(frozen=True)
class CupedComparison:
    raw: Comparison
    adjusted: Comparison
    theta: float
    variance_reduction: float


def compare_cuped(
    fitted: CupedFit, raw_t: Moments, raw_c: Moments, t: str, c: str, alpha: float = 0.05
) -> CupedComparison:
    """Welch's test on raw Y and on Y', plus the variance reduction.

    Variance reduction is reported on the effect estimate:
    ``1 − SE²(Δ') / SE²(Δ)`` with ``SE² = s_t²/n_t + s_c²/n_c``. It equals
    ``1 − Var(Y')/Var(Y)`` when the two arms have the same variances, and is
    ≈ ``ρ²(X, Y)`` within variants.
    """
    a_t, a_c = fitted.adjusted[t], fitted.adjusted[c]
    raw = welch(raw_t, raw_c, alpha)
    v_t, v_c = a_t.var / a_t.n, a_c.var / a_c.n
    adj = compare(a_t.mean, v_t, a_c.mean, v_c, welch_df(v_t, a_t.n, v_c, a_c.n), alpha)
    vr = 1 - adj.se**2 / raw.se**2 if raw.se > 0 else math.nan
    return CupedComparison(raw, adj, fitted.theta, vr)
