"""Always-valid p-values with the normal-mixture mSPRT.

Reference: R. Johari, P. Koomen, L. Pekelis, D. Walsh, "Always Valid
Inference: Continuous Monitoring of A/B Tests", Operations Research 70(3),
2022 (arXiv:1512.04922, 2015), §4 and eq. (11) for the two-sample normal case.

At look ``t`` with effect estimate ``Δ̂_t`` (treatment − control) and its
variance ``V_t = SE_t²``, the mixture likelihood ratio against H0: Δ = 0 with
mixing distribution ``Δ ~ N(0, τ²)`` is

    Λ_t = ∫ φ(Δ̂_t; δ, V_t) φ(δ; 0, τ²) dδ / φ(Δ̂_t; 0, V_t)
        = N(Δ̂_t; 0, V_t + τ²) / N(Δ̂_t; 0, V_t)
        = sqrt(V_t / (V_t + τ²)) · exp( τ² Δ̂_t² / (2 V_t (V_t + τ²)) )

and the always-valid p-value is ``p_t = min(p_{t−1}, 1/Λ_t)`` with
``p_0 = 1``. Under H0, Λ_t is a nonnegative martingale (for Gaussian
increments), so by Ville's inequality ``P(∃t: p_t ≤ α) ≤ α``: rejecting
whenever ``p_t ≤ α`` keeps the type-I error at α however often one looks.

Our looks are daily cumulative snapshots of unit-level sums. Their increments
are only approximately independent Gaussian (units keep accruing events), so
the guarantee is approximate; phase 4 measures the false-positive rate under
daily peeking.

Choice of τ (DESIGN.md §9, DECISIONS.md D26): ``τ = mde_rel × |pre-period
mean|``, the absolute effect size of a relative minimum detectable effect
(default 2%) on the metric's pre-period scale. It uses only pre-treatment
data, and it is fixed at the first look, so the prior never depends on
outcomes. Johari et al. §5 recommend matching τ to plausible effect sizes;
power is lost when τ is far from the true effect, validity is not.
"""

from __future__ import annotations

import math
from collections.abc import Sequence

import numpy as np

DEFAULT_MDE_REL = 0.02


def log_mixture_lr(delta: float, v: float, tau2: float) -> float:
    """``log Λ = ½ log(V/(V+τ²)) + τ² Δ̂² / (2 V (V+τ²))`` (log space avoids overflow)."""
    if not (v > 0) or not (tau2 > 0) or not math.isfinite(delta):
        return math.nan
    return 0.5 * math.log(v / (v + tau2)) + tau2 * delta * delta / (2 * v * (v + tau2))


def always_valid_p(deltas: Sequence[float], variances: Sequence[float], tau2: float) -> np.ndarray:
    """The running always-valid p-value ``p_t = min(p_{t−1}, 1/Λ_t)``, ``p_0 = 1``.

    Looks with an undefined statistic (no data yet, zero variance) keep the
    previous value. Returns one p-value per look.
    """
    out = np.empty(len(deltas))
    p = 1.0
    for i, (d, v) in enumerate(zip(deltas, variances, strict=True)):
        llr = log_mixture_lr(d, v, tau2)
        if not math.isnan(llr):
            p = min(p, 1.0, math.exp(-llr))
        out[i] = p
    return out


def tau2_from_pre_mean(pre_mean: float, mde_rel: float = DEFAULT_MDE_REL) -> float:
    """``τ² = (mde_rel · |pre-period mean|)²``; NaN when the scale is unknown or zero."""
    tau = mde_rel * abs(pre_mean)
    return tau * tau if tau > 0 and math.isfinite(tau) else math.nan
