"""Detection rules for real-time guardrails (DESIGN.md §16, DECISIONS.md D54).

Pure functions. The guardrail job (Go, ``guardrails/detect``) implements the
same formulas and is checked against vectors generated from this module
(``testdata/gen_guardrail_vectors.py`` → ``testdata/guardrail_vectors.json``).

Checking every minute (or every second) is extreme peeking, so no rule here is
a fixed-horizon test:

* **Rate guardrails** (errors, crashes per request): the normal-mixture mSPRT
  of phase 3 (:func:`analysis.stats.msprt.log_mixture_lr`) applied to the
  difference in proportions, with the pooled (null) variance. Always valid
  under continuous monitoring, approximately (normal approximation; requests
  treated as independent Bernoulli trials).
* **SRM**: the anytime-valid Dirichlet-multinomial test of Lindon & Malek,
  "Anytime-Valid Inference for Multinomial Count Data", NeurIPS 2022. With a
  Dirichlet(α) prior on the cell probabilities, the Bayes factor of the
  observed counts ``x`` (n new units) against the configured split ``θ0`` is

      BF_n = [B(α + x) / B(α)] / Π_k θ0_k^{x_k},   B(a) = Π Γ(a_k) / Γ(Σ a_k).

  Under H0 the numerator is a mixture of multinomial likelihoods and the
  denominator the null likelihood, so ``BF_n`` is a nonnegative martingale
  with mean 1, and by Ville's inequality ``P(∃n: BF_n ≥ 1/α) ≤ α``. The
  anytime-valid p-value is ``p_n = min(1, min_{m≤n} 1/BF_m)``. This is exact
  for any number of looks: it needs no normal approximation.
* **Latency p99**: no clean test; a persistence rule on the ratio of
  per-window p99s.
* **Absolute max**: a hard ceiling, no statistics.
* **Incident guard**: control degrading against its own trailing baseline (or
  above the hard ceiling itself) means the platform, not the experiment, is
  broken: alert, never kill.
"""

from __future__ import annotations

import math
from collections.abc import Sequence

from scipy.special import gammaln

from analysis.stats.msprt import log_mixture_lr

# τ for rate checks is RATE_TAU_FACTOR × the configured threshold (D54).
RATE_TAU_FACTOR = 5.0
# Dirichlet prior α_k = SRM_CONCENTRATION · θ0_k (centred on the split; D54).
SRM_CONCENTRATION = 1000.0


def proportion_diff(x_t: float, n_t: float, x_c: float, n_c: float) -> tuple[float, float]:
    """``Δ̂ = x_t/n_t − x_c/n_c`` and its pooled variance ``p̂(1−p̂)(1/n_t + 1/n_c)``.

    The pooled (null) variance stays positive when one arm has no events yet,
    which the unpooled one does not. NaN when undefined.
    """
    if n_t <= 0 or n_c <= 0:
        return math.nan, math.nan
    p = (x_t + x_c) / (n_t + n_c)
    return x_t / n_t - x_c / n_c, p * (1 - p) * (1 / n_t + 1 / n_c)


def rate_log_lr(x_t: float, n_t: float, x_c: float, n_c: float, tau: float) -> float:
    """log mixture likelihood ratio of the mSPRT on a difference in proportions."""
    d, v = proportion_diff(x_t, n_t, x_c, n_c)
    if math.isnan(d):
        return math.nan
    return log_mixture_lr(d, v, tau * tau)


def update_p(prev_p: float, log_lr: float) -> float:
    """Always-valid p-value update ``p_t = min(p_{t−1}, 1/Λ_t)``; NaN looks keep ``p_{t−1}``."""
    if math.isnan(log_lr):
        return prev_p
    return min(prev_p, 1.0, math.exp(-log_lr) if log_lr < 700 else 0.0)


def rate_triggered(
    p_av: float,
    delta: float,
    n_t: float,
    n_c: float,
    *,
    alpha: float,
    threshold: float,
    min_sample: float,
) -> bool:
    """Rate guardrail: always-valid p < α **and** effect > threshold.

    Both arms need at least ``min_sample`` requests.
    """
    return n_t >= min_sample and n_c >= min_sample and p_av < alpha and delta > threshold


def dm_log_bf(
    counts: Sequence[float], weights: Sequence[float], concentration: float = SRM_CONCENTRATION
) -> float:
    """log Bayes factor of the Dirichlet-multinomial test (Lindon & Malek 2022)."""
    if len(counts) != len(weights) or len(counts) < 2:
        raise ValueError("need one weight per variant and at least two variants")
    total_w = float(sum(weights))
    theta = [w / total_w for w in weights]
    a = [concentration * t for t in theta]
    n = float(sum(counts))
    out = gammaln(sum(a)) - gammaln(sum(a) + n)
    for x, ak, tk in zip(counts, a, theta, strict=True):
        out += gammaln(ak + x) - gammaln(ak)
        if x > 0:
            out -= x * math.log(tk)
    return float(out)


def srm_sequential_p(
    count_path: Sequence[Sequence[float]],
    weights: Sequence[float],
    concentration: float = SRM_CONCENTRATION,
) -> list[float]:
    """Running anytime-valid SRM p-values for a sequence of cumulative counts."""
    p = 1.0
    out = []
    for counts in count_path:
        p = update_p(p, dm_log_bf(counts, weights, concentration))
        out.append(p)
    return out


def persistent_ratio(ratios: Sequence[float | None], threshold: float, windows: int) -> bool:
    """p99 rule: the last ``windows`` ratios all exist and exceed ``threshold``.

    A ratio is None when a window had too few requests.
    """
    if windows < 1 or len(ratios) < windows:
        return False
    return all(r is not None and r > threshold for r in ratios[-windows:])


def absolute_max(errors: float, requests: float, threshold: float, min_sample: float) -> bool:
    """Hard stop: treatment rate over the recent windows > threshold, with ≥ min_sample requests."""
    return requests >= max(min_sample, 1) and errors / requests > threshold


def control_degraded(
    recent_x: float,
    recent_n: float,
    base_x: float,
    base_n: float,
    *,
    factor: float = 2.0,
    min_increase: float = 0.01,
    min_sample: float = 500,
    ceiling: float = math.inf,
) -> bool:
    """Incident guard: control's recent rate is well above its own trailing baseline.

    Degraded if control has ≥ min_sample recent requests and either its recent
    rate exceeds ``ceiling`` (the absolute-max threshold: control itself is
    past the hard stop), or the baseline has ≥ min_sample requests and the
    recent rate is both > factor × baseline and > baseline + min_increase.
    """
    if recent_n < min_sample:
        return False
    r = recent_x / recent_n
    if r > ceiling:
        return True
    if base_n < min_sample:
        return False
    b = base_x / base_n
    return r > factor * b and r - b > min_increase
