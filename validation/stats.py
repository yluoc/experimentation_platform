"""Summaries of many simulated runs: rates with exact CIs, means with CIs, sample sizes.

References
- Clopper & Pearson (1934), "The use of confidence or fiducial limits
  illustrated in the case of the binomial", Biometrika 26(4) (exact binomial CI;
  ``scipy.stats.binomtest(...).proportion_ci(method="exact")``).
- Sample size for a two-sample z-test: e.g. Kohavi, Tang, Xu, *Trustworthy
  Online Controlled Experiments* (2020), ch. 17.
- Power of the χ² SRM test under a drop fault: the noncentral χ² distribution,
  e.g. Agresti, *Categorical Data Analysis* 3rd ed. §6.6.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass

import numpy as np
from scipy import stats as sps


@dataclass(frozen=True)
class Rate:
    k: int
    n: int
    rate: float
    lo: float
    hi: float

    def fmt(self, digits: int = 4) -> str:
        return f"{self.rate:.{digits}f} [{self.lo:.{digits}f}, {self.hi:.{digits}f}]"


def rate(hits: Sequence[bool] | np.ndarray) -> Rate:
    """Proportion of True with its exact (Clopper–Pearson) 95% CI."""
    h = np.asarray(hits, dtype=bool)
    k, n = int(h.sum()), int(h.size)
    if n == 0:
        return Rate(0, 0, math.nan, math.nan, math.nan)
    ci = sps.binomtest(k, n).proportion_ci(confidence_level=0.95, method="exact")
    return Rate(k, n, k / n, float(ci.low), float(ci.high))


@dataclass(frozen=True)
class Mean:
    n: int
    mean: float
    lo: float
    hi: float
    sd: float

    def fmt(self, scale: float = 1.0, digits: int = 3, unit: str = "") -> str:
        return (
            f"{self.mean * scale:+.{digits}f}{unit} "
            f"[{self.lo * scale:+.{digits}f}, {self.hi * scale:+.{digits}f}]{unit}"
        )


def mean_ci(x: Sequence[float] | np.ndarray) -> Mean:
    """Sample mean with a normal-approximation 95% CI (``x̄ ± 1.96 s/√n``)."""
    a = np.asarray(x, dtype=float)
    a = a[np.isfinite(a)]
    n = a.size
    if n < 2:
        return Mean(n, float(a.mean()) if n else math.nan, math.nan, math.nan, math.nan)
    m, sd = float(a.mean()), float(a.std(ddof=1))
    h = float(sps.norm.ppf(0.975)) * sd / math.sqrt(n)
    return Mean(n, m, m - h, m + h, sd)


def n_per_arm(var_c: float, var_t: float, delta: float, alpha=0.05, power=0.8) -> float:
    """Units per arm for a two-sided z-test of a mean difference ``delta`` with equal arms:

    ``n = (z_{1−α/2} + z_{power})² (σ_c² + σ_t²) / Δ²``
    """
    z = sps.norm.ppf(1 - alpha / 2) + sps.norm.ppf(power)
    return float(z * z * (var_c + var_t) / (delta * delta))


def srm_power(n_total: float, drop: float, alpha: float = 0.001) -> float:
    """Probability that the 1-df χ² SRM test flags a 50/50 split in which a share
    ``drop`` of treatment units is lost.

    Of ``N`` exposed units, ``N/2`` are control and ``N/2 (1 − drop)`` are
    observed in treatment; the test compares them with ``M/2`` each,
    ``M = N (1 − drop/2)``. The statistic is noncentral χ²(1, λ) with
    ``λ = Σ (E_obs − M/2)² / (M/2) = (N drop / 2)² / M``.
    """
    m = n_total * (1 - drop / 2)
    lam = (n_total * drop / 2) ** 2 / m
    crit = sps.chi2.ppf(1 - alpha, 1)
    return float(sps.ncx2.sf(crit, 1, lam)) if lam > 0 else alpha


def qq_band(n: int, level: float = 0.95) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Expected uniform order statistics ``i/(n+1)`` and pointwise ``level`` bands
    from ``U_(i) ~ Beta(i, n + 1 − i)``."""
    i = np.arange(1, n + 1)
    a = (1 - level) / 2
    return i / (n + 1), sps.beta.ppf(a, i, n + 1 - i), sps.beta.ppf(1 - a, i, n + 1 - i)
