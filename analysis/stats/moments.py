"""Means, variances and covariances from sufficient statistics.

The Spark layer reduces each (experiment, variant, metric) group to plain sums:
``n, S_y = ΣY, S_yy = ΣY², ...``. These helpers turn sums into the sample
moments every test needs.

Precision. ``s² = (S_yy − S_y²/n)/(n−1)`` cancels when the variance is tiny
relative to the squared mean: rounding in the sums (relative error δ, at most
about n·ε for naive summation, ε ≈ 2.2e-16) becomes a relative error of about
``δ · (ȳ/s)²`` in the variance. For our metrics the coefficient of variation
``s/ȳ`` is at least about 0.1 (unit-level counts and revenue are heavy-tailed),
so the error stays negligible. ``check_precision``
guards that assumption: it raises when ``(ȳ/s)²`` is so large that cancellation
could cost more than ~1e-6 relative accuracy, rather than silently returning a
wrong variance (DESIGN.md §9). A centered sum of exactly 0 is accepted as
constant data; sums alone cannot tell it from total cancellation.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

EPS = float(np.finfo(np.float64).eps)
# (mean/sd)² above this leaves fewer than ~6 accurate digits in the variance.
MAX_CANCELLATION = 1e-6 / EPS


class PrecisionError(ArithmeticError):
    """Sums are too close to each other to give an accurate variance."""


@dataclass(frozen=True)
class Moments:
    """Sample mean and variance (ddof = 1) of one group."""

    n: int
    mean: float
    var: float


def mean_var(n: float, s: float, ss: float) -> Moments:
    """Sample mean and unbiased sample variance from ``n, ΣY, ΣY²``.

    ``var = (ΣY² − (ΣY)²/n) / (n − 1)``, clamped at 0 against rounding.
    Returns NaN variance for n < 2.
    """
    n = int(n)
    if n <= 0:
        return Moments(0, float("nan"), float("nan"))
    mean = s / n
    if n < 2:
        return Moments(n, mean, float("nan"))
    m2 = ss - s * mean
    check_precision(ss, m2)
    return Moments(n, mean, max(m2, 0.0) / (n - 1))


def cov(n: float, sx: float, sy: float, sxy: float) -> float:
    """Unbiased sample covariance from ``n, ΣX, ΣY, ΣXY``: ``(ΣXY − ΣXΣY/n)/(n − 1)``."""
    n = int(n)
    if n < 2:
        return float("nan")
    return (sxy - sx * sy / n) / (n - 1)


def check_precision(raw_second_moment: float, centered: float) -> None:
    """Raise if ``centered = ΣY² − (ΣY)²/n`` lost too many digits to cancellation."""
    if raw_second_moment <= 0 or centered == 0:
        # All zeros, or constant integer-valued data (exact sums): variance 0.
        return
    if centered < 0 or raw_second_moment / centered > MAX_CANCELLATION:
        raise PrecisionError(
            f"variance from sums loses precision: ΣY²/(ΣY² − (ΣY)²/n) = "
            f"{raw_second_moment / centered:.3g}; shift the metric before summing"
        )
