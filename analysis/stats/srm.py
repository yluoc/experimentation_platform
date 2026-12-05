"""Sample-ratio mismatch: chi-square goodness of fit (DESIGN.md §9).

Reference: R. Kohavi, D. Tang, Y. Xu, *Trustworthy Online Controlled
Experiments* (2020), ch. 21; A. Fabijan et al., "Diagnosing Sample Ratio
Mismatch in Online Controlled Experiments", KDD 2019. Checked against
``scipy.stats.chisquare``.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass

from scipy import stats as sps

SRM_ALPHA = 0.001


@dataclass(frozen=True)
class SRMResult:
    chi2: float
    df: int
    p_value: float
    flagged: bool


def srm_test(
    observed: Sequence[float], weights: Sequence[float], alpha: float = SRM_ALPHA
) -> SRMResult:
    """``E_k = N·w_k``, ``χ² = Σ (O_k − E_k)²/E_k``, ``df = K − 1``, flag if ``p < alpha``.

    Weights are the configured split shares (normalized here). With no
    observations the test is undefined: NaN, not flagged.
    """
    if len(observed) != len(weights) or len(observed) < 2:
        raise ValueError("need one weight per variant and at least two variants")
    total_w = float(sum(weights))
    n = float(sum(observed))
    if n <= 0:
        return SRMResult(math.nan, len(observed) - 1, math.nan, False)
    chi2 = 0.0
    for o, w in zip(observed, weights, strict=True):
        e = n * w / total_w
        chi2 += (o - e) ** 2 / e
    df = len(observed) - 1
    p = float(sps.chi2.sf(chi2, df))
    return SRMResult(chi2, df, p, p < alpha)
