"""Guardrail verdicts from the CI of the relative lift (DESIGN.md §9).

A guardrail metric has a harmful direction and a tolerance δ (relative).
Orient the CI so that harm is negative, then:

- ``FAIL``: the CI lies entirely on the harmful side of 0 (a significant
  regression);
- ``PASS``: the harmful end of the CI is within δ (non-inferiority shown:
  a regression larger than δ is ruled out at the CI's level);
- ``INCONCLUSIVE``: anything else.

This is a non-inferiority test with margin δ: PASS at a two-sided 95% CI is a
one-sided test at 2.5% (e.g. S. Wellek, *Testing Statistical Hypotheses of
Equivalence and Noninferiority*, 2nd ed., 2010, ch. 2).
"""

from __future__ import annotations

import math

PASS = "PASS"
FAIL = "FAIL"
INCONCLUSIVE = "INCONCLUSIVE"


def guardrail_status(rel_ci_low: float, rel_ci_high: float, harmful: str, tolerance: float) -> str:
    """Verdict for a relative-lift CI ``[rel_ci_low, rel_ci_high]``.

    ``harmful`` is ``"increase"`` (e.g. latency) or ``"decrease"`` (e.g. revenue).
    """
    if harmful not in ("increase", "decrease"):
        raise ValueError(f"harmful must be 'increase' or 'decrease', not {harmful!r}")
    if not (tolerance >= 0):
        raise ValueError("tolerance must be >= 0")
    if math.isnan(rel_ci_low) or math.isnan(rel_ci_high):
        return INCONCLUSIVE
    # Benefit-oriented CI: harm is negative.
    lo, hi = (-rel_ci_high, -rel_ci_low) if harmful == "increase" else (rel_ci_low, rel_ci_high)
    if hi < 0:
        return FAIL
    if lo > -tolerance:
        return PASS
    return INCONCLUSIVE
