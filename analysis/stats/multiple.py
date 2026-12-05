"""Multiple-testing adjustment for secondary metrics.

Reference: Y. Benjamini, Y. Hochberg, "Controlling the False Discovery Rate:
A Practical and Powerful Approach to Multiple Testing", JRSS B 57(1), 1995.
Checked against ``statsmodels.stats.multitest.multipletests(method="fdr_bh")``.

Policy (DESIGN.md §9): raw p-values are always reported; BH is applied only
across *secondary* metrics; the primary metric is pre-registered and
guardrails are never adjusted.
"""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np


def benjamini_hochberg(p_values: Sequence[float]) -> np.ndarray:
    """BH-adjusted p-values (q-values), in the input order.

    Sort ascending ``p_(1) ≤ … ≤ p_(m)``; ``q_(i) = min_{j ≥ i} min(1, m·p_(j)/j)``.
    NaN inputs stay NaN and do not count towards m.
    """
    p = np.asarray(p_values, dtype=float)
    out = np.full(p.shape, np.nan)
    ok = ~np.isnan(p)
    m = int(ok.sum())
    if m == 0:
        return out
    pv = p[ok]
    order = np.argsort(pv, kind="stable")
    ranked = pv[order] * m / np.arange(1, m + 1)
    q = np.minimum.accumulate(ranked[::-1])[::-1]
    q = np.minimum(q, 1.0)
    adj = np.empty(m)
    adj[order] = q
    out[ok] = adj
    return out
