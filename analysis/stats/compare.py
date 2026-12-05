"""Two-sample comparisons: Welch's t-test and the relative-lift delta method.

Every comparison is treatment ``t`` against control ``c`` from two
independent estimates ``m_t, m_c`` with sampling variances ``v_t, v_c``
(squared standard errors). Mean metrics use ``v = s²/n`` and Welch's t
distribution; ratio metrics and CUPED-adjusted means use the same code with
their own ``v`` (DESIGN.md §9).

References
- B. L. Welch, "The generalization of 'Student's' problem when several
  different population variances are involved", Biometrika 34 (1947).
  F. E. Satterthwaite, "An approximate distribution of estimates of variance
  components", Biometrics Bulletin 2 (1946). Checked against
  ``scipy.stats.ttest_ind_from_stats(equal_var=False)``.
- Delta method for a ratio of independent means: e.g. Casella & Berger,
  *Statistical Inference*, 2nd ed., §5.5.4; A. Deng, U. Knoblich, J. Lu,
  "Applying the Delta Method in Metric Analytics", KDD 2018, §3.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from scipy import stats as sps

from analysis.stats.moments import Moments


@dataclass(frozen=True)
class Comparison:
    """Treatment minus control, on the absolute and the relative scale.

    ``df`` is ``inf`` for normal (z) inference. Relative-lift fields always use
    the normal approximation.
    """

    mean_t: float
    mean_c: float
    diff: float
    se: float
    df: float
    p_value: float
    ci_low: float
    ci_high: float
    rel: float
    rel_se: float
    rel_ci_low: float
    rel_ci_high: float


def welch_df(v_t: float, n_t: int, v_c: float, n_c: int) -> float:
    """Welch–Satterthwaite degrees of freedom for estimator variances ``v_k = s_k²/n_k``.

    ``df = (v_t + v_c)² / (v_t²/(n_t − 1) + v_c²/(n_c − 1))``
    """
    den = v_t * v_t / (n_t - 1) + v_c * v_c / (n_c - 1)
    if den == 0:
        return math.inf
    return (v_t + v_c) ** 2 / den


def compare(
    m_t: float, v_t: float, m_c: float, v_c: float, df: float = math.inf, alpha: float = 0.05
) -> Comparison:
    """Compare two independent estimates.

    Absolute: ``Δ = m_t − m_c``, ``SE = sqrt(v_t + v_c)``, statistic ``Δ/SE``
    against Student-t(``df``) (normal when ``df`` is inf), two-sided p-value and
    ``Δ ± q_{1−α/2} · SE``.

    Relative lift ``L = m_t/m_c − 1``. With independent arms, the first-order
    delta method gives

        Var(L̂) ≈ v_t / m_c²  +  m_t² · v_c / m_c⁴

    (gradient of ``f(a, b) = a/b − 1`` is ``(1/b, −a/b²)``), and the CI is
    ``L ± z_{1−α/2} · sqrt(Var(L̂))``. NaN when ``m_c = 0``.
    """
    diff = m_t - m_c
    var = v_t + v_c
    se = math.sqrt(var) if var >= 0 else math.nan
    dist = sps.norm if math.isinf(df) else sps.t(df)
    q = float(dist.ppf(1 - alpha / 2))
    if se > 0:
        p = float(2 * dist.sf(abs(diff) / se))
    else:
        p = math.nan
    if m_c != 0:
        rel = m_t / m_c - 1
        rel_var = v_t / m_c**2 + m_t**2 * v_c / m_c**4
        rel_se = math.sqrt(rel_var)
    else:
        rel = rel_se = math.nan
    z = float(sps.norm.ppf(1 - alpha / 2))
    return Comparison(
        mean_t=m_t,
        mean_c=m_c,
        diff=diff,
        se=se,
        df=df,
        p_value=p,
        ci_low=diff - q * se,
        ci_high=diff + q * se,
        rel=rel,
        rel_se=rel_se,
        rel_ci_low=rel - z * rel_se,
        rel_ci_high=rel + z * rel_se,
    )


def welch(t: Moments, c: Moments, alpha: float = 0.05) -> Comparison:
    """Welch's unequal-variance t-test of ``mean_t − mean_c`` (DESIGN.md §9).

    ``SE = sqrt(s_t²/n_t + s_c²/n_c)``, ``df`` from :func:`welch_df`,
    ``p = 2·(1 − F_t(|Δ|/SE; df))``, ``CI = Δ ± t_{1−α/2, df}·SE``.
    """
    v_t = t.var / t.n
    v_c = c.var / c.n
    return compare(t.mean, v_t, c.mean, v_c, welch_df(v_t, t.n, v_c, c.n), alpha)
