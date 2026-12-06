"""Guardrail detection rules (analysis/stats/sequential.py) against scipy,
statsmodels, numerical integration and seeded A/A simulations."""

import math

import numpy as np
import pytest
from scipy import integrate
from scipy import stats as sps
from scipy.special import gammaln
from statsmodels.stats.proportion import proportions_ztest

from analysis.stats.sequential import (
    SRM_CONCENTRATION,
    absolute_max,
    control_degraded,
    dm_log_bf,
    persistent_ratio,
    proportion_diff,
    rate_log_lr,
    rate_triggered,
    srm_sequential_p,
    update_p,
)


def test_pooled_z_matches_statsmodels():
    d, v = proportion_diff(130, 10_000, 100, 9_800)
    z, _ = proportions_ztest([130, 100], [10_000, 9_800])
    assert d / math.sqrt(v) == pytest.approx(z, rel=1e-12)


def test_rate_log_lr_is_the_normal_mixture():
    # Λ = ∫ N(d; δ, V) N(δ; 0, τ²) dδ / N(d; 0, V), by quadrature.
    x_t, n_t, x_c, n_c, tau = 160, 10_000, 100, 10_000, 0.01
    d, v = proportion_diff(x_t, n_t, x_c, n_c)
    num, _ = integrate.quad(
        lambda s: sps.norm.pdf(d, s, math.sqrt(v)) * sps.norm.pdf(s, 0, tau), -0.2, 0.2, points=[d]
    )
    assert rate_log_lr(x_t, n_t, x_c, n_c, tau) == pytest.approx(
        math.log(num / sps.norm.pdf(d, 0, math.sqrt(v))), rel=1e-8
    )
    assert math.isnan(rate_log_lr(0, 0, 1, 10, tau))


def test_update_p_is_running_min():
    p = 1.0
    for llr, want in [
        (math.nan, 1.0),
        (-1.0, 1.0),
        (math.log(10), 0.1),
        (math.log(2), 0.1),
        (math.log(1000), 0.001),
    ]:
        p = update_p(p, llr)
        assert p == pytest.approx(want)
    assert update_p(1.0, 1e6) == 0.0


@pytest.mark.parametrize(
    ("counts", "weights"),
    [
        ([480, 520], [1, 1]),
        ([0, 37], [1, 1]),
        ([1200, 2500, 1300], [1, 2, 1]),
        ([10, 0, 3], [0.2, 0.3, 0.5]),
    ],
)
def test_dm_log_bf_matches_scipy(counts, weights):
    theta = np.asarray(weights, float) / sum(weights)
    n = int(sum(counts))
    want = sps.dirichlet_multinomial.logpmf(
        counts, SRM_CONCENTRATION * theta, n
    ) - sps.multinomial.logpmf(counts, n, theta)
    assert dm_log_bf(counts, weights) == pytest.approx(want, rel=1e-10, abs=1e-10)


def test_dm_bf_is_one_with_no_data():
    assert dm_log_bf([0, 0], [1, 1]) == 0.0
    with pytest.raises(ValueError):
        dm_log_bf([1], [1])


def _dm_log_bf_vec(c, theta, conc=SRM_CONCENTRATION):
    a = conc * theta
    n = c.sum(axis=-1)
    return (
        gammaln(a.sum())
        - gammaln(a.sum() + n)
        + (gammaln(a + c) - gammaln(a) - c * np.log(theta)).sum(axis=-1)
    )


def test_srm_sequential_aa_false_alarm_rate_below_alpha():
    # 2,000 A/A experiments, 50/50, 600 looks of 25 new units each (15,000
    # units): rejecting the first time p < 0.05 must happen in <= 5% of them.
    rng = np.random.default_rng(20261205)
    runs, looks, per = 2000, 600, 25
    theta = np.array([0.5, 0.5])
    t = rng.binomial(per, 0.5, size=(runs, looks)).cumsum(axis=1)
    c = np.stack([t, per * np.arange(1, looks + 1) - t], axis=-1)
    reject = (_dm_log_bf_vec(c, theta) >= math.log(1 / 0.05)).any(axis=1)
    rate = reject.mean()
    se = math.sqrt(0.05 * 0.95 / runs)
    assert rate <= 0.05 + 2 * se, rate
    # And the scalar implementation agrees with the vectorized one.
    path = c[0, :50]
    p = srm_sequential_p(path.tolist(), [1, 1])
    assert p[-1] == pytest.approx(min(1.0, np.exp(-_dm_log_bf_vec(path, theta)).min()), rel=1e-9)


def test_srm_sequential_detects_five_percent_loss():
    # Treatment loses 5% of its units: detected at alpha 0.001 in nearly every
    # run by 100k units (a 2% loss is not: it needs several hundred thousand).
    rng = np.random.default_rng(7)
    runs, looks, per = 200, 100, 1000
    q = 0.5 * 0.95 / (0.5 * 0.95 + 0.5)
    t = rng.binomial(per, q, size=(runs, looks)).cumsum(axis=1)
    c = np.stack([t, per * np.arange(1, looks + 1) - t], axis=-1)
    detected = (_dm_log_bf_vec(c, np.array([0.5, 0.5])) >= math.log(1 / 0.001)).any(axis=1)
    assert detected.mean() > 0.9


def test_rate_msprt_aa_false_alarm_rate_below_alpha():
    # 2,000 A/A experiments with a 1% error rate, 300 looks of 400 requests per arm.
    rng = np.random.default_rng(11)
    runs, looks, per, p0, tau = 2000, 300, 400, 0.01, 0.01
    xt = rng.binomial(per, p0, size=(runs, looks)).cumsum(axis=1)
    xc = rng.binomial(per, p0, size=(runs, looks)).cumsum(axis=1)
    n = per * np.arange(1, looks + 1)
    p = (xt + xc) / (2 * n)
    v = p * (1 - p) * 2 / n
    d = (xt - xc) / n
    with np.errstate(divide="ignore", invalid="ignore"):
        llr = 0.5 * np.log(v / (v + tau**2)) + tau**2 * d**2 / (2 * v * (v + tau**2))
    reject = (np.nan_to_num(llr, nan=-np.inf) >= math.log(1 / 0.05)).any(axis=1)
    assert reject.mean() <= 0.05 + 2 * math.sqrt(0.05 * 0.95 / runs), reject.mean()


def test_rate_triggered_needs_all_three():
    kw = {"alpha": 0.01, "threshold": 0.002, "min_sample": 1000}
    assert rate_triggered(0.001, 0.01, 5000, 5000, **kw)
    assert not rate_triggered(0.02, 0.01, 5000, 5000, **kw)  # not significant
    assert not rate_triggered(0.001, 0.001, 5000, 5000, **kw)  # effect below threshold
    assert not rate_triggered(0.001, -0.01, 5000, 5000, **kw)  # improvement
    assert not rate_triggered(0.001, 0.01, 999, 5000, **kw)  # too few requests


def test_persistent_ratio():
    assert persistent_ratio([1.0, 1.6, 1.7, 1.8], 1.5, 3)
    assert not persistent_ratio([1.6, 1.7, 1.4, 1.8], 1.5, 3)
    assert not persistent_ratio(
        [1.6, None, 1.8], 1.5, 3
    )  # a window without enough requests breaks the run
    assert not persistent_ratio([1.6, 1.7], 1.5, 3)


def test_absolute_max():
    assert absolute_max(60, 1000, 0.05, 500)
    assert not absolute_max(50, 1000, 0.05, 500)
    assert not absolute_max(400, 499, 0.05, 500)
    assert not absolute_max(0, 0, 0.05, 0)


def test_control_degraded():
    assert control_degraded(50, 1000, 100, 10_000)  # 5% vs 1% baseline
    assert not control_degraded(15, 1000, 100, 10_000)  # 1.5%: not 2x
    assert not control_degraded(3, 100, 100, 10_000)  # too few recent requests
    assert not control_degraded(50, 1000, 10, 100)  # no baseline yet ...
    assert control_degraded(
        80, 1000, 10, 100, ceiling=0.05
    )  # ... unless control is past the hard stop itself
