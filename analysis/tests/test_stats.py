"""Stats library against scipy/statsmodels, closed forms and exact identities.

Tolerance is 1e-9 wherever the two sides compute the same quantity exactly;
looser bounds are only used where the comparison is inherently approximate
(bootstrap, coverage), and say why.
"""

import math

import numpy as np
import pytest
import statsmodels.api as sm
from scipy import integrate
from scipy import stats as sps
from statsmodels.stats.multitest import multipletests

from analysis.stats.compare import compare, welch
from analysis.stats.cuped import CovariateSums, compare_cuped, fit
from analysis.stats.guardrail import FAIL, INCONCLUSIVE, PASS, guardrail_status
from analysis.stats.moments import Moments, PrecisionError, cov, mean_var
from analysis.stats.msprt import always_valid_p, log_mixture_lr, tau2_from_pre_mean
from analysis.stats.multiple import benjamini_hochberg
from analysis.stats.ratio import naive_proportion, ratio_estimate
from analysis.stats.srm import srm_test

REL = 1e-9


def moments(y: np.ndarray) -> Moments:
    return mean_var(len(y), y.sum(), (y * y).sum())


def sums(y, x) -> CovariateSums:
    return CovariateSums(len(y), y.sum(), (y * y).sum(), x.sum(), (x * x).sum(), (x * y).sum())


# ---- moments ----


def test_mean_var_matches_numpy():
    rng = np.random.default_rng(1)
    y = rng.lognormal(1, 1.2, 5000)
    m = moments(y)
    assert m.mean == pytest.approx(y.mean(), rel=REL)
    assert m.var == pytest.approx(y.var(ddof=1), rel=REL)
    x = rng.normal(size=5000) + 0.3 * y
    assert cov(5000, x.sum(), y.sum(), (x * y).sum()) == pytest.approx(
        np.cov(x, y, ddof=1)[0, 1], rel=REL
    )


def test_mean_var_small_and_degenerate():
    assert math.isnan(mean_var(0, 0, 0).mean)
    assert math.isnan(mean_var(1, 3, 9).var)
    assert mean_var(4, 8, 16).var == 0.0  # constant data


def test_precision_guard_rejects_catastrophic_cancellation():
    # (mean/sd)² = 1e12: the centered sum keeps only ~4 correct digits.
    y = 1e5 + np.random.default_rng(2).normal(size=1000) * 1e-1
    with pytest.raises(PrecisionError):
        moments(y)


# ---- Welch ----


@pytest.mark.parametrize("seed", [3, 4, 5])
def test_welch_matches_scipy(seed):
    rng = np.random.default_rng(seed)
    t = rng.lognormal(0.1, 1.0, 900)
    c = rng.lognormal(0.0, 1.3, 1300)
    got = welch(moments(t), moments(c), alpha=0.05)
    ref = sps.ttest_ind(t, c, equal_var=False)
    ci = ref.confidence_interval(0.95)
    assert got.diff == pytest.approx(t.mean() - c.mean(), rel=REL)
    assert got.diff / got.se == pytest.approx(ref.statistic, rel=REL)
    assert got.p_value == pytest.approx(ref.pvalue, rel=REL)
    assert got.df == pytest.approx(ref.df, rel=REL)
    assert got.ci_low == pytest.approx(ci.low, rel=REL)
    assert got.ci_high == pytest.approx(ci.high, rel=REL)


def test_relative_lift_hand_worked():
    # m_t = 11, m_c = 10, v_t = 0.04, v_c = 0.09:
    # L = 0.1; Var = 0.04/100 + 121*0.09/10000 = 0.0004 + 0.001089 = 0.001489
    r = compare(11.0, 0.04, 10.0, 0.09)
    assert r.rel == pytest.approx(0.1, rel=REL)
    assert r.rel_se == pytest.approx(math.sqrt(0.001489), rel=REL)
    z = sps.norm.ppf(0.975)
    assert r.rel_ci_low == pytest.approx(0.1 - z * math.sqrt(0.001489), rel=REL)
    # Normal inference on the absolute scale when df = inf.
    assert r.se == pytest.approx(math.sqrt(0.13), rel=REL)
    assert r.p_value == pytest.approx(2 * sps.norm.sf(1 / math.sqrt(0.13)), rel=REL)


def test_relative_lift_matches_numerical_delta_method():
    m_t, v_t, m_c, v_c = 3.7, 0.011, 3.2, 0.017
    h = 1e-6
    g_t = ((m_t + h) / m_c - (m_t - h) / m_c) / (2 * h)
    g_c = (m_t / (m_c + h) - m_t / (m_c - h)) / (2 * h)
    ref = math.sqrt(g_t**2 * v_t + g_c**2 * v_c)
    assert compare(m_t, v_t, m_c, v_c).rel_se == pytest.approx(ref, rel=1e-8)  # finite differences


# ---- ratio metrics ----


def _ctr_data(rng, n, ctr=0.05, effect=1.0):
    """Heterogeneous users: impressions ~ Poisson(lognormal), user CTR ~ Beta."""
    impressions = rng.poisson(20 * rng.lognormal(-0.5, 1.0, n))
    user_ctr = rng.beta(2, 2 / ctr - 2, n) * effect
    clicks = rng.binomial(impressions, np.minimum(user_ctr, 1))
    return clicks.astype(float), impressions.astype(float)


def test_ratio_variance_is_linearized_variance():
    """σ_y² − 2Rσ_xy + R²σ_x² = Var(Y − R X), and equals the bivariate delta method."""
    rng = np.random.default_rng(6)
    y, x = _ctr_data(rng, 4000)
    n = len(y)
    est = ratio_estimate(n, y.sum(), (y * y).sum(), x.sum(), (x * x).sum(), (x * y).sum())
    r = y.sum() / x.sum()
    assert est.ratio == pytest.approx(r, rel=REL)
    lin = np.var(y - r * x, ddof=1) / (n * x.mean() ** 2)
    assert est.var == pytest.approx(lin, rel=REL)
    grad = np.array([1 / x.mean(), -y.mean() / x.mean() ** 2])
    sigma = np.cov(np.vstack([y, x]), ddof=1)
    assert est.var == pytest.approx(grad @ sigma @ grad / n, rel=REL)


def test_ratio_delta_matches_bootstrap():
    """Delta-method SE within 7% of a 2,000-resample user-level bootstrap SE.

    The bootstrap SE itself has Monte Carlo error of about 1/sqrt(2·B) ≈ 1.6%;
    7% leaves room for that plus the delta method's first-order error.
    """
    rng = np.random.default_rng(7)
    y, x = _ctr_data(rng, 3000)
    n = len(y)
    est = ratio_estimate(n, y.sum(), (y * y).sum(), x.sum(), (x * x).sum(), (x * y).sum())
    idx = rng.integers(0, n, size=(2000, n))
    boot = y[idx].sum(axis=1) / x[idx].sum(axis=1)
    assert math.sqrt(est.var) == pytest.approx(boot.std(ddof=1), rel=0.07)


def test_naive_per_impression_under_covers():
    """A/A coverage of the CTR difference: delta method ≈ 95%, naive well below."""
    rng = np.random.default_rng(8)
    z = sps.norm.ppf(0.975)
    cover_delta = cover_naive = 0
    reps = 300
    for _ in range(reps):
        arms = []
        for _ in range(2):
            y, x = _ctr_data(rng, 1500)
            n = len(y)
            d = ratio_estimate(n, y.sum(), (y * y).sum(), x.sum(), (x * x).sum(), (x * y).sum())
            arms.append((d, naive_proportion(y.sum(), x.sum())))
        (dt, nt), (dc, nc) = arms
        diff = dt.ratio - dc.ratio  # truth is 0
        cover_delta += abs(diff) <= z * math.sqrt(dt.var + dc.var)
        cover_naive += abs(diff) <= z * math.sqrt(nt[1] + nc[1])
    # Binomial SE of a 95% coverage over 300 reps is 1.3%; 0.91 is 3 SE below.
    assert cover_delta / reps > 0.91
    assert cover_naive / reps < 0.85


def test_ratio_undefined_without_denominator():
    est = ratio_estimate(10, 0, 0, 0, 0, 0)
    assert math.isnan(est.ratio) and math.isnan(est.var)


# ---- CUPED ----


def _cuped_data(rng, effects):
    groups, ys, xs, ts = {}, [], [], []
    for k, (name, eff) in enumerate(effects.items()):
        n = 2000 + 300 * k
        lam = rng.lognormal(-0.4, 0.9, n)
        x = rng.poisson(14 * lam).astype(float)
        y = rng.poisson(14 * lam * (1 + eff)).astype(float)
        groups[name] = sums(y, x)
        ys.append(y)
        xs.append(x)
        ts.append(np.full(n, k))
    return groups, np.concatenate(ys), np.concatenate(xs), np.concatenate(ts)


@pytest.mark.parametrize("effects", [{"c": 0, "t": 0.03}, {"c": 0, "a": 0.02, "b": -0.04}])
def test_cuped_equals_ols_with_covariate(effects):
    """Adjusted difference == OLS coefficient on the variant dummy in Y ~ 1 + T + X."""
    rng = np.random.default_rng(9)
    groups, y, x, t = _cuped_data(rng, effects)
    f = fit(groups)
    names = list(effects)
    dummies = np.column_stack([(t == k).astype(float) for k in range(1, len(names))])
    design = sm.add_constant(np.column_stack([dummies, x - x.mean()]))
    ols = sm.OLS(y, design).fit(cov_type="HC2")
    assert f.theta == pytest.approx(ols.params[-1], rel=REL)
    for k, name in enumerate(names[1:], start=1):
        c = compare_cuped(f, moments(y[t == k]), moments(y[t == 0]), name, "c")
        assert c.adjusted.diff == pytest.approx(ols.params[k], rel=REL)
        # Welch-on-Y' treats θ as known; OLS-HC2 also accounts for estimating it.
        # They agree to O(1/n).
        assert c.adjusted.se == pytest.approx(ols.bse[k], rel=2e-3)


def test_cuped_adjusted_means_and_variance_reduction():
    rng = np.random.default_rng(10)
    groups, y, x, t = _cuped_data(rng, {"c": 0, "t": 0.0})
    f = fit(groups)
    for k, name in enumerate(["c", "t"]):
        yk, xk = y[t == k], x[t == k]
        adj = yk - f.theta * (xk - x.mean())
        assert f.adjusted[name].mean == pytest.approx(adj.mean(), rel=REL)
        assert f.adjusted[name].var == pytest.approx(adj.var(ddof=1), rel=REL)
    c = compare_cuped(f, moments(y[t == 1]), moments(y[t == 0]), "t", "c")
    rho2 = np.mean([np.corrcoef(x[t == k], y[t == k])[0, 1] ** 2 for k in (0, 1)])
    assert c.variance_reduction == pytest.approx(rho2, abs=0.02)  # ≈ ρ² within variants
    assert c.variance_reduction > 0.5


def test_cuped_without_covariate_variance_is_raw_welch():
    rng = np.random.default_rng(11)
    y_t, y_c = rng.normal(1, 1, 500), rng.normal(1, 1, 600)
    zero = np.zeros
    f = fit({"t": sums(y_t, zero(500)), "c": sums(y_c, zero(600))})
    c = compare_cuped(f, moments(y_t), moments(y_c), "t", "c")
    assert f.theta == 0.0
    assert c.adjusted.diff == pytest.approx(c.raw.diff, rel=REL)
    assert c.adjusted.p_value == pytest.approx(c.raw.p_value, rel=REL)
    assert c.variance_reduction == pytest.approx(0.0, abs=1e-12)


# ---- SRM ----


@pytest.mark.parametrize(
    ("obs", "w"),
    [([5000, 5100], [0.5, 0.5]), ([3400, 3300, 3350], [0.34, 0.33, 0.33]), ([10, 0], [1, 1])],
)
def test_srm_matches_scipy(obs, w):
    r = srm_test(obs, w)
    exp = np.array(w) / sum(w) * sum(obs)
    ref = sps.chisquare(obs, exp)
    assert r.chi2 == pytest.approx(ref.statistic, rel=REL)
    assert r.p_value == pytest.approx(ref.pvalue, rel=REL)


def test_srm_flags_only_below_threshold():
    assert not srm_test([5000, 5100], [1, 1]).flagged
    assert srm_test([5000, 5400], [1, 1]).flagged  # p ≈ 1.1e-4
    assert not srm_test([0, 0], [1, 1]).flagged


# ---- mSPRT ----


@pytest.mark.parametrize(("delta", "v", "tau2"), [(0.3, 0.04, 0.01), (-1.2, 0.5, 2.0), (0, 1, 1)])
def test_mixture_lr_matches_numerical_integral(delta, v, tau2):
    """Λ = ∫ φ(Δ̂; δ, V) φ(δ; 0, τ²) dδ / φ(Δ̂; 0, V)."""
    num, _ = integrate.quad(
        lambda d: sps.norm.pdf(delta, d, math.sqrt(v)) * sps.norm.pdf(d, 0, math.sqrt(tau2)),
        -np.inf,
        np.inf,
        epsabs=0,
        epsrel=1e-12,
    )
    ref = num / sps.norm.pdf(delta, 0, math.sqrt(v))
    assert math.exp(log_mixture_lr(delta, v, tau2)) == pytest.approx(ref, rel=REL)
    # and the closed form as a ratio of two normal densities
    ratio = sps.norm.pdf(delta, 0, math.sqrt(v + tau2)) / sps.norm.pdf(delta, 0, math.sqrt(v))
    assert math.exp(log_mixture_lr(delta, v, tau2)) == pytest.approx(ratio, rel=REL)


def test_always_valid_p_is_running_min_and_skips_undefined_looks():
    deltas = [0.0, 0.5, float("nan"), 0.1, 1.0]
    variances = [1.0, 0.1, 0.1, 0.05, 0.02]
    p = always_valid_p(deltas, variances, tau2=0.04)
    assert p[0] == pytest.approx(min(1.0, math.exp(-log_mixture_lr(0, 1, 0.04))))
    assert p[2] == p[1]
    assert all(p[i + 1] <= p[i] for i in range(len(p) - 1))
    assert p[-1] == pytest.approx(min(p[-2], math.exp(-log_mixture_lr(1.0, 0.02, 0.04))), rel=REL)


def test_always_valid_p_no_overflow():
    p = always_valid_p([50.0], [1e-6], tau2=1.0)
    assert p[0] == 0.0


def test_tau2():
    assert tau2_from_pre_mean(10.0) == pytest.approx(0.04, rel=REL)
    assert math.isnan(tau2_from_pre_mean(0.0))


# ---- Benjamini-Hochberg ----


def test_bh_matches_statsmodels():
    rng = np.random.default_rng(12)
    p = np.concatenate([rng.uniform(size=20), rng.uniform(0, 0.01, size=5)])
    ref = multipletests(p, method="fdr_bh")[1]
    np.testing.assert_allclose(benjamini_hochberg(p), ref, rtol=REL)


def test_bh_ignores_nan():
    got = benjamini_hochberg([0.01, float("nan"), 0.04])
    ref = multipletests([0.01, 0.04], method="fdr_bh")[1]
    assert math.isnan(got[1])
    np.testing.assert_allclose(got[[0, 2]], ref, rtol=REL)


# ---- guardrails ----


@pytest.mark.parametrize(
    ("lo", "hi", "harmful", "want"),
    [
        (0.01, 0.05, "increase", FAIL),  # latency up, significant
        (-0.03, 0.015, "increase", PASS),  # worst case +1.5% < 2%
        (-0.01, 0.03, "increase", INCONCLUSIVE),
        (-0.05, -0.01, "decrease", FAIL),  # revenue down, significant
        (-0.015, 0.02, "decrease", PASS),
        (-0.03, 0.01, "decrease", INCONCLUSIVE),
        (float("nan"), float("nan"), "increase", INCONCLUSIVE),
    ],
)
def test_guardrail_status(lo, hi, harmful, want):
    assert guardrail_status(lo, hi, harmful, 0.02) == want
