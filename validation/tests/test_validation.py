"""Helpers of the validation suite against references, and a tiny end-to-end smoke run."""

import json
import math

import numpy as np
import pytest
from scipy import stats as sps
from statsmodels.stats.power import NormalIndPower
from statsmodels.stats.proportion import proportion_confint

from analysis.stats.srm import srm_test
from simulator.config import Faults
from validation import report, sim, suite
from validation import stats as vs


@pytest.mark.parametrize("k,n", [(0, 10), (3, 10), (100, 2000), (1999, 2000), (2000, 2000)])
def test_rate_is_clopper_pearson(k, n):
    r = vs.rate([True] * k + [False] * (n - k))
    lo, hi = proportion_confint(k, n, alpha=0.05, method="beta")
    assert (r.k, r.n) == (k, n)
    assert math.isclose(r.lo, lo, abs_tol=1e-9) and math.isclose(r.hi, hi, abs_tol=1e-9)


def test_mean_ci():
    x = np.random.default_rng(1).normal(2.0, 3.0, 400)
    m = vs.mean_ci(x)
    h = sps.norm.ppf(0.975) * x.std(ddof=1) / 20
    assert math.isclose(m.mean, x.mean()) and math.isclose(m.hi - m.mean, h)


@pytest.mark.parametrize("sigma,delta", [(1.0, 0.1), (13.0, 0.35), (2.5, 0.01)])
def test_n_per_arm_matches_statsmodels(sigma, delta):
    ours = vs.n_per_arm(sigma**2, sigma**2, delta)
    ref = NormalIndPower().solve_power(effect_size=delta / sigma, alpha=0.05, power=0.8, ratio=1)
    # statsmodels also counts the (negligible) rejections in the wrong tail
    assert math.isclose(ours, ref, rel_tol=1e-3)


def test_srm_power_matches_monte_carlo():
    rng = np.random.default_rng(7)
    n, drop, sims = 100_000, 0.02, 4000
    c = rng.binomial(n, 0.5, sims)
    t = rng.binomial(n - c, 1 - drop)
    flagged = np.mean([srm_test([a, b], [0.5, 0.5]).flagged for a, b in zip(c, t, strict=True)])
    theory = vs.srm_power(n, drop)
    assert abs(flagged - theory) < 4 * math.sqrt(theory * (1 - theory) / sims)
    assert vs.srm_power(n, 0.0) == pytest.approx(0.001)


def test_qq_band_contains_expected_order_statistics():
    x, lo, hi = vs.qq_band(500)
    assert np.all(lo < x) and np.all(x < hi) and np.all(np.diff(x) > 0)
    assert x[0] == pytest.approx(1 / 501)


def test_sim_run_truth_and_shapes():
    r = sim.run(sim.config(3, 3000, days=4, pre_days=4, effects={"sessions": 0.1}))
    assert r.truth["sessions"]["relative"] == pytest.approx(0.1, abs=1e-12)
    assert r.truth["ctr"]["relative"] == pytest.approx(0.0, abs=1e-12)
    assert sorted({x["as_of_date"] for x in r.results}) == r.spec.as_of_dates(
        r.spec.started_at.date().max
    )
    last = sim.run(r.cfg, last_day_only=True)
    end = max(y["as_of_date"] for y in r.results)

    def key(x):
        return (x["variant"], x["metric"])

    full = sorted((x for x in r.results if x["as_of_date"] == end), key=key)
    for x, y in zip(full, sorted(last.results, key=key), strict=True):
        assert key(x) == key(y) and x["n"] == y["n"]
        if not x["is_control"]:
            assert x["p_value"] == pytest.approx(y["p_value"], rel=1e-9)


def test_light_users_drop_is_outcome_dependent():
    """Uniform drops are missing at random; light_users drops remove low-activity units."""
    out = {}
    for mode in ("uniform", "light_users"):
        cfg = sim.config(11, 40_000, days=7, pre_days=7, faults=Faults(0.2, drop_mode=mode))
        r = sim.run(cfg, last_day_only=True)
        out[mode] = r
        assert 0.12 * r.exposed["treatment"] < r.dropped_exposures < 0.22 * r.exposed["treatment"]

    def lift(r):
        return next(
            x["rel_effect"] for x in r.results if x["metric"] == "sessions" and not x["is_control"]
        )

    # Dropped units average λ = 1/E[1/λ] = e^(−σ²) ≈ 0.44 of the mean, so the
    # remaining treatment units look ≈ 0.2 · 0.56 / 0.8 ≈ 14% more active; the
    # noise on each lift here is ≈ 2%.
    assert abs(lift(out["uniform"])) < 0.07
    assert lift(out["light_users"]) > lift(out["uniform"]) + 0.07


def test_suite_smoke(tmp_path):
    """Every check and chart on a tiny plan (a handful of small runs, one process)."""
    from validation import plots
    from validation.__main__ import _table_rows, _write_runs, _write_table, read_runs

    plan = suite.Plan(
        scale=1.0,
        aa_runs=6,
        aa_users=1500,
        power_runs=4,
        power_users=(1500, 3000),
        power_effects=(0.05,),
        n80_effect=0.05,
        n80_runs=4,
        peek_runs=4,
        peek_power_runs=4,
        peek_users=1500,
        peek_days=4,
        srm_runs=4,
        srm_users=3000,
        srm_levels=(0.05,),
    )

    def run(cells):
        return suite.run_cells(cells, max_workers=1, log=lambda *_: None)

    s_aa, r_aa = suite.check_aa(plan, run)
    s_pw, r_pw = suite.check_power(plan, run)
    s_n80, r_n80 = suite.check_n80(plan, run, r_pw)
    s_pk, r_pk = suite.check_peeking(plan, run)
    s_srm, r_srm = suite.check_srm(plan, run, r_aa + r_pw)
    assert len(r_aa) == 6 * len(suite.METRICS)
    assert {r["looks"] for r in r_pk} == {4}
    assert s_n80["users_cuped"] < s_n80["users_raw"]
    assert len(s_srm["table"]) == 3
    charts = (
        plots.aa(r_aa, tmp_path)
        + plots.power(s_pw, tmp_path)
        + plots.ratio(s_pw, tmp_path)
        + plots.peeking(r_pk, s_pk, tmp_path)
        + plots.srm(s_srm, tmp_path)
    )
    assert all((tmp_path / c).stat().st_size > 1000 for c in charts)
    for name, s, recs in (
        ("aa", s_aa, r_aa),
        ("power", s_pw, r_pw),
        ("n80", s_n80, r_n80),
        ("peeking", s_pk, r_pk),
        ("srm", s_srm, r_srm),
    ):
        (tmp_path / f"{name}.json").write_text(json.dumps(s, default=str))
        _write_table(tmp_path / f"{name}.csv", _table_rows(name, s))
        _write_runs(tmp_path / f"runs_{name}.csv.gz", recs)
        back = read_runs(tmp_path / f"runs_{name}.csv.gz")
        assert [r["p"] for r in back] == [r["p"] for r in recs]  # exact float round trip
    from validation.__main__ import main

    assert main(["plots", "--out", str(tmp_path)]) == 0  # charts rebuilt from the saved files
    md = report.summary_md(tmp_path)
    assert md.count("\n| ") > 15 and "A/A false-positive rate" in md


def test_only_and_check_aa(tmp_path, capsys):
    """--only selects checks (n80 needs power); check-aa fails when a CI misses 0.05."""
    from validation.__main__ import CHECKS, _parse_only, main

    assert _parse_only(None) == set(CHECKS)
    assert _parse_only("aa, peeking") == {"aa", "peeking"}
    with pytest.raises(SystemExit, match="unknown"):
        _parse_only("aa,bogus")
    with pytest.raises(SystemExit, match="n80 needs power"):
        _parse_only("n80")

    def fpr(k, n, lo, hi):
        return {"k": k, "n": n, "rate": k / n, "lo": lo, "hi": hi}

    aa = {
        "metrics": {
            "sessions": {
                "raw": {"fpr": fpr(81, 2000, 0.032, 0.050), "fpr_ci_contains_alpha": True},
                "cuped": {"fpr": fpr(88, 2000, 0.035, 0.054), "fpr_ci_contains_alpha": True},
            }
        }
    }
    (tmp_path / "aa.json").write_text(json.dumps(aa))
    assert main(["check-aa", "--out", str(tmp_path)]) == 0
    assert "A/A check: pass" in capsys.readouterr().out
    aa["metrics"]["sessions"]["cuped"] = {
        "fpr": fpr(140, 2000, 0.059, 0.082),
        "fpr_ci_contains_alpha": False,
    }
    (tmp_path / "aa.json").write_text(json.dumps(aa))
    assert main(["check-aa", "--out", str(tmp_path)]) == 1
    out = capsys.readouterr().out
    assert "DOES NOT contain 0.05" in out and "A/A check: FAIL" in out
