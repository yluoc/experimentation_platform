"""Results layer (suffstats -> results rows): wiring of the stats functions."""

import datetime as dt
import math

import numpy as np
import pytest

from analysis import spec as spec_mod
from analysis.metrics import DEFAULT_METRICS, METRICS
from analysis.results import COLUMN_NAMES, analyze
from analysis.stats.compare import welch
from analysis.stats.moments import mean_var
from analysis.stats.msprt import always_valid_p, tau2_from_pre_mean
from analysis.stats.multiple import benjamini_hochberg
from analysis.stats.srm import srm_test

SPEC = spec_mod.from_dict(
    {
        "experiment_id": 7,
        "key": "x",
        "started_at": "2026-02-01T00:00:00Z",
        "primary_metric": "sessions",
        "guardrails": ["latency_per_session"],
        "variants": [
            {"key": "c", "weight": 0.5, "is_control": True},
            {"key": "t", "weight": 0.5},
        ],
    }
)


def synth(rng, days=5, n0=400, effect=0.05):
    """Suffstats rows from simulated units, plus the unit arrays for reference checks."""
    units = {}
    for v, eff in (("c", 0.0), ("t", effect)):
        n = n0 + (37 if v == "t" else 0)
        lam = rng.lognormal(-0.4, 0.9, n)
        start = rng.integers(0, days, n)  # first-exposure day
        units[v] = {"lam": lam, "start": start, "eff": eff, "pre": rng.poisson(5 * lam)}
    rows, arrays = [], {}
    for d in range(days):
        as_of = dt.date(2026, 2, 1) + dt.timedelta(days=d)
        for v, u in units.items():
            inc = u["start"] <= d
            lam = u["lam"][inc]
            exposure_days = d - u["start"][inc] + 1
            sess = rng.poisson(lam * exposure_days * (1 + u["eff"])).astype(float)
            imp = rng.poisson(8 * sess).astype(float)
            clicks = rng.binomial(imp.astype(int), 0.05).astype(float)
            lat = sess * 250.0
            rev = np.zeros_like(sess)
            pre = u["pre"][inc].astype(float)
            ys = {
                "sessions": sess,
                "impressions": imp,
                "clicks": clicks,
                "revenue": rev,
                "latency_ms": lat,
            }
            arrays[(as_of, v)] = (ys, pre)
            for m in (METRICS[k] for k in DEFAULT_METRICS):
                y = ys[m.numerator]
                r = {
                    "experiment_id": 7,
                    "variant": v,
                    "metric": m.name,
                    "kind": m.kind,
                    "as_of_date": as_of,
                    "n": int(inc.sum()),
                    "n_multi_variant": 0,
                    "n_no_pre": int((pre == 0).sum()),
                    "sum_y": y.sum(),
                    "sum_y2": (y * y).sum(),
                }
                if m.kind == "mean":
                    x = pre * (ys[m.numerator].mean() / max(sess.mean(), 1e-9))
                    r.update(
                        sum_x=x.sum(),
                        sum_x2=(x * x).sum(),
                        sum_xy=(x * y).sum(),
                        sum_d=None,
                        sum_d2=None,
                        sum_yd=None,
                    )
                else:
                    dd = ys[m.denominator]
                    r.update(
                        sum_d=dd.sum(),
                        sum_d2=(dd * dd).sum(),
                        sum_yd=(y * dd).sum(),
                        sum_x=None,
                        sum_x2=None,
                        sum_xy=None,
                    )
                rows.append(r)
    return rows, arrays


@pytest.fixture(scope="module")
def synthetic():
    rows, arrays = synth(np.random.default_rng(3))
    return rows, arrays, analyze(SPEC, rows)


def pick(res, day, variant, metric):
    (r,) = [
        r
        for r in res
        if r["as_of_date"].day == day and r["variant"] == variant and r["metric"] == metric
    ]
    return r


def test_shape_and_columns(synthetic):
    _, _, res = synthetic
    assert len(res) == 5 * 2 * len(DEFAULT_METRICS)
    assert all(list(r) == COLUMN_NAMES for r in res)
    assert all(not (isinstance(v, float) and math.isnan(v)) for r in res for v in r.values())


def test_raw_welch_and_roles(synthetic):
    rows, arrays, res = synthetic
    r = pick(res, 5, "t", "sessions")
    ys_t, _ = arrays[(dt.date(2026, 2, 5), "t")]
    ys_c, _ = arrays[(dt.date(2026, 2, 5), "c")]
    y_t, y_c = ys_t["sessions"], ys_c["sessions"]
    ref = welch(
        mean_var(len(y_t), y_t.sum(), (y_t**2).sum()), mean_var(len(y_c), y_c.sum(), (y_c**2).sum())
    )
    assert r["abs_effect"] == pytest.approx(ref.diff, rel=1e-12)
    assert r["p_value"] == pytest.approx(ref.p_value, rel=1e-9)
    assert r["metric_role"] == "primary" and r["p_value_bh"] is None
    assert pick(res, 5, "t", "latency_per_session")["metric_role"] == "guardrail"
    assert pick(res, 5, "t", "clicks")["metric_role"] == "secondary"
    c = pick(res, 5, "c", "sessions")
    assert c["is_control"] and c["abs_effect"] is None and c["mean"] == pytest.approx(y_c.mean())


def test_bh_only_over_secondary_metrics(synthetic):
    _, _, res = synthetic
    day = [r for r in res if r["as_of_date"].day == 5 and r["variant"] == "t"]
    sec = [r for r in day if r["metric_role"] == "secondary"]
    basis = [r["cuped_p_value"] if r["decision_basis"] == "cuped" else r["p_value"] for r in sec]
    want = benjamini_hochberg([math.nan if p is None else p for p in basis])
    for r, q in zip(sec, want, strict=True):
        assert (r["p_value_bh"] is None and math.isnan(q)) or r["p_value_bh"] == pytest.approx(q)
    assert all(r["p_value_bh"] is None for r in day if r["metric_role"] != "secondary")


def test_guardrail_and_decision_basis(synthetic):
    _, _, res = synthetic
    g = pick(res, 5, "t", "latency_per_session")
    # latency per session is exactly 250 in both arms: CI is a point at 0 -> PASS
    assert g["decision_basis"] == "raw" and g["guardrail_status"] == "PASS"
    assert pick(res, 5, "t", "sessions")["decision_basis"] == "cuped"
    assert pick(res, 5, "t", "sessions")["guardrail_status"] is None


def test_always_valid_p_uses_all_looks(synthetic):
    rows, _, res = synthetic
    # τ² is fixed at the first look from the pooled pre-period mean.
    first = [r for r in rows if r["as_of_date"].day == 1 and r["metric"] == "sessions"]
    tau2 = tau2_from_pre_mean(sum(r["sum_x"] for r in first) / sum(r["n"] for r in first))
    assert pick(res, 3, "t", "sessions")["msprt_tau2"] == pytest.approx(tau2)
    avp = [pick(res, d, "t", "sessions")["always_valid_p"] for d in range(1, 6)]
    assert all(avp[i + 1] <= avp[i] for i in range(4))
    # Recompute the last value from the raw Welch estimate of every look.
    deltas, variances = [], []
    for d in range(1, 6):
        g = {
            r["variant"]: r for r in rows if r["as_of_date"].day == d and r["metric"] == "sessions"
        }
        m = {k: mean_var(r["n"], r["sum_y"], r["sum_y2"]) for k, r in g.items()}
        w = welch(m["t"], m["c"])
        deltas.append(w.diff)
        variances.append(w.se**2)
    assert avp[-1] == pytest.approx(always_valid_p(deltas, variances, tau2)[-1], rel=1e-12)


def test_srm_uses_analyzed_counts(synthetic):
    rows, _, res = synthetic
    r = pick(res, 5, "t", "ctr")
    want = srm_test([r["control_n"], r["n"]], [0.5, 0.5])
    assert r["srm_p_value"] == pytest.approx(want.p_value)
    assert r["srm_flag"] == want.flagged


def test_missing_variant_day_is_handled():
    rows, _ = synth(np.random.default_rng(4), days=2)
    rows = [r for r in rows if not (r["variant"] == "t" and r["as_of_date"].day == 1)]
    res = analyze(SPEC, rows)
    r = pick(res, 1, "t", "sessions")
    assert r["n"] == 0 and r["abs_effect"] is None
    assert pick(res, 1, "c", "sessions")["srm_flag"]  # all units in one arm
