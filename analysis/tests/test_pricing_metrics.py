"""Pricing metrics (phase 17) through the SQL engine, against pandas/scipy.

A seeded hand-rolled rider dataset: quotes, bookings, cancellations, completed
trips and fares, written in the sink's Parquet layout. The engine's scorecard
for every pricing metric must equal an independent computation from per-rider
sums: Welch (scipy) for the mean metric, the delta method
(``analysis.stats.ratio``) for the ratios. Also checks the metric directions and
the guardrail.
"""

from __future__ import annotations

import datetime as dt
import math

import duckdb
import numpy as np
import pandas as pd
import pytest
from scipy import stats as sps

from analysis import spec as spec_mod
from analysis import sqlengine
from analysis.metrics import METRICS, PRICING_METRICS, harmful
from analysis.stats.ratio import ratio_estimate
from analysis.tests.test_sql_stages import M, X, write_topic

SPEC = spec_mod.from_dict(
    {
        "experiment_id": 17,
        "key": "surge_rule_v1",
        "unit_type": "rider_id",
        "started_at": "2026-03-02T00:00:00Z",
        "stopped_at": "2026-03-05T00:00:00Z",
        "pre_days": 1,
        "primary_metric": "revenue_per_rider",
        "guardrails": ["cancellation_rate"],
        "metrics": list(PRICING_METRICS),
        "variants": [
            {"key": "control", "weight": 0.5, "is_control": True},
            {"key": "treatment", "weight": 0.5},
        ],
    }
)
RUN_DATE = dt.date(2026, 3, 10)
LAST = dt.date(2026, 3, 4)


def _events(seed: int = 17, riders: int = 600):
    rng = np.random.default_rng(seed)
    exposures, metrics, units = [], [], []
    t0 = dt.datetime(2026, 3, 2, 8)
    for i in range(riders):
        unit = f"rider-{i}"
        variant = "treatment" if i % 2 else "control"
        start = t0 + dt.timedelta(minutes=int(rng.integers(0, 2 * 24 * 60)))  # by 03-04 08:00
        exposures.append(X(start.strftime("%Y-%m-%d %H:%M:%S"), unit, variant))
        p_book, p_cancel, mult = (0.30, 0.10, 1.0) if variant == "control" else (0.27, 0.12, 1.08)
        tot = dict.fromkeys(("fare_quote", "booking", "cancellation", "trip_completed"), 0.0)
        tot["fare_amount"] = 0.0
        for k in range(int(rng.poisson(2.0)) + 1):
            ts = (start + dt.timedelta(minutes=k + 1)).strftime("%Y-%m-%d %H:%M:%S")
            metrics.append(M(ts, unit, "fare_quote", 1.0))
            tot["fare_quote"] += 1
            if rng.random() < p_book:
                metrics.append(M(ts, unit, "booking", 1.0))
                tot["booking"] += 1
                if rng.random() < p_cancel:
                    metrics.append(M(ts, unit, "cancellation", 1.0))
                    tot["cancellation"] += 1
                else:
                    fare = round(float(rng.lognormal(math.log(18.0), 0.4)) * mult, 2)
                    metrics.append(M(ts, unit, "trip_completed", 1.0))
                    metrics.append(M(ts, unit, "fare_amount", fare))
                    tot["trip_completed"] += 1
                    tot["fare_amount"] += fare
        units.append({"unit": unit, "variant": variant, **tot})
    return exposures, metrics, pd.DataFrame(units)


@pytest.fixture(scope="module")
def scored(tmp_path_factory):
    root = tmp_path_factory.mktemp("pricing")
    exposures, metrics, units = _events()
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    write_topic(con, root, "exposures", exposures, unit_type="rider_id", experiment_id=17)
    write_topic(con, root, "metrics", metrics, unit_type="rider_id")
    run = sqlengine.compute(root, [SPEC], RUN_DATE)
    rows = {r["metric"]: r for r in run.results if not r["is_control"] and r["as_of_date"] == LAST}
    return rows, units


def test_directions_and_guardrail():
    assert METRICS["booking_conversion"].direction == "higher_is_better"
    assert METRICS["fare_per_trip"].direction == "neutral"
    assert METRICS["revenue_per_rider"].direction == "higher_is_better"
    assert METRICS["cancellation_rate"].direction == "lower_is_better"
    assert harmful(METRICS["cancellation_rate"]) == "increase"
    assert harmful(METRICS["fare_per_trip"]) is None  # neutral: never a guardrail
    with pytest.raises(spec_mod.SpecError, match="neutral"):
        spec_mod.from_dict({**_spec_dict(), "guardrails": ["fare_per_trip"]})


def _spec_dict() -> dict:
    return {
        "experiment_id": 1,
        "key": "x",
        "unit_type": "rider_id",
        "started_at": "2026-03-02T00:00:00Z",
        "metrics": list(PRICING_METRICS),
        "primary_metric": "revenue_per_rider",
        "variants": [
            {"key": "control", "weight": 0.5, "is_control": True},
            {"key": "treatment", "weight": 0.5},
        ],
    }


def test_every_pricing_metric_is_scored(scored):
    rows, units = scored
    assert set(rows) == set(PRICING_METRICS)
    n = units.groupby("variant").size()
    for r in rows.values():
        assert r["n"] == n["treatment"] and r["control_n"] == n["control"]
    assert rows["revenue_per_rider"]["metric_role"] == "primary"
    assert rows["cancellation_rate"]["metric_role"] == "guardrail"
    assert rows["fare_per_trip"]["metric_role"] == "secondary"


def test_revenue_per_rider_welch_against_scipy(scored):
    rows, units = scored
    r = rows["revenue_per_rider"]
    y_t = units.loc[units.variant == "treatment", "fare_amount"].to_numpy()
    y_c = units.loc[units.variant == "control", "fare_amount"].to_numpy()
    ref = sps.ttest_ind(y_t, y_c, equal_var=False)
    assert r["mean"] == pytest.approx(y_t.mean(), rel=1e-12)
    assert r["control_mean"] == pytest.approx(y_c.mean(), rel=1e-12)
    assert r["abs_effect"] == pytest.approx(y_t.mean() - y_c.mean(), rel=1e-10)
    assert r["p_value"] == pytest.approx(ref.pvalue, rel=1e-9)


@pytest.mark.parametrize(
    "metric, num, den",
    [
        ("booking_conversion", "booking", "fare_quote"),
        ("fare_per_trip", "fare_amount", "trip_completed"),
        ("cancellation_rate", "cancellation", "booking"),
    ],
)
def test_ratio_metrics_delta_method_against_reference(scored, metric, num, den):
    rows, units = scored
    r = rows[metric]

    def est(v):
        u = units[units.variant == v]
        y, d = u[num].to_numpy(), u[den].to_numpy()
        return ratio_estimate(len(u), y.sum(), (y * y).sum(), d.sum(), (d * d).sum(), (y * d).sum())

    t, c = est("treatment"), est("control")
    se = math.sqrt(t.var + c.var)
    assert r["mean"] == pytest.approx(t.ratio, rel=1e-12)
    assert r["control_mean"] == pytest.approx(c.ratio, rel=1e-12)
    assert r["abs_effect"] == pytest.approx(t.ratio - c.ratio, rel=1e-10)
    z = (t.ratio - c.ratio) / se
    assert r["p_value"] == pytest.approx(2 * sps.norm.sf(abs(z)), rel=1e-9)
    q = sps.norm.ppf(0.975)
    assert r["abs_ci_low"] == pytest.approx(t.ratio - c.ratio - q * se, rel=1e-9)
    assert r["abs_ci_high"] == pytest.approx(t.ratio - c.ratio + q * se, rel=1e-9)
