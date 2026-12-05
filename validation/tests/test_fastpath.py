"""The numpy fast path computes the same sufficient statistics as the Spark job.

The simulator writes Parquet with the sink's own writer (duplicates, late
events beyond the 48h window and cross-variant units all injected); Spark
reads that tree. The fast path gets the same simulator run in memory and
applies the sink's late rule and the dedupe itself. Every row must match:
counts exactly, sums to float rounding.
"""

import datetime as dt
import math

import pytest

from analysis import spec as spec_mod
from analysis.jobs import suffstats as spark_ss
from analysis.results import analyze_all
from simulator import __main__ as sim_cli
from simulator import config as config_mod
from simulator.simulate import simulate
from validation import fastpath
from validation.compare import compare_rows

CONFIG = """
seed = 5
users = 3000
start = "2026-03-02T06:00:00Z"
days = 5
pre_days = 3
[faults]
duplicate_rate = 0.03
late_rate = 0.02
cross_variant_units = 0.02
[[experiments]]
key = "two"
layer = "l1"
variants = [{key = "control", weight = 0.5, control = true}, {key = "t", weight = 0.5}]
[experiments.effects.t]
sessions = 0.2
[[experiments]]
key = "three"
layer = "l2"
allocation = [[0, 6000]]
variants = [{key = "b", weight = 0.3}, {key = "a", weight = 0.3},
            {key = "ctl", weight = 0.4, control = true}]
"""
RUN_DATE = dt.date(2026, 3, 7)  # start is 06:00, so the last day is partial


@pytest.fixture(scope="module")
def both(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("fast")
    (tmp / "c.toml").write_text(CONFIG)
    out = tmp / "run"
    assert (
        sim_cli.main(["--config", str(tmp / "c.toml"), "--mode", "parquet", "--out", str(out)]) == 0
    )
    specs = spec_mod.load(out / "experiments.json")
    spark_rows = spark_ss.compute(spark, out / "data", specs, RUN_DATE).rows
    res = simulate(config_mod.load(tmp / "c.toml"), tmp / "work")
    ex, met = fastpath.events_from_sim(res)
    fast_rows = fastpath.suffstats(specs, ex, met, RUN_DATE)
    return specs, spark_rows, fast_rows, res.ground_truth, (ex, met)


def test_same_rows(both):
    _, spark_rows, fast_rows, gt, _ = both
    # The faults the test relies on did happen.
    d = gt["delivery"]
    assert d["metrics.v1"]["duplicates"] > 0 and d["metrics.v1"]["late_beyond_window"] > 0
    assert sum(e["cross_variant_units"] for e in gt["experiments"]) > 0
    assert len(spark_rows) == len(fast_rows) > 0
    diff = compare_rows(spark_rows, fast_rows)
    assert diff.missing == [] and diff.count_mismatches == []
    assert diff.max_rel_diff < 1e-12, diff.worst
    assert any(r["n_multi_variant"] > 0 for r in fast_rows)
    assert any(0 < r["n_no_pre"] < r["n"] for r in fast_rows)


def test_same_results(both):
    specs, spark_rows, fast_rows, _, _ = both
    a, b = analyze_all(specs, spark_rows), analyze_all(specs, fast_rows)
    assert len(a) == len(b)
    for x, y in zip(a, b, strict=True):
        for k, v in x.items():
            w = y[k]
            if isinstance(v, float) and isinstance(w, float):
                assert math.isclose(v, w, rel_tol=1e-9, abs_tol=1e-12), (k, x, y)
            else:
                assert v == w, (k, v, w)


def test_last_only_matches_full(both):
    specs, _, fast_rows, _, (ex, met) = both
    last = fastpath.suffstats(specs, ex, met, RUN_DATE, last_only=True)
    full = [r for r in fast_rows if r["as_of_date"] == RUN_DATE]
    assert len(last) == len(full) > 0
    diff = compare_rows(full, last)
    assert diff.missing == [] and diff.count_mismatches == [] and diff.max_rel_diff < 1e-12
