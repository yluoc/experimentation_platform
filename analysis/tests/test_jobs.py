"""The SQL analysis engine on a tiny hand-written dataset with known answers.

Events go through ``bin/emit -mode parquet``, i.e. the sink's own writer and
layout, so the job reads exactly what production would give it.

Experiment 1 runs [2026-01-10, 2026-01-13) with a 2-day pre-period
[01-08, 01-10). Units:

- u1 (control, first exposure 01-10 12:00): pre-period sessions 2 (plus one
  event before the pre-period, ignored); a session at 08:00 on 01-10, before
  its exposure (not counted); sessions at 01-10 13:00 and 01-11 09:00;
  10 impressions and 2 clicks on 01-11; one session event delivered 3 days
  late (lands in late/, never read); a session exactly at the stop time
  (excluded, the window is half-open).
- u2 (treatment, exposed 01-11 06:00): a session on 01-10, *before* its
  exposure (not counted, and after the start so not pre-period either);
  revenue 7.5 on 01-12, delivered twice with the same event_id (counted once).
- u3 (treatment from 01-10 09:00, then a control exposure 01-11 15:00):
  included in the 01-10 snapshot, excluded from 01-11 on.
- u4 (control, exposed 01-12 01:00): no metric events at all -> counted as 0.
- u5: metric events only, never exposed -> not in the experiment.
- u6: exposed at the stop time -> not in the experiment.
- an exposure for experiment 2, which is not in the registry -> ignored.
"""

import datetime as dt
import subprocess
import uuid
from types import SimpleNamespace

import pytest

from analysis import spec as spec_mod
from analysis import sqlengine
from analysis.results import analyze
from simulator import gobin

UTC = dt.UTC


def us(s: str) -> int:
    return int(dt.datetime.fromisoformat(s).replace(tzinfo=UTC).timestamp() * 1_000_000)


def E(ts, unit, variant, exp=1, arrival=None, eid=None):
    eid = eid or str(uuid.uuid4())
    arr = us(arrival) if arrival else us(ts) + 1_000_000
    return f"E\t{eid}\t{us(ts)}\t{arr}\t{unit}\tuser_id\t{exp}\t1\t{variant}\t1"


def M(ts, unit, metric, value, arrival=None, eid=None):
    eid = eid or str(uuid.uuid4())
    arr = us(arrival) if arrival else us(ts) + 1_000_000
    return f"M\t{eid}\t{us(ts)}\t{arr}\t{unit}\tuser_id\t{metric}\t{value!r}"


DUP = str(uuid.uuid4())
EVENTS = [
    # u1
    M("2026-01-07T12:00:00", "u1", "sessions", 1.0),  # before the pre-period
    M("2026-01-09T10:00:00", "u1", "sessions", 1.0),
    M("2026-01-09T11:00:00", "u1", "sessions", 1.0),
    M("2026-01-10T08:00:00", "u1", "sessions", 1.0),  # before first exposure
    E("2026-01-10T12:00:00", "u1", "control"),
    E("2026-01-11T12:00:00", "u1", "control"),  # repeat exposure, same variant
    M("2026-01-10T13:00:00", "u1", "sessions", 1.0),
    M("2026-01-11T09:00:00", "u1", "sessions", 1.0),
    M("2026-01-11T09:00:00", "u1", "impressions", 10.0),
    M("2026-01-11T09:00:01", "u1", "clicks", 2.0),
    M("2026-01-11T10:00:00", "u1", "sessions", 1.0, arrival="2026-01-14T10:00:01"),  # late/
    M("2026-01-13T00:00:00", "u1", "sessions", 1.0),  # at the stop time
    # u2
    M("2026-01-10T10:00:00", "u2", "sessions", 3.0),
    E("2026-01-11T06:00:00", "u2", "treatment"),
    M("2026-01-12T10:00:00", "u2", "revenue", 7.5, eid=DUP),
    M("2026-01-12T10:00:00", "u2", "revenue", 7.5, eid=DUP, arrival="2026-01-12T10:00:30"),
    # u3
    E("2026-01-10T09:00:00", "u3", "treatment"),
    M("2026-01-10T10:00:00", "u3", "sessions", 4.0),
    E("2026-01-11T15:00:00", "u3", "control"),
    # u4
    E("2026-01-12T01:00:00", "u4", "control"),
    # u5
    M("2026-01-11T01:00:00", "u5", "sessions", 1.0),
    # u6
    E("2026-01-13T00:00:00", "u6", "treatment"),
    # another experiment
    E("2026-01-10T12:00:00", "u1", "treatment", exp=2),
]

SPEC = spec_mod.from_dict(
    {
        "experiment_id": 1,
        "key": "tiny",
        "started_at": "2026-01-10T00:00:00Z",
        "stopped_at": "2026-01-13T00:00:00Z",
        "pre_days": 2,
        "primary_metric": "sessions",
        "variants": [
            {"key": "control", "weight": 0.5, "is_control": True},
            {"key": "treatment", "weight": 0.5},
        ],
    }
)


def write_events(root, lines):
    order = sorted(lines, key=lambda line: int(line.split("\t")[3]))
    subprocess.run(
        [str(gobin.binary("emit")), "-mode", "parquet", "-out", str(root)],
        input="\n".join(order) + "\n",
        text=True,
        check=True,
        capture_output=True,
    )


@pytest.fixture(scope="module")
def tiny_root(tmp_path_factory):
    root = tmp_path_factory.mktemp("tiny")
    write_events(root, EVENTS)
    # A crashed writer's leftover (named like the sink's) must not be read.
    hour = root / "metrics" / "date=2026-01-11" / "hour=09"
    (hour / "metrics.v1-0-100-200.parquet.tmp").write_text("not parquet")
    return root


@pytest.fixture(scope="module")
def tiny(tiny_root):
    """Suffstats rows and summary of the SQL engine."""
    r = sqlengine.compute(tiny_root, [SPEC], dt.date(2026, 1, 20))
    return SimpleNamespace(rows=r.suffstats, summary=r.summary)


def row(ss, variant, day, metric):
    want = dt.date(2026, 1, day)
    (r,) = [
        r
        for r in ss.rows
        if r["variant"] == variant and r["as_of_date"] == want and r["metric"] == metric
    ]
    return r


def test_as_of_days_stop_at_experiment_end(tiny):
    assert sorted({r["as_of_date"].day for r in tiny.rows}) == [10, 11, 12]


def test_day_one(tiny):
    c = row(tiny, "control", 10, "sessions")
    assert (c["n"], c["sum_y"], c["sum_y2"], c["sum_x"], c["sum_x2"], c["sum_xy"]) == (
        1,
        1.0,
        1.0,
        2.0,
        4.0,
        2.0,
    )
    assert c["n_no_pre"] == 0 and c["n_multi_variant"] == 0
    t = row(tiny, "treatment", 10, "sessions")  # u3, not yet in two variants
    assert (t["n"], t["sum_y"], t["sum_x"], t["n_no_pre"]) == (1, 4.0, 0.0, 1)


def test_multi_variant_unit_excluded_from_conflict_day(tiny):
    t = row(tiny, "treatment", 11, "sessions")
    assert t["n"] == 1  # only u2
    assert t["n_multi_variant"] == 1  # u3, counted under its first variant
    assert t["sum_y"] == 0.0  # u2's pre-exposure session does not count
    assert row(tiny, "control", 11, "sessions")["n_multi_variant"] == 0


def test_cumulative_sums_and_zero_units(tiny):
    c = row(tiny, "control", 12, "sessions")
    # u1: 2 sessions after exposure (late and at-stop events excluded); u4: 0
    assert (c["n"], c["sum_y"], c["sum_y2"], c["n_no_pre"]) == (2, 2.0, 4.0, 1)
    assert (c["sum_x"], c["sum_xy"]) == (2.0, 4.0)
    imp = row(tiny, "control", 12, "impressions")
    assert (imp["sum_y"], imp["sum_y2"]) == (10.0, 100.0)


def test_ratio_metric_sums(tiny):
    ctr = row(tiny, "control", 12, "ctr")
    assert ctr["kind"] == "ratio"
    assert (ctr["sum_y"], ctr["sum_y2"], ctr["sum_d"], ctr["sum_d2"], ctr["sum_yd"]) == (
        2.0,
        4.0,
        10.0,
        100.0,
        20.0,
    )
    assert ctr["sum_x"] is None


def test_duplicates_counted_once(tiny):
    rev = row(tiny, "treatment", 12, "revenue")
    assert (rev["n"], rev["sum_y"], rev["sum_y2"]) == (1, 7.5, 56.25)
    assert tiny.summary["metrics"]["duplicates_removed"] == 1
    assert tiny.summary["exposures"]["duplicates_removed"] == 0


def test_results_from_tiny_suffstats(tiny):
    """The stats layer copes with tiny groups: no crash, NaN-free nulls, SRM computed."""
    res = analyze(SPEC, tiny.rows)
    assert {r["as_of_date"].day for r in res} == {10, 11, 12}
    day12 = [r for r in res if r["as_of_date"].day == 12 and r["metric"] == "sessions"]
    ctrl = next(r for r in day12 if r["is_control"])
    assert ctrl["n"] == 2 and ctrl["mean"] == 1.0
    treat = next(r for r in day12 if not r["is_control"])
    assert treat["n"] == 1 and treat["p_value"] is None  # n < 2: no test
    assert all(r["srm_p_value"] is not None for r in res)
