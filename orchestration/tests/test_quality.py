"""Each data-quality check fails on the simulator fault that targets it, and only there."""

import datetime as dt

import pytest

from orchestration import quality

D = dt.date.fromisoformat
LAST = D("2026-03-11")  # last day of the simulated window


def run_all(spark, run, day):
    root = run / "data"
    out = {}
    for topic in ("exposures", "metrics"):
        out[topic] = {
            "freshness": quality.freshness(root, topic, day, 3.0),
            "schema": quality.schema(spark, root, topic, day),
            "volume": quality.volume(spark, root, topic, day, 0.5),
            "duplicates": quality.duplicates(spark, root, topic, day, 0.02),
        }
    return out


def failed(res) -> set[tuple[str, str]]:
    return {(t, c) for t, checks in res.items() for c, o in checks.items() if not o.passed}


@pytest.mark.parametrize("day", ["2026-03-06", "2026-03-09", "2026-03-10", "2026-03-11"])
def test_clean_run_passes_every_check(spark, datasets, day):
    res = run_all(spark, datasets("clean"), D(day))
    assert failed(res) == set(), {k: v.description for t in res.values() for k, v in t.items()}
    # Exposures are first exposures only, so they have no full week of history before
    # day 8 of the experiment and the volume check says it skipped.
    assert bool(res["exposures"]["volume"].metadata.get("skipped")) is (D(day) < D("2026-03-09"))
    assert not res["metrics"]["volume"].metadata.get("skipped")  # pre-period gives history


def test_freshness_fails_when_the_sink_stopped(spark, datasets):
    res = run_all(spark, datasets("outage_tail"), LAST)
    assert failed(res) == {("exposures", "freshness"), ("metrics", "freshness")}
    o = res["metrics"]["freshness"]
    assert (
        o.metadata["data_through"].startswith("2026-03-11T19:00") and o.metadata["lag_hours"] == 5
    )
    # An earlier day is fresh: the sink had passed it before it stopped.
    assert quality.freshness(datasets("outage_tail") / "data", "metrics", D("2026-03-10"), 3).passed


def test_volume_fails_on_a_lost_day(spark, datasets):
    res = run_all(spark, datasets("outage_day"), D("2026-03-10"))
    # Fresh (later days exist), well-formed, no duplicate problem: only volume fails.
    assert failed(res) == {("exposures", "volume"), ("metrics", "volume")}
    assert res["metrics"]["volume"].metadata["change"] < -0.5


def test_schema_fails_on_a_legacy_file(spark, datasets):
    res = run_all(spark, datasets("drift"), D("2026-03-06"))
    assert failed(res) == {("exposures", "schema")}
    o = res["exposures"]["schema"]
    assert o.metadata["bad_key_rows"] == {"unit_id": 200}
    assert o.metadata["missing_columns"] == {"exposures.v1-legacy-0-0.parquet": ["unit_id"]}
    # The other days of the same run are fine.
    assert quality.schema(spark, datasets("drift") / "data", "exposures", D("2026-03-07")).passed


def test_duplicates_fail_above_threshold(spark, datasets):
    res = run_all(spark, datasets("duplicates"), D("2026-03-09"))
    assert failed(res) == {("exposures", "duplicates"), ("metrics", "duplicates")}
    rate = res["metrics"]["duplicates"].metadata["rate"]
    assert 0.04 < rate < 0.055  # 5% of events delivered twice -> 0.05/1.05 of rows
    clean = run_all(spark, datasets("clean"), D("2026-03-09"))["metrics"]["duplicates"]
    assert 0.005 < clean.metadata["rate"] < 0.015  # the base config's 1%


def test_schema_reports_unreadable_partition(spark, tmp_path):
    d = tmp_path / "data" / "metrics" / "date=2026-03-05" / "hour=00"
    d.mkdir(parents=True)
    (d / "metrics.v1-0-0-0.parquet").write_bytes(b"not parquet")
    o = quality.schema(spark, tmp_path / "data", "metrics", D("2026-03-05"))
    assert not o.passed and "unreadable" in o.description


def test_missing_topic():
    o = quality.freshness("/nonexistent", "exposures", LAST, 3)
    assert not o.passed and "no exposures data" in o.description
