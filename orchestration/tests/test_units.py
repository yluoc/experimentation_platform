"""Pieces of the pipeline that need no Spark: fingerprints, swaps, alerts, registry."""

import datetime as dt
import json
import os
import subprocess

import pytest

from analysis import spec as spec_mod
from analysis.store import swap_into_place, temp_path, write_json
from orchestration import alerts, fingerprint, registry, sensors
from orchestration.testing import read_alerts

D = dt.date.fromisoformat

SPEC = {
    "experiment_id": 1,
    "key": "e",
    "unit_type": "user_id",
    "started_at": "2026-03-05T00:00:00Z",
    "stopped_at": "2026-03-10T00:00:00Z",
    "pre_days": 2,
    "variants": [
        {"key": "control", "weight": 0.5, "is_control": True},
        {"key": "t", "weight": 0.5, "is_control": False},
    ],
}


def touch(root, topic, day, hour, name, data=b"x"):
    d = root / topic / f"date={day}" / f"hour={hour:02d}"
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_bytes(data)


def test_fingerprint_changes_only_for_run_dates_that_read_the_new_file(tmp_path):
    specs = [spec_mod.from_dict(SPEC)]
    # Run dates 03-05..03-09 read [03-02, D] (pre-period 2 days + 1 day margin).
    days = [D("2026-03-05") + dt.timedelta(days=i) for i in range(5)]
    for i in range(-3, 5):
        touch(tmp_path, "metrics", D("2026-03-05") + dt.timedelta(days=i), 0, "m.parquet")
    before = {d: fingerprint.inputs(tmp_path, specs, d) for d in days}
    assert before[days[0]].read_dates == ("2026-03-02", "2026-03-05")
    touch(tmp_path, "exposures", "2026-03-07", 23, "late.parquet")  # a late file lands on 03-07
    touch(tmp_path, "metrics", "2026-03-07", 5, "ignored.tmp")  # not visible: not *.parquet
    touch(tmp_path, "late", "2026-03-06", 1, "x.parquet")  # late/ is never read
    after = {d: fingerprint.inputs(tmp_path, specs, d) for d in days}
    changed = [d.isoformat() for d in days if after[d].fingerprint != before[d].fingerprint]
    assert changed == ["2026-03-07", "2026-03-08", "2026-03-09"]
    # A registry change invalidates every run date.
    specs2 = [spec_mod.from_dict(SPEC | {"key": "renamed"})]
    assert all(
        fingerprint.inputs(tmp_path, specs2, d).fingerprint != after[d].fingerprint for d in days
    )


def test_stale_partitions_and_settle(tmp_path):
    specs = [spec_mod.from_dict(SPEC)]
    data, res = tmp_path / "data", tmp_path / "results"
    for day in ("2026-03-04", "2026-03-05", "2026-03-06"):
        touch(data, "exposures", day, 1, "a.parquet")
    for day in ("2026-03-05", "2026-03-06"):
        (res / f"date={day}").mkdir(parents=True)
        fingerprint.save(
            res / f"date={day}" / "inputs.json", fingerprint.inputs(data, specs, D(day))
        )
    assert sensors.materialized_dates(res) == [D("2026-03-05"), D("2026-03-06")]
    assert sensors.stale_partitions(res, data, specs) == []
    touch(data, "metrics", "2026-03-04", 7, "late.parquet")  # before both run dates
    stale = sensors.stale_partitions(res, data, specs)
    assert [s.date for s in stale] == [D("2026-03-05"), D("2026-03-06")]
    # Files younger than the settle time: wait for a later tick.
    assert sensors.stale_partitions(res, data, specs, settle_seconds=3600) == []


def test_cascade(tmp_path):
    for day in ("2026-03-05", "2026-03-06", "2026-03-09"):
        (tmp_path / f"date={day}").mkdir()
        (tmp_path / f"date={day}" / "inputs.json").write_text("{}")
    (tmp_path / "date=2026-03-10").mkdir()  # never ran: no inputs.json
    got = sensors.cascade(D("2026-03-04"), D("2026-03-05"), tmp_path)
    assert got == [D("2026-03-04"), D("2026-03-05"), D("2026-03-06"), D("2026-03-09")]


def test_swap_replaces_directories_and_files(tmp_path):
    final = tmp_path / "out.parquet"
    final.mkdir()
    (final / "old").write_text("1")
    crashed = tmp_path / ".out.parquet.tmp-deadbeef0000"  # left by a crashed run
    crashed.mkdir()
    tmp = temp_path(final)
    tmp.mkdir()
    (tmp / "new").write_text("2")
    swap_into_place(tmp, final)
    assert [p.name for p in final.iterdir()] == ["new"]
    assert sorted(p.name for p in tmp_path.iterdir()) == ["out.parquet"]
    write_json({"a": 1}, tmp_path / "x.json")
    write_json({"a": 2}, tmp_path / "x.json")
    assert json.loads((tmp_path / "x.json").read_text()) == {"a": 2}
    assert sorted(p.name for p in tmp_path.iterdir()) == ["out.parquet", "x.json"]


def test_webhook_stub_records_alerts(webhook):
    url, out = webhook
    assert alerts.send(url, "warn", "volume check failed", {"partition": "2026-03-05"})
    (a,) = read_alerts(out)
    assert a["level"] == "warn" and a["details"] == {"partition": "2026-03-05"}
    assert "received_at" in a and "sent_at" in a


def test_alert_failure_never_raises():
    assert not alerts.send("http://127.0.0.1:9/", "error", "nobody listens", timeout=0.5)
    assert not alerts.send("", "error", "no webhook configured")


def test_registry_from_postgres(pg_url):
    def sql(s):
        subprocess.run(
            ["psql", pg_url, "-X", "-q", "-v", "ON_ERROR_STOP=1", "-c", s],
            check=True,
            capture_output=True,
        )

    sql(
        """
        INSERT INTO layers (key, salt) VALUES ('l1', 'salt-l1');
        INSERT INTO experiments (key, layer_id, salt, owner, status, primary_metric, started_at,
                                 guardrails)
             SELECT 'checkout', id, 'salt-e1', 'me', 'running', 'revenue',
                    '2026-03-02 00:00:00.25+00', '{latency_per_session}' FROM layers;
        INSERT INTO experiments (key, layer_id, salt, owner) SELECT 'draft', id, 'salt-e2', 'me'
             FROM layers;
        INSERT INTO variants (experiment_id, key, is_control, split)
             SELECT id, 'control', true, '[0,3400)' FROM experiments WHERE key = 'checkout';
        INSERT INTO variants (experiment_id, key, is_control, split)
             SELECT id, 'treatment', false, '[3400,10000)' FROM experiments WHERE key = 'checkout';
        """
    )
    (s,) = registry.load(registry.POSTGRES, pg_url)  # the draft is not analysed
    assert (s.key, s.primary_metric, s.guardrails, s.stopped_at) == (
        "checkout",
        "revenue",
        ("latency_per_session",),
        None,
    )
    assert s.started_at == dt.datetime(2026, 3, 2, 0, 0, 0, 250000, tzinfo=dt.UTC)
    assert [(v.key, v.weight, v.is_control) for v in s.variants] == [
        ("control", 0.34, True),
        ("treatment", 0.66, False),
    ]
    with pytest.raises(ValueError, match="database URL"):
        registry.load(registry.POSTGRES, "")


@pytest.mark.skipif(not os.environ.get("ABP_TEST_DATABASE_URL"), reason="needs Postgres")
def test_registry_postgres_error_is_reported():
    url = os.environ["ABP_TEST_DATABASE_URL"].rsplit("/", 1)[0] + "/does_not_exist"
    with pytest.raises(RuntimeError, match="registry from Postgres"):
        registry.load(registry.POSTGRES, url)
