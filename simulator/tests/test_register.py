"""simulator.register writes a simulated run's experiments into Postgres
(needs Postgres: ABP_TEST_DATABASE_URL)."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from simulator.register import build_sql, register

REPO = Path(__file__).resolve().parents[2]

SNAPSHOT = {
    "layers": [
        {
            "id": "1",
            "key": "checkout",
            "salt": "sim-1-layer-checkout",
            "experiments": [
                {
                    "id": "100",
                    "key": "old_exp",
                    "salt": "sim-1-exp-old_exp",
                    "unitType": "user_id",
                    "allocation": [{"start": 0, "end": 5000}],
                    "variants": [
                        {"key": "control", "isControl": True, "split": {"start": 0, "end": 5000}},
                        {"key": "treatment", "split": {"start": 5000, "end": 10000}},
                    ],
                },
                {
                    "id": "101",
                    "key": "live_exp",
                    "salt": "sim-1-exp-live_exp",
                    "unitType": "user_id",
                    "allocation": [{"start": 5000, "end": 10000}],
                    "variants": [
                        {"key": "control", "isControl": True, "split": {"start": 0, "end": 3400}},
                        {"key": "a", "split": {"start": 3400, "end": 10000}},
                    ],
                },
            ],
        }
    ]
}
REGISTRY = {
    "experiments": [
        {"experiment_id": 100, "key": "old_exp", "started_at": "2026-01-01T00:00:00Z",
         "stopped_at": "2026-01-15T00:00:00Z", "primary_metric": "revenue",
         "guardrails": ["latency_per_session", "revenue"]},
        {"experiment_id": 101, "key": "live_exp", "started_at": "2026-01-01T00:00:00Z",
         "stopped_at": "2999-01-01T00:00:00Z", "primary_metric": "sessions"},
    ]
}  # fmt: skip
CONFIG = {"experiments": [{"key": "old_exp", "owner": "team-o'neil", "hypothesis": "h"}]}


def psql(url: str, sql: str) -> str:
    return subprocess.run(
        ["psql", url, "-X", "-q", "-tA", "-F", "|", "-v", "ON_ERROR_STOP=1", "-c", sql],
        capture_output=True, text=True, check=True,
    ).stdout.strip()  # fmt: skip


def write_run(tmp_path: Path) -> tuple[Path, Path]:
    run = tmp_path / "run"
    run.mkdir()
    (run / "snapshot.json").write_text(json.dumps(SNAPSHOT))
    (run / "experiments.json").write_text(json.dumps(REGISTRY))
    cfg = tmp_path / "c.toml"
    cfg.write_text('[[experiments]]\nkey = "old_exp"\nowner = "team-o\'neil"\nhypothesis = "h"\n')
    return run, cfg


def test_sql_quotes_strings():
    sql = build_sql(SNAPSHOT, REGISTRY, CONFIG)
    assert "'team-o''neil'" in sql


def test_register(pg_url, tmp_path):
    run, cfg = write_run(tmp_path)
    for _ in range(2):  # idempotent
        assert register(run, cfg, pg_url) == ["old_exp", "live_exp"]
    rows = psql(pg_url, "SELECT id, key, status, owner, primary_metric, guardrails::text, "
                "stopped_at IS NULL FROM experiments ORDER BY id")  # fmt: skip
    assert rows.splitlines() == [
        "100|old_exp|stopped|team-o'neil|revenue|{latency_per_session,revenue}|f",
        "101|live_exp|running|simulator|sessions|{latency_per_session}|t",
    ]
    splits = psql(pg_url, "SELECT experiment_id, key, is_control, split::text FROM variants "
                  "ORDER BY experiment_id, lower(split)")  # fmt: skip
    assert splits.splitlines()[2:] == ["101|control|t|[0,3400)", "101|a|f|[3400,10000)"]
    alloc = psql(pg_url, "SELECT experiment_id, buckets::text, released_at IS NOT NULL "
                 "FROM allocations ORDER BY experiment_id")  # fmt: skip
    assert alloc.splitlines() == ["100|[0,5000)|t", "101|[5000,10000)|f"]
    assert psql(pg_url, "SELECT count(*) FROM audit_log") == "4"
    # The admin API's next experiment does not get a simulated id.
    nxt = psql(pg_url, "SELECT nextval(pg_get_serial_sequence('experiments', 'id'))")
    assert int(nxt) == 102


def test_register_refuses_to_overwrite_real_experiments(pg_url, tmp_path):
    run, cfg = write_run(tmp_path)
    psql(pg_url, "INSERT INTO layers (key, salt) VALUES ('other', 'real-salt-l');"
         "INSERT INTO experiments (key, layer_id, salt, owner) "
         "VALUES ('live_exp', currval(pg_get_serial_sequence('layers', 'id')), "
         "'real-salt', 'x')")  # fmt: skip
    with pytest.raises(RuntimeError, match="created through the admin API"):
        register(run, cfg, pg_url)
    assert psql(pg_url, "SELECT count(*) FROM experiments") == "1"
