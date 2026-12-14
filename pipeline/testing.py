"""Helpers for the pipeline tests: seeded simulated runs with one fault each
(one per data-quality check, DESIGN.md §13), and the webhook stub's output."""

from __future__ import annotations

import json
from pathlib import Path

from simulator import __main__ as sim_cli

START = "2026-03-02"
END = "2026-03-12"  # exclusive: partitions 2026-03-02 .. 2026-03-11

CONFIG = """
seed = 21
users = 4000
start = "2026-03-02T00:00:00Z"
days = 10
pre_days = 7
[faults]
duplicate_rate = 0.01
[[experiments]]
key = "exp_a"
layer = "l1"
primary_metric = "sessions"
guardrails = ["latency_per_session"]
variants = [{key = "control", weight = 0.5, control = true}, {key = "treatment", weight = 0.5}]
[experiments.effects.treatment]
sessions = 0.05
[[experiments]]
key = "exp_b"
layer = "l2"
primary_metric = "revenue"
variants = [{key = "control", weight = 0.5, control = true}, {key = "treatment", weight = 0.5}]
"""

# One fault flag per data-quality check (DESIGN.md §13).
FAULTS = {
    "clean": [],
    # the sink stopped at 19:00 on the last day (and stayed down)
    "outage_tail": ["--outage-start", "2026-03-11T19:00:00Z", "--outage-hours", "48"],
    # a whole day lost
    "outage_day": ["--outage-start", "2026-03-10T00:00:00Z", "--outage-hours", "24"],
    "drift": ["--schema-drift-date", "2026-03-06"],
    "duplicates": ["--duplicate-rate", "0.05"],
    "srm": ["--drop-treatment-exposures", "0.3"],
}


def simulate(dest: Path, extra: list[str], config: str = CONFIG) -> Path:
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "c.toml").write_text(config)
    args = ["--config", str(dest / "c.toml"), "--mode", "parquet", "--out", str(dest)]
    assert sim_cli.main(args + extra) == 0
    return dest


def read_alerts(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(x) for x in path.read_text().splitlines()]


# A one-experiment registry entry and an empty-file writer, for fingerprint tests.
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
