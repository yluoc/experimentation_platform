"""Helpers for the orchestration tests (orchestration/tests/): seeded simulated
runs with one fault each, and pipelines over them."""

from __future__ import annotations

import json
from pathlib import Path

import dagster as dg

from orchestration.assets import Pipeline
from orchestration.definitions import build_defs
from simulator import __main__ as sim_cli

REPO = Path(__file__).resolve().parents[1]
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


def pipeline(run: Path, results: Path, webhook: str = "", database_url: str = "") -> Pipeline:
    return Pipeline(
        data_root=str(run / "data"),
        results_root=str(results),
        registry=str(run / "experiments.json"),
        alert_webhook=webhook,
        database_url=database_url,
        settle_seconds=0,
        shuffle_partitions=2,
        driver_memory="2g",
    )


def defs_for(run: Path, results: Path, **kw) -> dg.Definitions:
    return build_defs(pipeline(run, results, **kw), START, END)


def read_alerts(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(x) for x in path.read_text().splitlines()]
