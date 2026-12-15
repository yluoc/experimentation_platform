"""Paths, thresholds and endpoints of the daily pipeline.

Read from the environment when a step runs (never when a DAG file is
parsed), with the same names since phase 5:

    ABP_DATA_ROOT          sink output (exposures/, metrics/)   data/runs/pipeline/data
    ABP_REGISTRY           experiments.json path or postgres    data/runs/pipeline/experiments.json
    ABP_RESULTS_ROOT       pipeline output (date=D/)            data/runs/pipeline/pipeline
    ABP_DATABASE_URL       results + pipeline_runs ('' = skip)  ''
    ABP_ALERT_WEBHOOK      alert endpoint ('' = none)           ''
    ABP_SETTLE_SECONDS     late data: wait until files settle   300
    ABP_FRESHNESS_MAX_LAG_HOURS  freshness check limit          3 (the dataset demo: 360, D67)
"""

from __future__ import annotations

import datetime as dt
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from analysis import store
from pipeline import alerts, registry

DEFAULT_RUN = "data/runs/pipeline"


@dataclass(frozen=True)
class Config:
    data_root: Path
    results_root: Path
    registry: str  # experiments.json path, or "postgres"
    database_url: str = ""  # "" = no Postgres: results are not loaded, runs not recorded
    alert_webhook: str = ""  # "" = no alerts
    freshness_max_lag_hours: float = 3.0
    volume_tolerance: float = 0.5
    volume_history_days: int = 7
    duplicate_rate_max: float = 0.02
    settle_seconds: int = 300
    alpha: float = 0.05
    mde: float = 0.02

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> Config:
        return cls(
            data_root=Path(env.get("ABP_DATA_ROOT", f"{DEFAULT_RUN}/data")),
            results_root=Path(env.get("ABP_RESULTS_ROOT", f"{DEFAULT_RUN}/pipeline")),
            registry=env.get("ABP_REGISTRY", f"{DEFAULT_RUN}/experiments.json"),
            database_url=env.get("ABP_DATABASE_URL", ""),
            alert_webhook=env.get("ABP_ALERT_WEBHOOK", ""),
            settle_seconds=int(env.get("ABP_SETTLE_SECONDS", "300")),
            freshness_max_lag_hours=float(env.get("ABP_FRESHNESS_MAX_LAG_HOURS", "3")),
        )

    def specs(self):
        return registry.load(self.registry, self.database_url)

    def run_dir(self, day: dt.date) -> Path:
        d = store.run_dir(Path(self.results_root), day)
        d.mkdir(parents=True, exist_ok=True)
        return d

    def alert(self, level: str, title: str, details: dict) -> bool:
        return alerts.send(self.alert_webhook, level, title, details)
