"""Dagster definitions: assets, the daily job, schedule, sensors, resources.

    make dagster            # UI on http://localhost:3000 (dagster dev -m orchestration.definitions)

Configuration comes from the environment (defaults: a simulator run in data/runs/fast):

    ABP_DATA_ROOT          sink output                    data/runs/fast/data
    ABP_REGISTRY           experiments.json or postgres   data/runs/fast/experiments.json
    ABP_RESULTS_ROOT       pipeline output                data/runs/fast/pipeline
    ABP_DATABASE_URL       results table ('' = skip)      ''
    ABP_ALERT_WEBHOOK      alert endpoint ('' = none)     http://127.0.0.1:8765/
    ABP_PARTITIONS_START   first partition                earliest experiment start
    ABP_PARTITIONS_END     exclusive end ('' = today)     ''
    ABP_SETTLE_SECONDS     late-data sensor settle time   300
    ABP_FRESHNESS_MAX_LAG_HOURS  freshness check limit    3 (the dataset demo: 360, D67)
"""

from __future__ import annotations

import datetime as dt
import os

import dagster as dg

from orchestration import alerts, sensors
from orchestration.assets import ANALYSIS_ASSETS, Pipeline, build_assets, partitions

JOB = "daily_analysis"
DEFAULT_RUN = "data/runs/fast"


def pipeline_from_env() -> Pipeline:
    return Pipeline(
        data_root=os.environ.get("ABP_DATA_ROOT", f"{DEFAULT_RUN}/data"),
        results_root=os.environ.get("ABP_RESULTS_ROOT", f"{DEFAULT_RUN}/pipeline"),
        registry=os.environ.get("ABP_REGISTRY", f"{DEFAULT_RUN}/experiments.json"),
        database_url=os.environ.get("ABP_DATABASE_URL", ""),
        alert_webhook=os.environ.get("ABP_ALERT_WEBHOOK", "http://127.0.0.1:8765/"),
        settle_seconds=int(os.environ.get("ABP_SETTLE_SECONDS", "300")),
        freshness_max_lag_hours=float(os.environ.get("ABP_FRESHNESS_MAX_LAG_HOURS", "3")),
    )


def default_start(pl: Pipeline) -> str:
    """The first day any experiment ran, if the registry can be read."""
    try:
        specs = pl.specs()
    except Exception:  # registry missing or Postgres down: the UI should still load
        specs = []
    if not specs:
        return "2026-11-16"
    return min(s.started_at for s in specs).date().isoformat()


def build_defs(pl: Pipeline, start: str, end: str | None = None) -> dg.Definitions:
    parts = partitions(start, end or None)
    assets = build_assets(parts)
    job = dg.define_asset_job(
        JOB,
        selection=dg.AssetSelection.assets(*ANALYSIS_ASSETS),
        executor_def=dg.in_process_executor,  # one Spark session per run, reused by every step
        description="Raw events -> results for one day, with data-quality, SRM and guardrail "
        "checks.",
    )
    schedule = dg.build_schedule_from_partitioned_job(
        job,
        hour_of_day=2,  # the day closed at 00:00 UTC; the sink has had two hours to flush
        minute_of_hour=0,
        name="daily_analysis_schedule",
        default_status=dg.DefaultScheduleStatus.RUNNING,
    )

    @dg.sensor(
        job=job,
        minimum_interval_seconds=60,
        default_status=dg.DefaultSensorStatus.RUNNING,
        required_resource_keys={"pipeline"},
        description="Re-runs every materialized partition whose input files changed (late events "
        "land in old date partitions; results are cumulative, so all later dates re-run too).",
    )
    def late_data_sensor(context):
        p: Pipeline = context.resources.pipeline
        stale = sensors.stale_partitions(
            p.results_root, p.data_root, p.specs(), settle_seconds=p.settle_seconds
        )
        if not stale:
            return dg.SkipReason("no materialized partition has new input files")
        keys = set(parts.get_partition_keys())
        return [
            dg.RunRequest(
                partition_key=s.date.isoformat(),
                run_key=f"late:{s.date}:{s.current[:16]}",
                tags={"abp/trigger": "late_data"},
            )
            for s in stale
            if s.date.isoformat() in keys
        ]

    @dg.run_failure_sensor(
        monitored_jobs=[job],
        default_status=dg.DefaultSensorStatus.RUNNING,
        name="alert_on_run_failure",
    )
    def alert_on_run_failure(context: dg.RunFailureSensorContext):
        r = context.dagster_run
        alerts.send(
            pl.alert_webhook,
            "error",
            f"{r.job_name} failed for {r.tags.get('dagster/partition', '?')}",
            {
                "run_id": r.run_id,
                "partition": r.tags.get("dagster/partition"),
                "error": context.failure_event.message,
            },
        )

    return dg.Definitions(
        assets=assets,
        jobs=[job],
        schedules=[schedule],
        sensors=[late_data_sensor, alert_on_run_failure],
        resources={"pipeline": pl},
    )


def _defs() -> dg.Definitions:
    pl = pipeline_from_env()
    start = os.environ.get("ABP_PARTITIONS_START") or default_start(pl)
    end = os.environ.get("ABP_PARTITIONS_END") or None
    dt.date.fromisoformat(start)
    return build_defs(pl, start, end)


defs = _defs()
