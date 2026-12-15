"""What the Airflow DAGs need beyond the steps, as plain functions (no Airflow
imports, so they are tested without Airflow).

**Which UTC day a run analyses.** The daily DAG fires at 02:00 UTC
(``CronTriggerTimetable("0 2 * * *", timezone="UTC")``, no data interval).
The run that fires at 02:00 on day D+1 has

    run_after = logical date = D+1 02:00 UTC

and analyses the closed UTC day D = logical date - 1 day. The two hours
after midnight are the sink's settle time (late flushes, D34). Scheduled
runs, ``airflow backfill create``, manual runs and
``dag.test(logical_date=fire_time(D))`` all work this way. A logical date not
at 02:00 UTC (e.g. a manual trigger at "now") is refused, not guessed.

Why no 26-hour data interval [D 00:00, D+1 02:00): Airflow would then make the
logical date the interval start, D 00:00, which is before the DAG's start date
for the first day, and Airflow creates no task instances for a logical date
before the start date, so the first day "succeeded" without running (found by
``make pipeline-demo``; D78).

A re-run started by the late-data DAG has no logical date (Airflow allows one
run per logical date, and the scheduled run already has it); it names its day
in ``conf["run_date"]``, which takes precedence.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping

from pipeline import runs, steps
from pipeline.config import Config

DAILY_DAG = "abplatform_daily"
LATE_DAG = "abplatform_late_data"
DAILY_CRON = "0 2 * * *"
FIRE = dt.time(2)  # UTC
LATE_CRON = "*/30 * * * *"


def fire_time(day: dt.date) -> dt.datetime:
    """When the scheduled run for ``day`` fires (its run_after), and the logical
    date a manual run or ``dag.test`` uses to analyse ``day``."""
    return dt.datetime.combine(day + dt.timedelta(days=1), FIRE, dt.UTC)


def bounds(start: str, end: str | None) -> tuple[dt.datetime, dt.datetime | None]:
    """DAG start_date / end_date from the first and last day to analyse:
    the first run fires at ``start``+1 02:00, the last at ``end``+1 02:00."""
    first = dt.date.fromisoformat(start)
    lo = dt.datetime.combine(first + dt.timedelta(days=1), dt.time(), dt.UTC)
    return lo, fire_time(dt.date.fromisoformat(end)) if end else None


def run_date(conf: Mapping | None, logical_date: dt.datetime | None) -> dt.date:
    """The UTC day a run analyses: ``conf["run_date"]`` if given, else the day
    before its logical date, which must be a 02:00 UTC fire time."""
    if conf and conf.get("run_date"):
        return dt.date.fromisoformat(conf["run_date"])
    if logical_date is None:
        raise ValueError(
            "the run has no logical date and no conf run_date: trigger it with "
            'logical date D+1 02:00 UTC to analyse day D, or conf {"run_date": "YYYY-MM-DD"}'
        )
    fire = logical_date.astimezone(dt.UTC)
    if fire.time() != FIRE:
        raise ValueError(
            f"logical date {fire.isoformat()} is not a 02:00 UTC fire time: trigger with "
            'logical date D+1 02:00 UTC to analyse day D, or pass conf {"run_date": ...}'
        )
    return fire.date() - dt.timedelta(days=1)


def trigger(conf: Mapping | None, run_type: str) -> str:
    """How the run was started, for pipeline_runs: scheduled, backfill, late_data, manual, ..."""
    return (conf or {}).get("trigger") or str(run_type).removeprefix("DagRunType.").lower()


def rerun_requests(cfg: Config, now: float | None = None) -> list[dict]:
    """The late-data DAG's TriggerDagRunOperator kwargs, one per stale date, oldest first.

    The run id contains the new fingerprint, so a tick that sees the same
    change again finds the run already exists and skips it (a run key).
    ``run_after`` is the date's own fire time: the scheduler starts queued
    runs in ``run_after`` order, so the re-runs go in date order.
    """
    stale = runs.stale(
        runs.latest(cfg.database_url), cfg.data_root, cfg.specs(), cfg.settle_seconds, now
    )
    return [
        {
            "trigger_run_id": f"late__{s.date}__{s.current[:12]}",
            "run_after": fire_time(s.date).isoformat(),
            "conf": {
                "run_date": s.date.isoformat(),
                "trigger": "late_data",
                "fingerprint": s.current,
                "recorded": s.recorded,
            },  # fmt: skip
        }
        for s in sorted(stale, key=lambda s: s.date)
    ]


QUIET = (steps.BlockingCheckFailed, steps.WarningCheckFailed, steps.RunFailed)


def failure_alert(
    cfg: Config,
    dag_id: str,
    run_id: str,
    task_id: str,
    day: dt.date | None,
    error: BaseException | None,
) -> bool:
    """The phase 5 run-failure alert, from a task failure callback. Checks
    alerted already with their details (and ``finish`` only reports what a
    task already alerted on), so those failures send nothing more."""
    if isinstance(error, QUIET):
        return False
    when = day.isoformat() if day else "?"
    return cfg.alert(
        "error",
        f"{dag_id} failed for {when}",
        {
            "run_id": run_id,
            "partition": day.isoformat() if day else None,
            "task": task_id,
            "error": f"{type(error).__name__}: {error}" if error else None,
        },  # fmt: skip
    )
