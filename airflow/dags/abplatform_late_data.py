"""abplatform_late_data: every 30 minutes, re-run the analysed dates whose inputs changed.

    find_stale ─► rerun (TriggerDagRunOperator, one mapped task per stale date)

``find_stale`` compares, for every date in pipeline_runs, the fingerprint of
its latest finished run with the input files on disk now (pipeline/runs.py),
after the files have settled for ABP_SETTLE_SECONDS. A late file in partition
d changes the fingerprint of d and of every later analysed date, so all of
them are re-run, as the v1 late-data sensor did. Each re-run is an
abplatform_daily run with no logical date and conf {"run_date": D}; its run
id carries the new fingerprint, so a later tick that sees the same change
skips it (skip_when_already_exists, like a run key), and its
run_after is D's own fire time, so the scheduler starts them in date order.
"""

from __future__ import annotations

import datetime as dt

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, CronTriggerTimetable, task

from pipeline import dagrun
from pipeline.config import Config


def _on_failure(context) -> None:
    dagrun.failure_alert(
        Config.from_env(),
        context["dag"].dag_id,
        context["run_id"],
        context["ti"].task_id,
        None,
        context.get("exception"),
    )


with DAG(
    dag_id=dagrun.LATE_DAG,
    schedule=CronTriggerTimetable(dagrun.LATE_CRON, timezone="UTC"),
    start_date=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "on_failure_callback": _on_failure},
    tags=["abplatform"],
    doc_md=__doc__,
) as dag:

    @task
    def find_stale() -> list[dict]:
        return dagrun.rerun_requests(Config.from_env())

    TriggerDagRunOperator.partial(
        task_id="rerun",
        trigger_dag_id=dagrun.DAILY_DAG,
        logical_date=None,
        skip_when_already_exists=True,
        wait_for_completion=False,
    ).expand_kwargs(find_stale())
