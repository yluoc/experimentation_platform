"""abplatform_daily: the daily analysis, one task per pipeline/ step.

    begin ─► freshness ─┐
          └► schema ────┴► exposure_table ► unit_metrics ► suffstats ► results ► load ─┐
                                                                                      │
     finish (all_done) ◄── volume, duplicates, srm_checks, guardrail_checks ◄─────────┘

The run that fires at 02:00 UTC on day D+1 (run_after = logical date =
D+1 02:00) analyses the UTC day D (pipeline/dagrun.py). Backfills and manual
runs work the same way (a manual run analyses D when triggered with logical
date D+1 02:00); a late-data re-run names D in conf["run_date"].

- catchup on, one run at a time (results are cumulative per date: every run
  recomputes all snapshots from the experiment start), first and last day
  from ABP_PIPELINE_START / ABP_PIPELINE_END (analysed days, UTC);
- freshness and schema are blocking: they fail and nothing downstream runs;
- volume, duplicates, SRM and guardrails run after the load and only warn:
  they fail on a warning (red in the UI, alert sent) but ``finish`` runs on
  ``all_done`` and decides the run's state from the load, so a warning
  never marks the results bad. SRM sets results.trust_status either way;
- ``finish`` records the status in pipeline_runs; a failure callback sends
  the phase 5 run-failure alert for any unexpected task error.

All logic is in pipeline/; this file only wires it (DECISIONS.md D72, D78).
"""

from __future__ import annotations

import os

from airflow.sdk import DAG, CronTriggerTimetable, TriggerRule, get_current_context, task

from pipeline import dagrun, steps
from pipeline.config import Config

START, END = dagrun.bounds(
    os.environ.get("ABP_PIPELINE_START", "2026-11-16"), os.environ.get("ABP_PIPELINE_END") or None
)


def _run():
    """(config, analysed day, context) of the running task."""
    ctx = get_current_context()
    day = dagrun.run_date(ctx["dag_run"].conf, ctx.get("logical_date"))
    return Config.from_env(), day, ctx


def _on_failure(context) -> None:
    try:
        day = dagrun.run_date(context["dag_run"].conf, context.get("logical_date"))
    except ValueError:
        day = None
    dagrun.failure_alert(
        Config.from_env(),
        context["dag"].dag_id,
        context["run_id"],
        context["ti"].task_id,
        day,
        context.get("exception"),
    )


with DAG(
    dag_id=dagrun.DAILY_DAG,
    schedule=CronTriggerTimetable(dagrun.DAILY_CRON, timezone="UTC"),
    start_date=START,
    end_date=END,
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 0, "on_failure_callback": _on_failure},
    tags=["abplatform"],
    doc_md=__doc__,
) as dag:

    @task
    def begin() -> dict:
        cfg, day, ctx = _run()
        dr = ctx["dag_run"]
        return steps.begin(cfg, day, ctx["run_id"], dagrun.trigger(dr.conf, dr.run_type))

    @task
    def freshness() -> dict:
        cfg, day, _ = _run()
        return steps.raw_check(cfg, day, "freshness")  # raises BlockingCheckFailed

    @task
    def schema() -> dict:
        cfg, day, _ = _run()
        return steps.raw_check(cfg, day, "schema")

    @task
    def exposure_table() -> dict:
        cfg, day, _ = _run()
        return steps.exposure_table(cfg, day)

    @task
    def unit_metrics() -> dict:
        cfg, day, _ = _run()
        return steps.unit_metrics(cfg, day)

    @task
    def suffstats() -> dict:
        cfg, day, _ = _run()
        return steps.suffstats(cfg, day)

    @task
    def results() -> dict:
        cfg, day, _ = _run()
        return steps.results(cfg, day)

    @task
    def load() -> dict:
        cfg, day, _ = _run()
        return steps.load(cfg, day)

    def _warn(result: dict) -> dict:
        if not result["passed"]:
            raise steps.WarningCheckFailed(result.get("description") or result["check"])
        return result

    @task
    def volume() -> dict:
        cfg, day, _ = _run()
        return _warn(steps.raw_check(cfg, day, "volume"))

    @task
    def duplicates() -> dict:
        cfg, day, _ = _run()
        return _warn(steps.raw_check(cfg, day, "duplicates"))

    @task
    def srm_checks() -> dict:
        cfg, day, _ = _run()
        return _warn(steps.srm_checks(cfg, day))

    @task
    def guardrail_checks() -> dict:
        cfg, day, _ = _run()
        return _warn(steps.guardrail_checks(cfg, day))

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def finish() -> dict:
        cfg, day, ctx = _run()
        b = ctx["ti"].xcom_pull(task_ids="begin")
        r = steps.finish(cfg, day, b["row_id"] if b else None)
        if r["status"] != "success":
            raise steps.RunFailed(r["error"])
        return r

    b = begin()
    blocking = [freshness(), schema()]
    analysis = [exposure_table(), unit_metrics(), suffstats(), results(), load()]
    warnings = [volume(), duplicates(), srm_checks(), guardrail_checks()]
    b >> blocking
    blocking >> analysis[0]
    for up, down in zip(analysis, analysis[1:], strict=False):
        up >> down
    analysis[-1] >> warnings
    warnings >> finish()
