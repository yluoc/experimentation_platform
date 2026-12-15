"""DAG import test: the dags folder loads with no import errors, the two
DAGs have the expected tasks, dependencies, schedule and trigger rules, and
the image has the Postgres metadata drivers."""

from __future__ import annotations

import datetime as dt

import pytest

DAILY = {
    "begin": [],
    "freshness": ["begin"],
    "schema": ["begin"],
    "exposure_table": ["freshness", "schema"],
    "unit_metrics": ["exposure_table"],
    "suffstats": ["unit_metrics"],
    "results": ["suffstats"],
    "load": ["results"],
    "volume": ["load"],
    "duplicates": ["load"],
    "srm_checks": ["load"],
    "guardrail_checks": ["load"],
    "finish": ["duplicates", "guardrail_checks", "srm_checks", "volume"],
}


def core(timetable):
    """The scheduler's timetable for an SDK timetable definition."""
    from airflow.serialization.encoders import coerce_to_core_timetable

    return coerce_to_core_timetable(timetable)


@pytest.fixture(scope="module")
def dagbag():
    from airflow.dag_processing.dagbag import DagBag

    from conftest import DAGS

    return DagBag(dag_folder=str(DAGS))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}
    assert sorted(dagbag.dag_ids) == ["abplatform_daily", "abplatform_late_data"]


def test_daily_tasks_and_dependencies(dagbag):
    dag = dagbag.dags["abplatform_daily"]
    got = {t.task_id: sorted(t.upstream_task_ids) for t in dag.tasks}
    assert got == DAILY
    from airflow.sdk import TriggerRule

    rules = {t.task_id: t.trigger_rule for t in dag.tasks}
    assert rules.pop("finish") == TriggerRule.ALL_DONE
    assert set(rules.values()) == {TriggerRule.ALL_SUCCESS}, rules
    assert all(t.retries == 0 and t.on_failure_callback for t in dag.tasks)


def test_daily_schedule(dagbag):
    from pipeline import dagrun

    dag = dagbag.dags["abplatform_daily"]
    assert dag.catchup is True and dag.max_active_runs == 1
    tt = core(dag.timetable)
    assert tt.summary == "0 2 * * *" and not tt._interval
    # The default ABP_PIPELINE_START (2026-11-16): the first run fires 11-17 02:00, its
    # logical date, and analyses 11-16. The logical date is not before start_date:
    # Airflow creates no task instances for a run whose logical date is.
    assert dag.start_date == dt.datetime(2026, 11, 17, tzinfo=dt.UTC)
    from airflow.timetables.base import TimeRestriction

    info = tt.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=dag.start_date, latest=None, catchup=True),
    )
    assert info.run_after == info.logical_date == dt.datetime(2026, 11, 17, 2, tzinfo=dt.UTC)
    assert info.logical_date >= dag.start_date
    assert dagrun.run_date(None, info.logical_date) == dt.date(2026, 11, 16)


def test_late_data_dag(dagbag):
    dag = dagbag.dags["abplatform_late_data"]
    assert {t.task_id: sorted(t.upstream_task_ids) for t in dag.tasks} == {
        "find_stale": [],
        "rerun": ["find_stale"],
    }
    assert core(dag.timetable).summary == "*/30 * * * *" and dag.catchup is False
    rerun = dag.get_task("rerun")
    kw = rerun.partial_kwargs
    assert kw["trigger_dag_id"] == "abplatform_daily"
    assert kw["logical_date"] is None and kw["skip_when_already_exists"] is True


def test_postgres_metadata_drivers():
    """The image can open the Postgres metadata database: Airflow 3 creates a sync
    (psycopg2) and an async (asyncpg) engine on it. The slim base image has neither,
    and the other tests here run on SQLite, so without this a missing driver shows
    up only when a scheduler starts (it did, on k3d, in phase 14)."""
    from sqlalchemy import create_engine
    from sqlalchemy.ext.asyncio import create_async_engine

    url = "postgresql+psycopg2://u:p@localhost:5432/airflow"
    create_engine(url)
    create_async_engine(url.replace("+psycopg2", "+asyncpg"))
