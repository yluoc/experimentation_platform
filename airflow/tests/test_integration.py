"""The two DAGs end to end with dag.test(), on simulated data and the compose Postgres.

1. The daily DAG runs two dates (03-03, 03-04) on what had arrived by the end
   of 03-04. Each run is recorded in pipeline_runs and loads its results.
2. A late file lands in the first date's partition (late events of 03-03 that
   arrived after the cut, taken from the simulator's second delivery).
3. The late-data DAG asks abplatform_daily for exactly two runs, 03-03 then
   03-04 (the second read the first date's partition too), each with
   conf run_date, a run id carrying the new fingerprint, and run_after = the
   date's fire time.
4. Those runs, executed with dag.test() and their own conf and run_after
   (dag.test() makes a new run, it cannot start a queued one; the scheduler
   does that in `make pipeline-demo`), make every date current again: the
   late-data DAG then asks for nothing.
5. Results changed only where expected: as-of days before 03-03 are
   identical in both runs, as-of 03-03 and 03-04 changed, and every output
   equals a from-scratch run on the data now on disk.

Needs Postgres (ABP_TEST_DATABASE_URL; make test-airflow passes it).
"""

from __future__ import annotations

import datetime as dt
import shutil
import subprocess
import threading

import pytest

from pipeline import dagrun, steps
from pipeline.config import Config
from pipeline.testing import read_alerts, simulate

D = dt.date.fromisoformat
CUT = "2026-03-05T00:00:00Z"
LATE_CONFIG = """
seed = 33
users = 3000
start = "2026-03-02T00:00:00Z"
days = 5
pre_days = 4
lateness_hours = 48
[faults]
duplicate_rate = 0.01
late_rate = 0.05
[[experiments]]
key = "exp_a"
layer = "l1"
primary_metric = "sessions"
guardrails = ["latency_per_session"]
variants = [{key = "control", weight = 0.5, control = true}, {key = "treatment", weight = 0.5}]
[experiments.effects.treatment]
sessions = 0.05
"""
FIRST, SECOND = D("2026-03-03"), D("2026-03-04")


@pytest.fixture
def webhook(tmp_path):
    from pipeline.webhook import make_server

    out = tmp_path / "alerts.jsonl"
    srv = make_server(out, port=0)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}/", out
    srv.shutdown()


def rows_by_day(cfg: Config, day: dt.date) -> dict[dt.date, list[dict]]:
    out: dict = {}
    for r in steps.read_rows(cfg.run_dir(day) / "results.parquet"):
        out.setdefault(r["as_of_date"], []).append(r)
    return out


def test_daily_then_late_data(tmp_path, pg_url, airflow_db, webhook, monkeypatch):
    from airflow.dag_processing.dagbag import DagBag
    from airflow.utils.state import DagRunState

    from conftest import DAGS

    run = simulate(tmp_path / "run", ["--arrived-before", CUT], LATE_CONFIG)
    url, alerts = webhook
    env = {
        "ABP_DATA_ROOT": str(run / "data"),
        "ABP_REGISTRY": str(run / "experiments.json"),
        "ABP_RESULTS_ROOT": str(tmp_path / "pipeline"),
        "ABP_DATABASE_URL": pg_url,
        "ABP_ALERT_WEBHOOK": url,
        "ABP_SETTLE_SECONDS": "0",
        # Read when the DAG file is parsed. FIRST is the DAG's first day, the case where
        # a logical date before start_date would leave the run without task instances.
        "ABP_PIPELINE_START": FIRST.isoformat(),
        "ABP_PIPELINE_END": "2026-03-06",
    }
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    cfg = Config.from_env()
    bag = DagBag(dag_folder=str(DAGS))
    daily, late = bag.dags[dagrun.DAILY_DAG], bag.dags[dagrun.LATE_DAG]

    # 1. Two scheduled-style runs (logical date = the fire time, D+1 02:00 UTC, as the
    #    scheduler and backfill give it).
    for day in (FIRST, SECOND):
        dr = daily.test(logical_date=dagrun.fire_time(day))
        assert dr.state == DagRunState.SUCCESS, day
        assert task_states(dr) == EXPECTED, day
    before = {d: rows_by_day(cfg, d) for d in (FIRST, SECOND)}
    assert sorted(before[SECOND]) == [D("2026-03-02"), FIRST, SECOND]
    recorded = psql(pg_url, "SELECT run_date, status, trigger FROM pipeline_runs ORDER BY id")
    assert recorded == "2026-03-03|success|manual\n2026-03-04|success|manual"
    assert int(psql(pg_url, "SELECT count(*) FROM results")) > 0

    # Nothing changed yet: the late-data DAG triggers nothing.
    dr = late.test()
    assert dr.state == DagRunState.SUCCESS
    assert triggered(daily.dag_id) == []

    # 2. Late events of the first date arrive: copy the second delivery's files of
    # partition date=03-03 (and only those) into the data tree.
    rest = simulate(
        tmp_path / "rest", ["--arrived-from", CUT, "--first-offset", "1000000000"], LATE_CONFIG
    )
    copied = 0
    for topic in ("exposures", "metrics"):
        src = rest / "data" / topic / f"date={FIRST}"
        for f in sorted(src.glob("hour=*/*.parquet")):
            dst = run / "data" / f.relative_to(rest / "data")
            assert not dst.exists()
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(f, dst)
            copied += 1
    assert copied > 0

    # 3. The late-data DAG asks for both dates, in date order.
    dr = late.test()
    assert dr.state == DagRunState.SUCCESS
    runs = triggered(daily.dag_id)
    assert [r.conf["run_date"] for r in runs] == [FIRST.isoformat(), SECOND.isoformat()]
    assert [r.run_after for r in runs] == [dagrun.fire_time(FIRST), dagrun.fire_time(SECOND)]
    for r in runs:
        assert r.run_id == f"late__{r.conf['run_date']}__{r.conf['fingerprint'][:12]}"
        assert r.logical_date is None and r.state == DagRunState.QUEUED
    # The same change seen again: the runs exist, nothing new is triggered.
    assert late.test().state == DagRunState.SUCCESS
    assert [r.run_id for r in triggered(daily.dag_id)] == [r.run_id for r in runs]

    # 4. Execute them (what the scheduler does with the queued runs).
    for r in runs:
        done = daily.test(logical_date=None, run_after=r.run_after, run_conf=dict(r.conf))
        assert done.state == DagRunState.SUCCESS, r.run_id
        assert task_states(done) == EXPECTED, r.run_id
    assert dagrun.rerun_requests(cfg) == []
    assert (
        psql(
            pg_url,
            "SELECT run_date, trigger FROM pipeline_runs WHERE trigger = 'late_data' ORDER BY id",
        )
        == "2026-03-03|late_data\n2026-03-04|late_data"
    )

    # 5. Only the snapshots from 03-03 on changed, and they equal a fresh run.
    after = {d: rows_by_day(cfg, d) for d in (FIRST, SECOND)}
    for d in (FIRST, SECOND):
        assert after[d][D("2026-03-02")] == before[d][D("2026-03-02")], d
        for as_of in (x for x in (FIRST, SECOND) if x <= d):
            assert after[d][as_of] != before[d][as_of], (d, as_of)
    fresh = Config(cfg.data_root, tmp_path / "fresh", cfg.registry)
    for d in (FIRST, SECOND):
        assert steps.run_date(fresh, d)["status"] == "success"
        assert rows_by_day(fresh, d) == after[d], d

    # Only guardrail and SRM warnings may have alerted; no run failed.
    assert all(a["level"] == "warn" for a in read_alerts(alerts)), read_alerts(alerts)


TASKS = (
    "begin", "freshness", "schema", "exposure_table", "unit_metrics", "suffstats", "results",
    "load", "volume", "duplicates", "srm_checks", "guardrail_checks", "finish",
)  # fmt: skip
EXPECTED = dict.fromkeys(TASKS, "success")  # every task ran and passed


def task_states(dr) -> dict[str, str]:
    from airflow.utils.session import create_session

    with create_session() as s:
        tis = dr.get_task_instances(session=s)
        return {ti.task_id: str(ti.state.value if hasattr(ti.state, "value") else ti.state)
                for ti in tis}  # fmt: skip


def triggered(dag_id: str):
    from airflow.models.dagrun import DagRun
    from airflow.utils.session import create_session
    from airflow.utils.types import DagRunType

    with create_session() as s:
        runs = [
            r
            for r in s.query(DagRun).filter(DagRun.dag_id == dag_id).all()
            if r.run_type == DagRunType.OPERATOR_TRIGGERED
        ]
        s.expunge_all()
    return sorted(runs, key=lambda r: r.run_after)


def psql(url: str, sql: str) -> str:
    return subprocess.run(
        ["psql", url, "-X", "-q", "-tA", "-c", sql], capture_output=True, text=True, check=True
    ).stdout.strip()


@pytest.mark.parametrize("fault", ["srm", "drift"])
def test_trigger_rules_and_alerts(fault, tmp_path, airflow_db, webhook, monkeypatch):
    """Under Airflow's own trigger rules and callbacks (no Postgres needed):
    a warning fails its task but not the run; a blocking check stops the
    analysis and fails the run; each failure alerts exactly once."""
    from airflow.dag_processing.dagbag import DagBag
    from airflow.utils.state import DagRunState

    from conftest import DAGS
    from pipeline.testing import CONFIG, FAULTS

    run = simulate(tmp_path / "run", FAULTS[fault], CONFIG)
    url, alerts = webhook
    for k, v in {
        "ABP_DATA_ROOT": str(run / "data"),
        "ABP_REGISTRY": str(run / "experiments.json"),
        "ABP_RESULTS_ROOT": str(tmp_path / "pipeline"),
        "ABP_DATABASE_URL": "",
        "ABP_ALERT_WEBHOOK": url,
        "ABP_PIPELINE_START": "2026-03-02",
    }.items():
        monkeypatch.setenv(k, v)
    daily = DagBag(dag_folder=str(DAGS)).dags[dagrun.DAILY_DAG]
    day = D("2026-03-11") if fault == "srm" else D("2026-03-06")
    dr = daily.test(logical_date=dagrun.fire_time(day))
    got = task_states(dr)
    a = read_alerts(alerts)
    if fault == "srm":
        assert dr.state == DagRunState.SUCCESS
        assert got == EXPECTED | {"srm_checks": "failed"}
        assert [(x["level"], x["title"]) for x in a] == [
            ("warn", "SRM for 2026-03-11: results untrusted")
        ]
    else:
        assert dr.state == DagRunState.FAILED
        downstream = TASKS[3:-1]
        assert got == {
            "begin": "success", "freshness": "success", "schema": "failed",
            **dict.fromkeys(downstream, "upstream_failed"), "finish": "failed",
        }  # fmt: skip
        assert [(x["level"], x["title"]) for x in a] == [
            ("error", "exposures schema check failed for 2026-03-06 "
                      "(blocking: downstream tasks skipped)")
        ]  # fmt: skip


def test_unexpected_error_alerts_from_the_failure_callback(tmp_path, airflow_db, webhook,
                                                           monkeypatch):  # fmt: skip
    """A task that crashes (here: the registry file is missing) fails the run, and its
    failure callback sends the phase 5 run-failure alert; finish adds no second one."""
    from airflow.dag_processing.dagbag import DagBag
    from airflow.utils.state import DagRunState

    from conftest import DAGS

    url, alerts = webhook
    for k, v in {
        "ABP_DATA_ROOT": str(tmp_path / "data"),
        "ABP_REGISTRY": str(tmp_path / "missing.json"),
        "ABP_RESULTS_ROOT": str(tmp_path / "pipeline"),
        "ABP_DATABASE_URL": "",
        "ABP_ALERT_WEBHOOK": url,
        "ABP_PIPELINE_START": "2026-03-02",
    }.items():
        monkeypatch.setenv(k, v)
    daily = DagBag(dag_folder=str(DAGS)).dags[dagrun.DAILY_DAG]
    dr = daily.test(logical_date=dagrun.fire_time(D("2026-03-05")))
    assert dr.state == DagRunState.FAILED
    got = task_states(dr)
    assert got["begin"] == "failed" and got["finish"] == "failed"
    (a,) = read_alerts(alerts)
    assert a["level"] == "error" and a["title"] == "abplatform_daily failed for 2026-03-05"
    assert a["details"]["task"] == "begin" and "FileNotFoundError" in a["details"]["error"]
    assert a["details"]["partition"] == "2026-03-05" and a["details"]["run_id"] == dr.run_id
