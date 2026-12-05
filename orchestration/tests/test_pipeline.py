"""The Dagster pipeline end to end on simulated data (Spark, in process).

- one partition equals ``python -m analysis`` for that date, and re-running it
  gives row-identical outputs;
- a blocking check stops every downstream asset, a warning does not;
- an SRM fault marks the results untrusted (Parquet, and Postgres if running);
- late events: the stale partitions are exactly the materialized dates from
  the first changed date on, the sensor requests them, and after the backfill
  every output equals a from-scratch run on the complete data.
"""

import datetime as dt
import json
import subprocess

import dagster as dg
import pytest

from analysis import __main__ as analysis_cli
from orchestration import sensors
from orchestration.__main__ import run_partitions
from orchestration.definitions import JOB
from orchestration.testing import defs_for, pipeline, read_alerts, simulate
from validation.compare import compare_rows

D = dt.date.fromisoformat
ANALYSIS = [
    "exposure_table",
    "unit_metrics",
    "suffstats",
    "experiment_results",
    "srm_checks",
    "guardrail_checks",
]
PARQUET = ("exposure_table", "unit_metrics", "suffstats", "results")
JSON = ("inputs", "exposure_table", "unit_metrics", "summary", "srm_checks", "guardrail_checks")


def run(defs, *days):
    return run_partitions(
        defs, [D(x) for x in days], instance=dg.DagsterInstance.ephemeral(), log=lambda *_: None
    )


def table(spark, path):
    return sorted(repr(tuple(r)) for r in spark.read.parquet(str(path)).collect())


def outputs(spark, results_root, day) -> dict:
    d = results_root / f"date={day}"
    out = {f"{p}.parquet": table(spark, d / f"{p}.parquet") for p in PARQUET}
    out |= {f"{j}.json": json.loads((d / f"{j}.json").read_text()) for j in JSON}
    return out


def test_partition_equals_cli_and_rerun_is_identical(spark, datasets, tmp_path):
    run_dir = datasets("clean")
    res = tmp_path / "pipeline"
    defs = defs_for(run_dir, res)
    (s,) = run(defs, "2026-03-11")
    assert s["success"] and s["materialized"] == sorted(ANALYSIS), s
    assert s["check_names"] == sorted(
        [f"{a}.{c}" for a in ("exposure_table", "unit_metrics")
         for c in ("freshness", "schema", "volume", "duplicates")]
        + ["srm_checks.srm", "guardrail_checks.guardrails"]
    )  # fmt: skip
    assert {k for k in s["failed_checks"]} <= {"guardrail_checks.guardrails"}
    first = outputs(spark, res, "2026-03-11")

    # Idempotent: the same partition again overwrites every output with the same rows.
    (s2,) = run(defs, "2026-03-11")
    assert s2["success"]
    assert outputs(spark, res, "2026-03-11") == first

    # Same numbers as the phase 3 CLI on that date. Reading each stage back from Parquet
    # changes Spark's float summation order, so sums agree to rounding, not to the bit.
    cli = tmp_path / "cli"
    analysis_cli.run(
        analysis_cli.parse_args(
            [
                "--data",
                str(run_dir / "data"),
                "--registry",
                str(run_dir / "experiments.json"),
                "--date",
                "2026-03-11",
                "--out",
                str(cli),
                "--no-postgres",
                "--shuffle-partitions",
                "2",
            ]  # fmt: skip
        )
    )
    for f in ("suffstats.parquet", "results.parquet"):
        a = [r.asDict() for r in spark.read.parquet(str(cli / "date=2026-03-11" / f)).collect()]
        b = [r.asDict() for r in spark.read.parquet(str(res / "date=2026-03-11" / f)).collect()]
        diff = compare_rows(a, b)
        assert diff.rows == len(a) == len(b) > 0
        assert not diff.missing and not diff.count_mismatches, diff
        assert diff.max_rel_diff < 1e-9, diff
    cli_summary = json.loads((cli / "date=2026-03-11" / "summary.json").read_text())
    for k in ("spark_seconds", "stats_seconds"):
        cli_summary.pop(k)
    assert first["summary.json"] == cli_summary


def test_blocking_check_stops_downstream(datasets, tmp_path, webhook):
    url, alerts = webhook
    defs = defs_for(datasets("drift"), tmp_path / "p", webhook=url)
    (s,) = run(defs, "2026-03-06")
    assert not s["success"]
    assert s["failed_checks"] == {"exposure_table.schema": "error"}
    # exposure_table was written (and is flagged); nothing after it ran.
    assert s["materialized"] == ["exposure_table"]
    d = tmp_path / "p" / "date=2026-03-06"
    assert not (d / "unit_metrics.parquet").exists() and not (d / "results.parquet").exists()
    a = read_alerts(alerts)
    assert [x["level"] for x in a] == ["error"]
    assert "schema" in a[0]["title"] and a[0]["details"]["missing_columns"]


def test_freshness_blocks_the_last_day(datasets, tmp_path):
    (s,) = run(defs_for(datasets("outage_tail"), tmp_path / "p"), "2026-03-11")
    assert not s["success"] and s["materialized"] == ["exposure_table"]
    assert s["failed_checks"] == {"exposure_table.freshness": "error"}


def test_warning_checks_do_not_block(datasets, tmp_path, webhook):
    url, alerts = webhook
    (s,) = run(defs_for(datasets("duplicates"), tmp_path / "p", webhook=url), "2026-03-09")
    assert s["success"] and s["materialized"] == sorted(ANALYSIS)
    assert {k: v for k, v in s["failed_checks"].items() if "guardrail" not in k} == {
        "exposure_table.duplicates": "warn",
        "unit_metrics.duplicates": "warn",
    }
    a = [x for x in read_alerts(alerts) if "duplicates" in x["title"]]
    assert [x["level"] for x in a] == ["warn", "warn"]


def test_srm_marks_results_untrusted(datasets, tmp_path, webhook):
    url, alerts = webhook
    (s,) = run(defs_for(datasets("srm"), tmp_path / "p", webhook=url), "2026-03-11")
    assert s["success"] and s["failed_checks"].get("srm_checks.srm") == "warn"
    v = json.loads((tmp_path / "p" / "date=2026-03-11" / "srm_checks.json").read_text())
    last = {x["experiment_key"]: x for x in v if x["as_of_date"] == "2026-03-11"}
    assert last["exp_a"]["untrusted"] and last["exp_a"]["reasons"] == ["srm"]
    assert last["exp_b"]["untrusted"]  # the fault drops treatment exposures of both
    assert any("SRM" in x["title"] for x in read_alerts(alerts))


def test_srm_trust_status_in_postgres(datasets, tmp_path, pg_url):
    (s,) = run(defs_for(datasets("srm"), tmp_path / "p", database_url=pg_url), "2026-03-11")
    assert s["success"]

    def q(sql):
        return subprocess.run(
            ["psql", pg_url, "-X", "-q", "-tA", "-c", sql],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()

    rows = int(q("SELECT count(*) FROM results"))
    assert rows > 0
    # Every row the run wrote got a verdict; SRM days are untrusted with the reason.
    assert q("SELECT count(*) FROM results WHERE trust_status IS NULL") == "0"
    got = q(
        "SELECT trust_status, untrusted_reasons FROM results WHERE as_of_date = '2026-03-11' "
        "GROUP BY 1, 2"
    )
    assert got == "untrusted|{srm}"
    assert q("SELECT bool_and(srm_flag = (trust_status = 'untrusted')) FROM results") == "t"


def test_clean_run_is_trusted_in_postgres(datasets, tmp_path, pg_url):
    (s,) = run(defs_for(datasets("clean"), tmp_path / "p", database_url=pg_url), "2026-03-05")
    assert s["success"]
    out = subprocess.run(
        [
            "psql",
            pg_url,
            "-X",
            "-q",
            "-tA",
            "-c",
            "SELECT trust_status, count(*) FROM results GROUP BY 1",
        ],  # fmt: skip
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    assert len(out) == 1 and out[0].startswith("trusted|")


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
variants = [{key = "control", weight = 0.5, control = true}, {key = "treatment", weight = 0.5}]
[experiments.effects.treatment]
sessions = 0.05
"""


def test_late_events_backfill(spark, tmp_path):
    """Run days 1-3 on what had arrived by T (end of day 3), then deliver the rest."""
    t = "2026-03-05T00:00:00Z"
    days = ["2026-03-02", "2026-03-03", "2026-03-04"]
    run_dir = simulate(tmp_path / "run", ["--arrived-before", t], LATE_CONFIG)
    res = tmp_path / "pipeline"
    defs = defs_for(run_dir, res)
    assert all(s["success"] for s in run(defs, *days))
    before = {d: outputs(spark, res, d) for d in days}
    pl = pipeline(run_dir, res)
    assert sensors.stale_partitions(res, pl.data_root, pl.specs()) == []

    # The rest arrives: on-time events of days 4-5 and late events of days 2-3 (those of
    # day 1 arrive more than 48 h late and go to late/, which the analysis never reads).
    simulate(tmp_path / "run", ["--arrived-from", t, "--first-offset", "1000000000"], LATE_CONFIG)
    stale = sensors.stale_partitions(res, pl.data_root, pl.specs())
    assert [s.date.isoformat() for s in stale] == ["2026-03-03", "2026-03-04"]

    # The sensor asks for exactly those partitions.
    result = defs.resolve_sensor_def("late_data_sensor").evaluate_tick(
        dg.build_sensor_context(
            instance=dg.DagsterInstance.ephemeral(), definitions=defs, resources={"pipeline": pl}
        )
    )
    assert sorted(r.partition_key for r in result.run_requests) == ["2026-03-03", "2026-03-04"]
    assert all(r.tags["abp/trigger"] == "late_data" for r in result.run_requests)

    # A backfill from the first stale day re-runs it and every later materialized day.
    assert sensors.cascade(D("2026-03-03"), D("2026-03-03"), res) == [
        D("2026-03-03"),
        D("2026-03-04"),
    ]
    assert all(s["success"] for s in run(defs, "2026-03-03", "2026-03-04"))
    assert sensors.stale_partitions(res, pl.data_root, pl.specs()) == []

    # Results changed, and now equal a from-scratch run on the complete data.
    fresh = tmp_path / "fresh"
    assert all(s["success"] for s in run(defs_for(run_dir, fresh), *days))
    for d in days:
        after, clean = outputs(spark, res, d), outputs(spark, fresh, d)
        assert after == clean, d
    assert before["2026-03-02"] == outputs(spark, res, "2026-03-02")  # untouched
    for d in ("2026-03-03", "2026-03-04"):
        assert before[d]["results.parquet"] != outputs(spark, res, d)["results.parquet"]
        got = outputs(spark, res, d)["summary.json"]["metrics"]["rows_read"]
        assert got > before[d]["summary.json"]["metrics"]["rows_read"]


def test_schedule_runs_yesterday_at_two(datasets, tmp_path):
    defs = defs_for(datasets("clean"), tmp_path / "p")
    sched = defs.resolve_schedule_def("daily_analysis_schedule")
    assert sched.cron_schedule == "0 2 * * *" and sched.job_name == JOB
    ctx = dg.build_schedule_context(
        scheduled_execution_time=dt.datetime(2026, 3, 9, 2, tzinfo=dt.UTC)
    )
    (req,) = sched.evaluate_tick(ctx).run_requests
    assert req.partition_key == "2026-03-08"


@pytest.mark.parametrize("partition", ["2026-03-01", "2026-03-12"])
def test_partitions_cover_the_window(datasets, tmp_path, partition):
    job = defs_for(datasets("clean"), tmp_path / "p").resolve_job_def(JOB)
    keys = job.partitions_def.get_partition_keys()
    assert keys[0] == "2026-03-02" and keys[-1] == "2026-03-11" and partition not in keys


def test_asset_graph(datasets, tmp_path):
    g = defs_for(datasets("clean"), tmp_path / "p").resolve_asset_graph()
    deps = {
        k.to_user_string(): sorted(p.to_user_string() for p in g.get(k).parent_keys)
        for k in g.get_all_asset_keys()
    }
    assert deps == {
        "raw_exposures": [],
        "raw_metrics": [],
        "exposure_table": ["raw_exposures"],
        "unit_metrics": ["exposure_table", "raw_metrics"],
        "suffstats": ["unit_metrics"],
        "experiment_results": ["suffstats"],
        "srm_checks": ["experiment_results"],
        "guardrail_checks": ["experiment_results"],
    }
