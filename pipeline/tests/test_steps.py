"""The daily pipeline's steps end to end on simulated data, without Airflow.

- one date run step by step equals ``python -m analysis`` byte for
  byte, and re-running it rewrites the same bytes;
- a blocking check stops everything downstream, a warning does not;
- an SRM fault marks the results untrusted (Parquet, and Postgres if running);
- re-running a date leaves the Postgres results rows identical apart from
  computed_at.
"""

import datetime as dt
import json
import subprocess

import pytest

from analysis import __main__ as analysis_cli
from pipeline import steps
from pipeline.config import Config
from pipeline.testing import read_alerts

D = dt.date.fromisoformat
OUTPUTS = ("suffstats.parquet/part-00000.parquet", "results.parquet/part-00000.parquet")
TIMINGS = {"stage_seconds", "sql_seconds", "stats_seconds"}


def config(run, results, **kw) -> Config:
    return Config(
        data_root=run / "data",
        results_root=results,
        registry=str(run / "experiments.json"),
        settle_seconds=0,
        **kw,
    )


def output_bytes(results, day) -> dict[str, bytes]:
    return {f: (results / f"date={day}" / f).read_bytes() for f in OUTPUTS}


def summary(results, day) -> dict:
    s = json.loads((results / f"date={day}" / "summary.json").read_text())
    return {k: v for k, v in s.items() if k not in TIMINGS}


def test_date_equals_cli_and_rerun_is_identical(datasets, tmp_path):
    run = datasets("clean")
    cfg = config(run, tmp_path / "p")
    r = steps.run_date(cfg, D("2026-03-11"))
    assert r["status"] == "success" and r["error"] == ""
    assert set(r["checks"]) == set(steps.BLOCKING + steps.WARNING)
    assert {k for k, v in r["checks"].items() if v != "passed"} <= {"guardrails"}
    first = output_bytes(tmp_path / "p", "2026-03-11")

    cli = tmp_path / "cli"
    analysis_cli.run(
        analysis_cli.parse_args(
            [
                "--data",
                str(run / "data"),
                "--registry",
                str(run / "experiments.json"),
                "--date",
                "2026-03-11",
                "--out",
                str(cli),
                "--no-postgres",
            ]  # fmt: skip
        )
    )
    # Same engine, same stages, the stage tables passed through Parquet: same bytes.
    assert output_bytes(cli, "2026-03-11") == first
    assert summary(cli, "2026-03-11") == summary(tmp_path / "p", "2026-03-11")

    # Idempotent: the date again rewrites every output with the same bytes.
    assert steps.run_date(cfg, D("2026-03-11"))["status"] == "success"
    assert output_bytes(tmp_path / "p", "2026-03-11") == first


def test_date_before_any_experiment(datasets, tmp_path):
    cfg = config(datasets("clean"), tmp_path / "p")
    for step in steps.ANALYSIS:
        step(cfg, D("2026-02-20"))  # nothing active yet: empty outputs, no error
    assert steps.read_rows(tmp_path / "p" / "date=2026-02-20" / "results.parquet") == []
    assert summary(tmp_path / "p", "2026-02-20")["results_rows"] == 0


def test_blocking_check_stops_downstream(datasets, tmp_path, webhook):
    url, alerts = webhook
    cfg = config(datasets("drift"), tmp_path / "p", alert_webhook=url)
    r = steps.run_date(cfg, D("2026-03-06"))
    assert r["status"] == "failed" and r["error"].startswith("schema check failed")
    assert r["checks"]["schema"] == "failed" and r["checks"]["freshness"] == "passed"
    assert {r["checks"][n] for n in steps.WARNING} == {"not_run"}
    d = tmp_path / "p" / "date=2026-03-06"
    assert not (d / "exposure_table.json").exists() and not (d / "results.parquet").exists()
    a = read_alerts(alerts)
    assert [x["level"] for x in a] == ["error"]
    assert "schema" in a[0]["title"] and a[0]["details"]["missing_columns"]
    with pytest.raises(steps.BlockingCheckFailed, match="schema"):
        steps.raw_check(cfg, D("2026-03-06"), "schema")


def test_freshness_blocks_the_last_day(datasets, tmp_path):
    r = steps.run_date(config(datasets("outage_tail"), tmp_path / "p"), D("2026-03-11"))
    assert r["status"] == "failed" and r["checks"]["freshness"] == "failed"


def test_warning_checks_do_not_block(datasets, tmp_path, webhook):
    url, alerts = webhook
    r = steps.run_date(config(datasets("duplicates"), tmp_path / "p", alert_webhook=url),
                       D("2026-03-09"))  # fmt: skip
    assert r["status"] == "success"
    assert {k: v for k, v in r["checks"].items() if v != "passed" and k != "guardrails"} == {
        "duplicates": "warning"
    }
    a = [x for x in read_alerts(alerts) if "duplicates" in x["title"]]
    assert [(x["level"], x["title"].split()[0]) for x in a] == [
        ("warn", "exposures"),
        ("warn", "metrics"),
    ]


def test_srm_marks_results_untrusted(datasets, tmp_path, webhook):
    url, alerts = webhook
    r = steps.run_date(config(datasets("srm"), tmp_path / "p", alert_webhook=url), D("2026-03-11"))
    assert r["status"] == "success" and r["checks"]["srm"] == "warning"
    v = json.loads((tmp_path / "p" / "date=2026-03-11" / "srm_checks.json").read_text())
    last = {x["experiment_key"]: x for x in v if x["as_of_date"] == "2026-03-11"}
    assert last["exp_a"]["untrusted"] and last["exp_a"]["reasons"] == ["srm"]
    assert last["exp_b"]["untrusted"]  # the fault drops treatment exposures of both
    assert any("SRM" in x["title"] for x in read_alerts(alerts))


def q(url, sql):
    return subprocess.run(
        ["psql", url, "-X", "-q", "-tA", "-c", sql], capture_output=True, text=True, check=True
    ).stdout.strip()


def test_srm_trust_status_and_runs_in_postgres(datasets, tmp_path, pg_url):
    cfg = config(datasets("srm"), tmp_path / "p", database_url=pg_url)
    r = steps.run_date(cfg, D("2026-03-11"), run_id="r1", trigger="test")
    assert r["status"] == "success"
    assert int(q(pg_url, "SELECT count(*) FROM results")) > 0
    assert q(pg_url, "SELECT count(*) FROM results WHERE trust_status IS NULL") == "0"
    got = q(
        pg_url,
        "SELECT trust_status, untrusted_reasons FROM results WHERE as_of_date = '2026-03-11' "
        "GROUP BY 1, 2",
    )
    assert got == "untrusted|{srm}"
    assert q(pg_url, "SELECT bool_and(srm_flag = (trust_status = 'untrusted')) FROM results") == "t"
    row = q(
        pg_url,
        "SELECT run_date, status, engine, run_id, trigger, input_fingerprint, "
        "checks->>'srm', finished_at IS NOT NULL FROM pipeline_runs",
    )
    assert row == f"2026-03-11|success|sql|r1|test|{r['fingerprint']}|warning|t"


def test_rerun_rows_identical_but_computed_at(datasets, tmp_path, pg_url):
    cfg = config(datasets("clean"), tmp_path / "p", database_url=pg_url)
    cols = (
        "SELECT string_agg(r::text, E'\\n' ORDER BY r::text) FROM "
        "(SELECT (to_jsonb(x) - 'computed_at') AS r FROM results x) t"
    )
    assert steps.run_date(cfg, D("2026-03-08"))["status"] == "success"
    first, at1 = q(pg_url, cols), q(pg_url, "SELECT max(computed_at) FROM results")
    assert steps.run_date(cfg, D("2026-03-08"))["status"] == "success"
    assert q(pg_url, cols) == first
    assert q(pg_url, "SELECT min(computed_at) FROM results") > at1  # every row rewritten
    assert q(pg_url, "SELECT count(*), count(DISTINCT run_id) FROM pipeline_runs") == "2|1"


def test_concurrent_loads_of_the_same_rows(datasets, tmp_path, pg_url):
    """A backfill run and the scheduled run can be active together (Airflow counts
    backfill runs apart from max_active_runs), and their loads rewrite the same as-of
    rows. Loads take a transaction-level advisory lock, so they queue, not collide."""
    import threading

    from analysis import store

    cfg = config(datasets("clean"), tmp_path / "p", database_url=pg_url)
    for step in steps.ANALYSIS[:-1]:
        step(cfg, D("2026-03-08"))
    rows = steps.read_rows(cfg.run_dir(D("2026-03-08")) / "results.parquet")
    errors: list[Exception] = []

    def load():
        for _ in range(6):
            try:
                store.write_postgres(rows, pg_url)
            except Exception as e:  # noqa: BLE001 (collected and asserted below)
                errors.append(e)

    threads = [threading.Thread(target=load) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert int(q(pg_url, "SELECT count(*) FROM results")) == len(rows)
