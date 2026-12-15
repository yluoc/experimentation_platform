"""Late data without Airflow: which analysed dates are stale, and the re-run requests.

The late-data DAG is ``runs.stale`` over ``pipeline_runs`` plus one
TriggerDagRunOperator per stale date (pipeline/dagrun.py). Here the scenario
of the phase 5 test runs on the steps directly: days 1-3 on what had arrived
by the end of day 3, then the rest arrives.
"""

import datetime as dt

from analysis import spec as spec_mod
from pipeline import dagrun, fingerprint, runs, steps
from pipeline.config import Config
from pipeline.testing import SPEC, simulate, touch

D = dt.date.fromisoformat


def test_stale_compares_latest_finished_run_and_waits_to_settle(tmp_path):
    specs = [spec_mod.from_dict(SPEC)]
    for day in ("2026-03-04", "2026-03-05", "2026-03-06"):
        touch(tmp_path, "exposures", day, 1, "a.parquet")
    fp = {d: fingerprint.inputs(tmp_path, specs, D(d)).fingerprint
          for d in ("2026-03-05", "2026-03-06")}  # fmt: skip
    rec = [
        runs.Recorded(D("2026-03-05"), fp["2026-03-05"], "success", "a"),
        runs.Recorded(D("2026-03-06"), fp["2026-03-06"], "failed", "b"),
    ]
    assert runs.stale(rec, tmp_path, specs) == []
    touch(tmp_path, "metrics", "2026-03-04", 7, "late.parquet")  # before both run dates
    got = runs.stale(rec, tmp_path, specs)
    assert [(s.date, s.recorded) for s in got] == [
        (D("2026-03-05"), fp["2026-03-05"]),
        (D("2026-03-06"), fp["2026-03-06"]),  # a failed run is re-run too (e.g. an outage)
    ]
    # Files younger than the settle time: wait for a later tick.
    assert runs.stale(rec, tmp_path, specs, settle_seconds=3600) == []
    # A run still going is compared once it has finished.
    rec[0] = runs.Recorded(D("2026-03-05"), fp["2026-03-05"], "running", "a")
    assert [s.date for s in runs.stale(rec, tmp_path, specs)] == [D("2026-03-06")]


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


def test_late_events_rerun_requests(tmp_path, pg_url):
    t = "2026-03-05T00:00:00Z"
    days = [D("2026-03-02"), D("2026-03-03"), D("2026-03-04")]
    run = simulate(tmp_path / "run", ["--arrived-before", t], LATE_CONFIG)
    cfg = Config(run / "data", tmp_path / "pipeline", str(run / "experiments.json"),
                 database_url=pg_url, settle_seconds=0)  # fmt: skip
    for d in days:
        assert steps.run_date(cfg, d, run_id=f"scheduled__{d}")["status"] == "success"
    before = {d: (cfg.run_dir(d) / "results.parquet" / "part-00000.parquet").read_bytes()
              for d in days}  # fmt: skip
    assert dagrun.rerun_requests(cfg) == []

    # The rest arrives: on-time events of days 4-5 and late events of days 2-3 (those of
    # day 1 arrive more than 48 h late and go to late/, which the analysis never reads).
    simulate(tmp_path / "run", ["--arrived-from", t, "--first-offset", "1000000000"], LATE_CONFIG)
    req = dagrun.rerun_requests(cfg)
    assert [r["conf"]["run_date"] for r in req] == ["2026-03-03", "2026-03-04"]
    assert [r["run_after"] for r in req] == ["2026-03-04T02:00:00+00:00",
                                             "2026-03-05T02:00:00+00:00"]  # fmt: skip
    for r in req:
        c = r["conf"]
        assert r["trigger_run_id"] == f"late__{c['run_date']}__{c['fingerprint'][:12]}"
        assert c["trigger"] == "late_data" and c["recorded"] != c["fingerprint"]

    # The re-runs (what the triggered DAG runs do), then nothing is stale.
    for r in req:
        day = D(r["conf"]["run_date"])
        assert steps.run_date(cfg, day, r["trigger_run_id"], "late_data")["status"] == "success"
    assert dagrun.rerun_requests(cfg) == []

    # Results changed only for the re-run dates, and equal a from-scratch run on all data.
    fresh = Config(run / "data", tmp_path / "fresh", str(run / "experiments.json"))
    for d in days:
        steps.run_date(fresh, d)
        got = (cfg.run_dir(d) / "results.parquet" / "part-00000.parquet").read_bytes()
        assert got == (fresh.run_dir(d) / "results.parquet" / "part-00000.parquet").read_bytes()
        assert (got == before[d]) is (d == D("2026-03-02")), d

    rows = runs.latest(pg_url)
    assert [(r.run_date.isoformat(), r.run_id.split("__")[0]) for r in rows] == [
        ("2026-03-02", "scheduled"),
        ("2026-03-03", "late"),
        ("2026-03-04", "late"),
    ]
    assert runs.last_analysed(pg_url) == D("2026-03-04")
