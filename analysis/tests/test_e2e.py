"""End to end on simulator output: simulator -> Parquet (sink writer) -> SQL engine -> stats.

Point estimates must be close to the simulator's ground truth: every raw and
CUPED relative effect within 5 standard errors of the true effect (a gross
error, not a statistical miss), and the large injected effect detected.
"""

import datetime as dt
import json
import math
import os
import subprocess
import uuid
from pathlib import Path

import pytest

from analysis import __main__ as cli
from analysis import sqlengine, store
from analysis.metrics import METRICS
from simulator import __main__ as sim_cli

CONFIG = """
seed = 11
users = 12000
start = "2026-03-02T00:00:00Z"
days = 7
pre_days = 7
[faults]
duplicate_rate = 0.02
late_rate = 0.01
cross_variant_units = 0.005
[[experiments]]
key = "big"
layer = "l1"
primary_metric = "sessions"
variants = [{key = "control", weight = 0.5, control = true}, {key = "t", weight = 0.5}]
[experiments.effects.t]
sessions = 0.10
revenue = 0.10
latency_ms = { value = 20.0, kind = "absolute" }
[[experiments]]
key = "three"
layer = "l2"
variants = [{key = "control", weight = 0.4, control = true},
            {key = "a", weight = 0.3}, {key = "b", weight = 0.3}]
[experiments.effects.a]
clicks = 0.05
"""


# Ground-truth comparison (was analysis/report.py, whose CLI was removed in D69).
GT_METRICS = {  # analysis metric -> ground-truth key
    "sessions": "sessions",
    "impressions": "impressions",
    "clicks": "clicks",
    "revenue": "revenue",
    "latency_ms": "latency_ms",
    "ctr": "ctr",
    "latency_per_session": "latency_per_session",
}


def compare_rows(results: list[dict], gt: dict) -> list[dict]:
    out = []
    by_id = {e["experiment_id"]: e for e in gt["experiments"]}
    for exp_id in sorted({r["experiment_id"] for r in results}):
        rs = [r for r in results if r["experiment_id"] == exp_id]
        last = max(r["as_of_date"] for r in rs)
        truth = by_id[exp_id]["true_effects"]
        for r in sorted(rs, key=lambda r: (r["variant"], r["metric"])):
            if r["as_of_date"] != last or r["is_control"] or r["variant"] not in truth:
                continue
            t = truth[r["variant"]][GT_METRICS[r["metric"]]]
            row = {
                "experiment": r["experiment_key"],
                "variant": r["variant"],
                "metric": r["metric"],
                "as_of": str(last),
                "n_t": r["n"],
                "n_c": r["control_n"],
                "true_rel": t["relative"],
                "rel": r["rel_effect"],
                "rel_lo": r["rel_ci_low"],
                "rel_hi": r["rel_ci_high"],
                "cuped_rel": r["cuped_rel_effect"],
                "cuped_lo": r["cuped_rel_ci_low"],
                "cuped_hi": r["cuped_rel_ci_high"],
                "vr": r["variance_reduction"],
                "srm_p": r["srm_p_value"],
                "n_multi": r["n_multi_variant"],
            }
            for pre, lo, hi, est in (
                ("", "rel_lo", "rel_hi", "rel"),
                ("cuped_", "cuped_lo", "cuped_hi", "cuped_rel"),
            ):
                if row[est] is None:
                    row[pre + "covers"] = None
                    row[pre + "z"] = None
                    continue
                se = (row[hi] - row[lo]) / (2 * 1.959963984540054)
                row[pre + "covers"] = row[lo] <= t["relative"] <= row[hi]
                row[pre + "z"] = (row[est] - t["relative"]) / se if se > 0 else math.nan
            out.append(row)
    return out


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("e2e")
    (tmp / "c.toml").write_text(CONFIG)
    out = tmp / "run"
    assert (
        sim_cli.main(["--config", str(tmp / "c.toml"), "--mode", "parquet", "--out", str(out)]) == 0
    )
    args = cli.parse_args(
        [
            "--data",
            str(out / "data"),
            "--registry",
            str(out / "experiments.json"),
            "--date",
            "2026-03-08",
            "--out",
            str(out / "results"),
            "--no-postgres",
        ]
    )
    summary = cli.run(args)
    rows = store.read_rows(out / "results" / "date=2026-03-08" / "results.parquet")
    gt = json.loads((out / "ground_truth.json").read_text())
    return summary, rows, gt


def test_estimates_close_to_ground_truth(run):
    _, rows, gt = run
    cmp = compare_rows(rows, gt)
    assert len(cmp) == 7 * (1 + 2)  # 7 metrics x 3 treatment variants
    for r in cmp:
        assert abs(r["z"]) < 5, r
        if r["cuped_z"] is not None:
            assert abs(r["cuped_z"]) < 5, r
    big = {r["metric"]: r for r in cmp if r["experiment"] == "big"}
    assert big["sessions"]["cuped_lo"] > 0  # +10% sessions is detected
    assert big["latency_per_session"]["rel_lo"] > 0  # +20 ms per session


def test_daily_snapshots_and_counts(run):
    summary, rows, gt = run
    days = sorted({r["as_of_date"] for r in rows})
    assert days == [dt.date(2026, 3, 2) + dt.timedelta(days=i) for i in range(7)]
    # Duplicates in the Parquet are what the simulator injected (minus the late ones).
    assert summary["metrics"]["duplicates_removed"] > 0
    assert summary["exposures"]["duplicates_removed"] > 0
    # Cross-variant units are excluded and counted.
    cross = sum(e["cross_variant_units"] for e in gt["experiments"])
    excluded = sum(
        sum(e["multi_variant_excluded"].values()) for e in summary["experiments"].values()
    )
    assert cross > 0 and 0.8 * cross <= excluded <= cross
    # n per variant on the last day is close to the true exposed counts.
    for e in gt["experiments"]:
        got = summary["experiments"][e["key"]]["units"]
        for v, n in e["exposed_units"].items():
            assert (
                0.97 * n
                <= got[v] + summary["experiments"][e["key"]]["multi_variant_excluded"][v]
                <= n
            )


def test_cuped_reduces_variance(run):
    _, rows, _ = run
    last = max(r["as_of_date"] for r in rows)
    vr = [
        r["variance_reduction"]
        for r in rows
        if r["as_of_date"] == last and r["metric"] == "sessions" and not r["is_control"]
    ]
    assert vr and all(v > 0.2 for v in vr)


@pytest.mark.skipif(not os.environ.get("ABP_TEST_DATABASE_URL"), reason="needs Postgres (make up)")
def test_postgres_load_is_idempotent(run, tmp_path):
    from analysis import store

    _, rows, _ = run
    base = os.environ["ABP_TEST_DATABASE_URL"]
    name = f"abp_results_test_{uuid.uuid4().hex[:8]}"

    def psql(url, sql):
        return subprocess.run(
            ["psql", url, "-X", "-q", "-tA", "-v", "ON_ERROR_STOP=1", "-c", sql],
            capture_output=True,
            text=True,
            check=True,
        ).stdout

    psql(base, f"CREATE DATABASE {name}")
    url = base.rsplit("/", 1)[0] + "/" + name
    try:
        migrations = Path(cli.__file__).resolve().parents[1] / "assignment" / "migrations"
        for sql in sorted(migrations.glob("*.sql")):
            subprocess.run(
                ["psql", url, "-X", "-q", "-v", "ON_ERROR_STOP=1", "-f", str(sql)],
                check=True,
                capture_output=True,
            )
        prov = sqlengine.provenance(dt.date(2026, 1, 20), "fp-test")
        assert store.write_postgres(rows, url) == len(rows)  # no provenance: NULLs
        assert store.write_postgres(rows, url, prov) == len(rows)  # re-run replaces, no duplicates
        assert int(psql(url, "SELECT count(*) FROM results")) == len(rows)
        # Provenance on every row, and the whole catalogue with its directions (0007).
        got = psql(
            url,
            "SELECT DISTINCT engine, engine_version, sql_version, run_date, input_fingerprint "
            "FROM results",
        ).strip()
        assert got == "|".join(str(prov[c]) for c in store.PROVENANCE_COLUMNS)
        cat = dict(
            line.split("|")
            for line in psql(url, "SELECT metric, direction FROM metric_catalog").split()
        )
        assert cat == {m.name: m.direction for m in METRICS.values()}
        r = next(
            r
            for r in rows
            if r["metric"] == "sessions"
            and not r["is_control"]
            and r["as_of_date"] == max(x["as_of_date"] for x in rows)
        )
        got = psql(
            url,
            f"SELECT p_value, guardrail_status IS NULL, srm_flag FROM results "
            f"WHERE experiment_id = {r['experiment_id']} AND variant = '{r['variant']}' "
            f"AND metric = 'sessions' AND as_of_date = '{r['as_of_date']}'",
        )
        p, gnull, srm = got.strip().split("|")
        assert float(p) == r["p_value"]  # exact float round trip
        assert gnull == "t" and srm == ("t" if r["srm_flag"] else "f")
    finally:
        psql(base, f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
