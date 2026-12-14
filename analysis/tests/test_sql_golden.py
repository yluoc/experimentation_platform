"""The SQL engine against golden files: the v1 engine's output, frozen.

Phase 12 compared the SQL engine with the v1 engine live on these cases
(docs/results/v2/parity.txt). Phase 14 removed the v1 engine (DECISIONS.md D79);
before that, its rows of every case were written to testdata/golden/analysis/*.json.gz, so the
SQL engine stays pinned to the reference results within the tiers of
analysis/parity.py (D74). Cases:

- tiny: the hand-written dataset of test_jobs.py (duplicates, a unit in two
  variants, a late/ file, a .tmp file, an unregistered experiment, events
  before exposure and at the stop time) plus a unit whose first two
  exposures tie between variants; as of the last day and mid-experiment;
- sim: simulator output with 2% duplicates, 1% late events, 0.5% units in
  two variants, a 3-variant experiment and a 14-day pre-period;
- sim_outage: the same with a 72 h outage, so 2026-03-04 has no files;
- the three dataset fixtures (Hillstrom with a pre-period; Cookie Cats and
  Criteo without one);
- empty: no input files at all.

The inputs are regenerated each run (seeded simulator, fixed fixtures), so a
golden file is only valid while they are what they were; the golden suffstats
cells pin that. A deliberate change to the engine's output (a new column, a
fixed bug) updates the golden files in the same commit, with the reason in
DECISIONS.md.

Set ABP_PARITY_REPORT=<path> to write the per-column report
(`make parity-report` -> docs/results/v2/parity-golden.txt).
"""

from __future__ import annotations

import datetime as dt
import gzip
import json
import os
import re
import subprocess
from pathlib import Path

import pytest

from analysis import parity, sqlengine
from analysis import spec as spec_mod
from analysis.metrics import METRICS
from analysis.tests import test_jobs as tiny_case
from simulator import __main__ as sim_cli
from simulator.gobin import binary

REPORT: list[str] = []

SIM_CONFIG = """
seed = 23
users = 6000
start = "2026-03-02T00:00:00Z"
days = 6
pre_days = 14
{faults}
[[experiments]]
key = "two"
layer = "l1"
primary_metric = "sessions"
variants = [{{key = "control", weight = 0.5, control = true}}, {{key = "t", weight = 0.5}}]
[experiments.effects.t]
sessions = 0.05
revenue = 0.10
[[experiments]]
key = "three"
layer = "l2"
variants = [{{key = "control", weight = 0.4, control = true}},
            {{key = "b", weight = 0.3}}, {{key = "a", weight = 0.3}}]
[experiments.effects.a]
clicks = 0.05
"""
FAULTS = """[faults]
duplicate_rate = 0.02
late_rate = 0.01
cross_variant_units = 0.005
"""
OUTAGE = FAULTS + 'outage_start = "2026-03-04T00:00:00Z"\noutage_hours = 72.0\n'


GOLDEN = Path(__file__).resolve().parents[2] / "testdata" / "golden" / "analysis"


def plain(rows: list[dict]) -> list[dict]:
    """Rows as the golden files hold them: JSON values, dates as ISO strings."""
    enc = [
        {k: (v.isoformat() if isinstance(v, dt.date) else v) for k, v in r.items()} for r in rows
    ]
    return json.loads(json.dumps(enc))


def golden(name: str) -> dict:
    path = GOLDEN / (re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_") + ".json.gz")
    with gzip.open(path, "rt") as f:
        return json.load(f)


def check(name: str, root: Path, specs, run_date: dt.date) -> None:
    g = golden(name)
    assert g["run_date"] == run_date.isoformat()
    r = sqlengine.compute(root, specs, run_date)
    q_suff, q_res = plain(r.suffstats), plain(r.results)
    res = parity.compare(g["results"], q_res)
    suff = parity.compare(g["suffstats"], q_suff)
    REPORT.extend(parity.report_lines(name, "results", res))
    REPORT.extend(parity.report_lines(name, "suffstats", suff))
    assert res.ok, parity.report_lines(name, "results", res)
    assert suff.ok, parity.report_lines(name, "suffstats", suff)
    # The SQL engine emits suffstats for exactly the metrics each experiment
    # needs: its own plus the mean metric of every raw input (for mSPRT's τ),
    # in every (variant, day) cell the v1 engine had.
    for s in specs:
        need = set(s.metrics)
        for m in s.metrics:
            need |= {METRICS[m].numerator} | ({METRICS[m].denominator} - {None})
        cells = {(v, d) for e, v, d in g["cells"] if e == s.experiment_id}
        got = {
            (r["variant"], r["as_of_date"], r["metric"])
            for r in q_suff
            if r["experiment_id"] == s.experiment_id
        }
        assert got == {(v, d, m) for v, d in cells for m in need}
    assert len(q_res) == len(g["results"])


@pytest.fixture(scope="module", autouse=True)
def write_report():
    yield
    path = os.environ.get("ABP_PARITY_REPORT")
    if path and REPORT:
        head = [
            "# SQL engine (DuckDB) vs the golden files (the v1 engine's rows, frozen in"
            " phase 14), produced by: make parity-report",
            "# tolerances (D74): integers/strings/dates equal; sums and means 1e-9 relative;",
            "#   other floats 1e-7 relative or 1e-12 absolute; NULL must match NULL",
            "# 'rows' counts the SQL engine's rows; golden suffstats hold the rows the SQL",
            "#   engine emits (the metrics an experiment needs, D76)",
        ]
        Path(path).write_text("\n".join(head + REPORT) + "\n")


TIE = [  # u7: control and treatment at the same first timestamp -> excluded from the start
    tiny_case.E("2026-01-11T08:00:00", "u7", "treatment"),
    tiny_case.E("2026-01-11T08:00:00", "u7", "control"),
    tiny_case.M("2026-01-11T09:00:00", "u7", "sessions", 2.0),
]


@pytest.fixture(scope="module")
def tiny_root(tmp_path_factory):
    root = tmp_path_factory.mktemp("tiny-parity")
    tiny_case.write_events(root, tiny_case.EVENTS + TIE)
    hour = root / "metrics" / "date=2026-01-11" / "hour=09"
    (hour / "metrics.v1-0-100-200.parquet.tmp").write_text("not parquet")
    return root


@pytest.mark.parametrize("day", [11, 20])
def test_tiny(tiny_root, day):
    check(f"tiny as of 01-{day}", tiny_root, [tiny_case.SPEC], dt.date(2026, 1, day))


@pytest.fixture(scope="module")
def sim_runs(tmp_path_factory):
    out = {}
    for name, faults in (("sim", FAULTS), ("sim_outage", OUTAGE)):
        tmp = tmp_path_factory.mktemp(name)
        (tmp / "c.toml").write_text(SIM_CONFIG.format(faults=faults))
        args = ["--config", str(tmp / "c.toml"), "--mode", "parquet", "--out", str(tmp / "run")]
        assert sim_cli.main(args) == 0
        out[name] = tmp / "run"
    return out


@pytest.mark.parametrize("name", ["sim", "sim_outage"])
def test_simulator(sim_runs, name):
    run = sim_runs[name]
    specs = spec_mod.load(run / "experiments.json")
    if name == "sim_outage":
        assert not list((run / "data" / "exposures").glob("date=2026-03-04/hour=*/*.parquet"))
    check(name, run / "data", specs, dt.date(2026, 3, 7))


@pytest.mark.parametrize("key", ["hillstrom", "cookie_cats", "criteo_uplift"])
def test_dataset_fixtures(tmp_path, key):
    from datasets import check as ds_check
    from datasets.adapt import adapt
    from datasets.catalog import FIXTURES

    src = adapt(key, raw=FIXTURES, out=tmp_path)
    subprocess.run(
        [
            str(binary("replay")),
            "-mode",
            "parquet",
            "-in",
            str(src / "events.tsv"),
            "-out",
            str(tmp_path / "events"),
        ],
        check=True,
        capture_output=True,
    )
    specs = spec_mod.load(src / "registry.json")
    check(f"fixture {key}", tmp_path / "events", specs, ds_check.final_date(key))


def test_empty_input(tmp_path):
    r = sqlengine.compute(tmp_path, [tiny_case.SPEC], dt.date(2026, 1, 20))
    assert r.suffstats == [] and r.results == []
    REPORT.append(f"{'ok ':4s}{'empty input':28s} 0 suffstats rows, 0 results rows (as v1)")


def test_sql_engine_is_deterministic(sim_runs, monkeypatch):
    """Re-running gives bit-identical rows, whatever the thread count (D76).

    Repeated, because a thread-order dependence shows up only on some runs:
    an unordered float sum over three variants in the SRM statistic once made
    this test fail about one run in three.
    """
    run = sim_runs["sim"]
    specs = spec_mod.load(run / "experiments.json")
    date = dt.date(2026, 3, 7)
    first = sqlengine.compute(run / "data", specs, date)
    for threads in ("", "1", "", "3", ""):
        if threads:
            monkeypatch.setenv("ABP_DUCKDB_THREADS", threads)
        else:
            monkeypatch.delenv("ABP_DUCKDB_THREADS", raising=False)
        again = sqlengine.compute(run / "data", specs, date)
        assert again.suffstats == first.suffstats
        assert again.results == first.results
