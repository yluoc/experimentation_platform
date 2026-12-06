"""The fixtures through the real pipeline: adapt -> bin/replay (direct
Parquet mode, the sink's writer) -> the Spark analysis job; the results must
equal the pandas reference computed from the same raw rows
(the check `make datasets-check` runs on the full datasets)."""

from __future__ import annotations

import gzip
import subprocess

import pandas as pd
import pytest

from analysis import __main__ as cli
from datasets import check, compare, reference
from datasets.adapt import adapt
from datasets.catalog import FIXTURES
from datasets.experiments import EXPERIMENTS
from simulator.gobin import binary


@pytest.mark.parametrize("key", ["hillstrom", "cookie_cats", "criteo_uplift"])
def test_pipeline_equals_pandas_reference(key, spark, tmp_path):
    x = EXPERIMENTS[key]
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
    date = check.final_date(key)
    args = cli.parse_args(
        [
            "--data",
            str(tmp_path / "events"),
            "--registry",
            str(src / "registry.json"),
            "--date",
            str(date),
            "--out",
            str(tmp_path / "results"),
            "--no-postgres",
            "--shuffle-partitions",
            "2",
        ]
    )
    cli.run(args)
    path = tmp_path / "results" / f"date={date}" / "results.parquet"
    rows = [r.asDict() for r in spark.read.parquet(str(path)).collect()]
    final = [r for r in rows if r["as_of_date"] == date and not r["is_control"]]

    with gzip.open(src / "units.csv.gz", "rt") as f:
        units = pd.read_csv(f)
    ref = {"reference": reference.analyze(units, x.control, list(x.metrics))}
    lines, bad = check.compare(final, ref)
    assert bad == 0, "\n".join(ln for ln in lines if not ln.startswith("ok"))
    assert len(final) == len(ref["reference"])

    # The same rows compared with themselves are identical; a perturbed copy is not.
    same, ok = compare.compare(rows, [dict(r) for r in rows])
    assert ok and "bit-identical" in same[0]
    moved = [dict(r) for r in rows]
    moved[0]["mean"] = (moved[0]["mean"] or 0) * (1 + 1e-9) + 1e-12
    assert not compare.compare(rows, moved)[1]
