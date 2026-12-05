"""Compare the pipeline's output for one date with ``python -m analysis`` on the same data.

    uv run python -m orchestration.compare_cli --date 2026-11-29 --work data/runs/pipeline/cli

Uses the ABP_* settings of orchestration/definitions.py. Counts and keys must
match exactly; floats agree to summation-order rounding, because the pipeline
reads each stage back from Parquet and Spark then adds in a different order.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path

from analysis import __main__ as analysis_cli
from analysis.jobs.spark import session
from orchestration.definitions import pipeline_from_env
from validation.compare import compare_rows

TOLERANCE = 1e-9


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m orchestration.compare_cli")
    p.add_argument("--date", required=True, type=dt.date.fromisoformat)
    p.add_argument("--work", required=True, type=Path, help="output directory for the CLI run")
    a = p.parse_args(argv)
    pl = pipeline_from_env()
    if pl.registry == "postgres":
        p.error("compare_cli needs a registry file (ABP_REGISTRY)")
    analysis_cli.run(
        analysis_cli.parse_args(
            [
                "--data",
                pl.data_root,
                "--registry",
                pl.registry,
                "--date",
                a.date.isoformat(),
                "--out",
                str(a.work),
                "--no-postgres",
            ]  # fmt: skip
        )
    )
    spark = session()
    ok = True
    for f in ("suffstats.parquet", "results.parquet"):
        cli = [r.asDict() for r in spark.read.parquet(str(a.work / f"date={a.date}" / f)).collect()]
        pipe = Path(pl.results_root) / f"date={a.date}" / f
        got = [r.asDict() for r in spark.read.parquet(str(pipe)).collect()]
        d = compare_rows(cli, got)
        same = not d.missing and not d.count_mismatches and d.max_rel_diff <= TOLERANCE
        ok &= same and len(cli) == len(got)
        print(
            f"{f}: {len(cli)} rows (cli) vs {len(got)} (pipeline); keys and integer columns "
            f"{'identical' if not d.missing and not d.count_mismatches else 'DIFFER'}; "
            f"max relative float difference {d.max_rel_diff:.1e} over {d.floats_compared} values"
        )
    s_cli = json.loads((a.work / f"date={a.date}" / "summary.json").read_text())
    s_pipe = json.loads((Path(pl.results_root) / f"date={a.date}" / "summary.json").read_text())
    differ = sorted(k for k in s_cli.keys() | s_pipe.keys() if s_cli.get(k) != s_pipe.get(k))
    print(f"summary.json: differs only in {differ} (timings)")
    ok &= set(differ) <= {"spark_seconds", "stats_seconds"}
    print("OK" if ok else "MISMATCH")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
