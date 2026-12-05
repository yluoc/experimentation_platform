"""Run the analysis for one date.

    uv run python -m analysis --data data/runs/fast/data \\
        --registry data/runs/fast/experiments.json --date 2026-11-29 \\
        --out data/runs/fast/results [--database-url postgres://... | --no-postgres]

Computes daily cumulative sufficient statistics for every experiment from its
start up to --date (Spark), turns them into results (analysis.stats), writes
both to Parquet under --out/date=<date>/ and upserts the results into the
Postgres ``results`` table.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time
from pathlib import Path

from analysis import spec as spec_mod
from analysis import store
from analysis.jobs import spark as spark_mod
from analysis.jobs import suffstats
from analysis.results import Options, analyze_all

DEFAULT_DB = "postgres://abp:abp@localhost:5432/abplatform"


def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="python -m analysis", description=__doc__.split("\n")[0])
    p.add_argument("--data", required=True, type=Path, help="sink data root (exposures/, metrics/)")
    p.add_argument("--registry", required=True, type=Path, help="experiments.json")
    p.add_argument("--date", required=True, type=dt.date.fromisoformat, help="run date (UTC)")
    p.add_argument("--out", required=True, type=Path, help="results root")
    p.add_argument("--database-url", default=os.environ.get("DATABASE_URL", DEFAULT_DB))
    p.add_argument("--no-postgres", action="store_true", help="only write Parquet")
    p.add_argument("--alpha", type=float, default=0.05)
    p.add_argument("--mde", type=float, default=0.02, help="relative MDE for the mSPRT τ")
    p.add_argument("--shuffle-partitions", type=int, default=16)
    return p.parse_args(argv)


def run(a) -> dict:
    specs = spec_mod.load(a.registry)
    t0 = time.monotonic()
    spark = spark_mod.session(shuffle_partitions=a.shuffle_partitions)
    ss = suffstats.compute(spark, a.data, specs, a.date)
    t_spark = time.monotonic() - t0
    results = analyze_all(specs, ss.rows, Options(alpha=a.alpha, mde_rel=a.mde))
    t_stats = time.monotonic() - t0 - t_spark
    summary = dict(ss.summary)
    summary.update(
        suffstats_rows=len(ss.rows),
        results_rows=len(results),
        spark_seconds=round(t_spark, 2),
        stats_seconds=round(t_stats, 3),
        experiments={
            s.key: experiment_summary(s, results, a.date) for s in specs if s.as_of_dates(a.date)
        },
    )
    d = store.write_run(spark, a.out, a.date, ss.rows, results, summary)
    loaded = 0
    if not a.no_postgres:
        loaded = store.write_postgres(results, a.database_url)
    print(
        f"analysis {a.date}: {len(specs)} experiments, {len(ss.rows)} suffstats rows, "
        f"{len(results)} results rows -> {d}"
        + (f"; {loaded} rows upserted into Postgres results" if loaded else "")
        + f" (spark {t_spark:.1f}s, stats {t_stats:.2f}s)",
        file=sys.stderr,
    )
    return summary


def experiment_summary(s, results, date) -> dict:
    last = max(
        (r["as_of_date"] for r in results if r["experiment_id"] == s.experiment_id), default=None
    )
    rows = [r for r in results if r["experiment_id"] == s.experiment_id and r["as_of_date"] == last]
    per_v = {r["variant"]: r for r in rows if r["metric"] == s.primary_metric}
    return {
        "as_of_date": last.isoformat() if last else None,
        "units": {v: r["n"] for v, r in per_v.items()},
        "multi_variant_excluded": {v: r["n_multi_variant"] for v, r in per_v.items()},
        "srm_p_value": rows[0]["srm_p_value"] if rows else None,
    }


def main(argv=None) -> int:
    run(parse_args(argv))
    return 0


if __name__ == "__main__":
    sys.exit(main())
