"""Run the analysis for one date.

    uv run python -m analysis --data data/runs/fast/data \\
        --registry data/runs/fast/experiments.json --date 2026-11-29 \\
        --out data/runs/fast/results [--database-url postgres://... | --no-postgres]

Computes daily cumulative sufficient statistics for every experiment from its
start up to --date, turns them into results, writes
both to Parquet under --out/date=<date>/ and upserts the results into the
Postgres ``results`` table.

The engine is DuckDB over analysis/sql/*.sql (analysis.sqlengine), with
distribution functions and the advanced columns from analysis.stats
(DECISIONS.md D70-D71). The v1 engine was removed in phase 14 (D79).
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
from pathlib import Path

from analysis import spec as spec_mod
from analysis import store
from analysis.results import Options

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
    return p.parse_args(argv)


def run(a) -> dict:
    from analysis import sqlengine

    specs = spec_mod.load(a.registry)
    r = sqlengine.compute(a.data, specs, a.date, Options(alpha=a.alpha, mde_rel=a.mde))
    summary = dict(r.summary)
    summary.update(
        suffstats_rows=len(r.suffstats),
        results_rows=len(r.results),
        experiments={
            s.key: experiment_summary(s, r.results, a.date) for s in specs if s.as_of_dates(a.date)
        },
    )
    con = r.con or sqlengine.connect()
    d = sqlengine.write_run(con, a.out, a.date, r, summary)
    loaded = 0
    if not a.no_postgres:
        loaded = store.write_postgres(r.results, a.database_url, sqlengine.provenance(a.date))
    print(
        f"analysis {a.date}: {len(specs)} experiments, {len(r.suffstats)} suffstats rows, "
        f"{len(r.results)} results rows -> {d}"
        + (f"; {loaded} rows upserted into Postgres results" if loaded else "")
        + f" (sql {summary.get('sql_seconds', 0):.1f}s,"
        f" stats {summary.get('stats_seconds', 0):.2f}s)",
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
