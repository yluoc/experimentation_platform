"""Pipeline CLI: the daily steps without Airflow, and the late-data view.

    python -m pipeline run --date 2026-11-29     # every step for one date, in this process
    python -m pipeline stale                     # analysed dates whose inputs changed
    python -m pipeline last-analysed             # newest date in pipeline_runs (backfill cascade)
    python -m pipeline compare --date D --work DIR   # outputs vs python -m analysis

Configuration: the ABP_* variables of pipeline/config.py.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path

from pipeline import runs, steps
from pipeline.config import Config


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m pipeline", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run every step for one date")
    r.add_argument("--date", required=True, type=dt.date.fromisoformat)
    r.add_argument("--trigger", default="manual")
    sub.add_parser("stale", help="list analysed dates whose input files changed")
    sub.add_parser("last-analysed", help="print the newest date in pipeline_runs")
    c = sub.add_parser("compare", help="a date's outputs vs python -m analysis")
    c.add_argument("--date", required=True, type=dt.date.fromisoformat)
    c.add_argument("--work", required=True, type=Path, help="output directory for the CLI run")
    a = p.parse_args(argv)
    cfg = Config.from_env()
    if a.cmd == "compare":
        return compare(cfg, a.date, a.work)
    if a.cmd == "run":
        out = steps.run_date(cfg, a.date, trigger=a.trigger)
        print(json.dumps(out, indent=2))
        return 0 if out["status"] == "success" else 1
    if not cfg.database_url:
        p.error("needs ABP_DATABASE_URL (fingerprints live in pipeline_runs)")
    if a.cmd == "stale":
        stale = runs.stale(runs.latest(cfg.database_url), cfg.data_root, cfg.specs())
        for s in stale:
            print(f"{s.date}  recorded {s.recorded[:12]}  now {s.current[:12]}")
        print(f"{len(stale)} stale date(s)", file=sys.stderr)
        return 0
    last = runs.last_analysed(cfg.database_url)
    print(last.isoformat() if last else "")
    return 0


def compare(cfg: Config, day: dt.date, work: Path) -> int:
    """The pipeline's outputs for one date against the analysis CLI on the same data:
    suffstats and results must be the same bytes, summary.json the same apart from
    timings (phase 5's compare_cli, for the SQL engine)."""
    from analysis import __main__ as analysis_cli

    if cfg.registry == "postgres":
        raise SystemExit("compare needs a registry file (ABP_REGISTRY)")
    analysis_cli.run(
        analysis_cli.parse_args(
            [
                "--data",
                str(cfg.data_root),
                "--registry",
                cfg.registry,
                "--date",
                day.isoformat(),
                "--out",
                str(work),
                "--no-postgres",
            ]  # fmt: skip
        )
    )
    ok = True
    for f in ("suffstats.parquet", "results.parquet"):
        a = work / f"date={day}" / f / "part-00000.parquet"
        b = cfg.run_dir(day) / f / "part-00000.parquet"
        rows = len(steps.read_rows(b))
        same = a.read_bytes() == b.read_bytes()
        ok &= same
        print(f"{f}: {rows} rows; pipeline and CLI files {'identical' if same else 'DIFFER'} "
              f"({b.stat().st_size} bytes)")  # fmt: skip
    timing = {"stage_seconds", "sql_seconds", "stats_seconds"}
    s_cli = json.loads((work / f"date={day}" / "summary.json").read_text())
    s_pipe = json.loads((cfg.run_dir(day) / "summary.json").read_text())
    differ = sorted(k for k in s_cli.keys() | s_pipe.keys() if s_cli.get(k) != s_pipe.get(k))
    print(f"summary.json: differs only in {differ} (timings)")
    ok &= set(differ) <= timing
    print("OK" if ok else "MISMATCH")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
