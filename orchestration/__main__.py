"""Pipeline CLI: backfills and stale-partition reports outside the UI.

    uv run python -m orchestration backfill --start 2026-11-16 --end 2026-11-29 [--no-cascade]
    uv run python -m orchestration stale

``backfill`` runs the daily job for every partition in the range, in date
order, through Dagster (each partition is a recorded run in $DAGSTER_HOME, so
the UI shows them). Because results are cumulative, a backfill of
``[start, end]`` also re-runs every partition after ``end`` that was already
materialized (``--no-cascade`` turns that off; then those partitions stay
stale until the late-data sensor or another backfill re-runs them).
Configuration: the ABP_* variables of orchestration/definitions.py.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import time
from pathlib import Path

import dagster as dg


def _instance() -> dg.DagsterInstance:
    return (
        dg.DagsterInstance.get()
        if os.environ.get("DAGSTER_HOME")
        else dg.DagsterInstance.ephemeral()
    )


def run_partitions(
    defs: dg.Definitions, days: list[dt.date], instance=None, log=print, log_level="WARNING"
) -> list[dict]:
    """Run the daily job for each date in order. Returns one summary per partition."""
    from orchestration.definitions import JOB

    job = defs.resolve_job_def(JOB)
    instance = instance or _instance()
    out = []
    for day in days:
        t0 = time.monotonic()
        r = job.execute_in_process(
            partition_key=day.isoformat(),
            instance=instance,
            raise_on_error=False,
            run_config={"loggers": {"console": {"config": {"log_level": log_level}}}},
        )
        checks = {}
        for e in r.all_events:
            if e.event_type_value == "ASSET_CHECK_EVALUATION":
                ev = e.event_specific_data
                checks[f"{ev.asset_key.to_user_string()}.{ev.check_name}"] = (
                    "pass" if ev.passed else ev.severity.value.lower()
                )
        done = sorted(
            {
                e.asset_key.to_user_string()
                for e in r.all_events
                if e.event_type_value == "ASSET_MATERIALIZATION"
            }
        )
        s = {
            "partition": day.isoformat(),
            "success": r.success,
            "seconds": round(time.monotonic() - t0, 1),
            "materialized": done,
            "failed_checks": {k: v for k, v in checks.items() if v != "pass"},
            "checks": len(checks),
            "check_names": sorted(checks),
            "run_id": r.run_id,
        }
        log(
            f"{s['partition']}: {'ok' if r.success else 'FAILED'} in {s['seconds']} s, "
            f"{len(done)} assets, {s['checks']} checks"
            + (f", failed: {s['failed_checks']}" if s["failed_checks"] else "")
        )
        out.append(s)
    return out


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m orchestration", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("backfill", help="run the daily job for a date range")
    b.add_argument("--start", required=True, type=dt.date.fromisoformat)
    b.add_argument("--end", required=True, type=dt.date.fromisoformat)
    b.add_argument("--no-cascade", action="store_true", help="do not re-run later partitions")
    b.add_argument("--report", type=Path, help="write the per-partition summary as JSON")
    sub.add_parser("stale", help="list materialized partitions whose inputs changed")
    a = p.parse_args(argv)

    from orchestration import sensors
    from orchestration.definitions import defs, pipeline_from_env

    pl = pipeline_from_env()
    if a.cmd == "stale":
        stale = sensors.stale_partitions(pl.results_root, pl.data_root, pl.specs())
        for s in stale:
            print(f"{s.date}  recorded {s.recorded[:12]}  now {s.current[:12]}")
        print(f"{len(stale)} stale partition(s)", file=sys.stderr)
        return 0
    if a.end < a.start:
        p.error("--end is before --start")
    days = (
        [a.start + dt.timedelta(days=i) for i in range((a.end - a.start).days + 1)]
        if a.no_cascade
        else sensors.cascade(a.start, a.end, Path(pl.results_root))
    )
    extra = len(days) - ((a.end - a.start).days + 1)
    print(
        f"backfill {a.start}..{a.end}: {len(days)} partition(s)"
        + (f", incl. {extra} later materialized one(s) (cumulative results)" if extra else ""),
        file=sys.stderr,
    )
    t0 = time.monotonic()
    out = run_partitions(defs, days, log=lambda m: print(m, file=sys.stderr))
    total = round(time.monotonic() - t0, 1)
    print(f"backfill done in {total} s: {sum(s['success'] for s in out)}/{len(out)} succeeded",
          file=sys.stderr)  # fmt: skip
    if a.report:
        a.report.parent.mkdir(parents=True, exist_ok=True)
        a.report.write_text(json.dumps({"seconds": total, "partitions": out}, indent=2) + "\n")
    return 0 if all(s["success"] for s in out) else 1


if __name__ == "__main__":
    sys.exit(main())
