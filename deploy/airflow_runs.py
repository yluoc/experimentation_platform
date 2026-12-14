"""Wait for Airflow DAG runs and summarise them (make backfill, make pipeline-demo, make demo).

    python deploy/airflow_runs.py wait --since 2026-12-14T05:00:00Z \
        [--last 2026-11-29] [--report out.json]

Polls the Airflow REST API (http://localhost:8080, the compose service; the
local setup has no login) until no run of abplatform_daily or
abplatform_late_data is queued or running and, with --last, a daily run for
that day started at or after --since has finished (the scheduler creates the
next catchup run only after the previous one ends, so "nothing active" alone
can come between two runs). It prints each run of abplatform_daily that
finishes. With --report, writes one entry per daily run
started (queued) at or after --since: its run date, state, duration and the
tasks that did not succeed, in the shape of docs/results/phase5-pipeline/
backfill-*.json. Exits 1 if any of those runs failed or ran no task (Airflow
marks a run with no task instances as successful). Standard library only.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time
import urllib.request
from pathlib import Path

DAILY, LATE = "abplatform_daily", "abplatform_late_data"


def get(base: str, path: str) -> dict:
    with urllib.request.urlopen(f"{base}/api/v2/{path}", timeout=30) as r:
        return json.load(r)


def runs(base: str, dag: str) -> list[dict]:
    out, offset = [], 0
    while True:
        page = get(base, f"dags/{dag}/dagRuns?order_by=run_after&limit=100&offset={offset}")
        out += page["dag_runs"]
        offset += len(page["dag_runs"])
        if not page["dag_runs"] or offset >= page["total_entries"]:
            return out


def run_date(r: dict) -> str:
    conf = r.get("conf") or {}
    if conf.get("run_date"):
        return conf["run_date"]
    logical = ts(r.get("logical_date"))  # D+1 02:00 UTC analyses D (pipeline/dagrun.py)
    return (logical - dt.timedelta(days=1)).date().isoformat() if logical else "?"


def ts(s: str | None) -> dt.datetime | None:
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None


def summary(base: str, r: dict) -> dict:
    tis = get(base, f"dags/{DAILY}/dagRuns/{r['dag_run_id']}/taskInstances?limit=100")
    states = {t["task_id"]: t["state"] for t in tis["task_instances"]}
    return {
        "run_date": run_date(r),
        "run_id": r["dag_run_id"],
        "run_type": r["run_type"],
        "trigger": (r.get("conf") or {}).get("trigger") or r["run_type"],
        "state": r["state"],
        "seconds": round(r["duration"], 1) if r.get("duration") is not None else None,
        "tasks": len(states),
        "not_success": {k: v for k, v in sorted(states.items()) if v != "success"},
    }


def wait(
    base: str, since: dt.datetime, timeout: float, last: str | None = None, log=print
) -> list[dict]:
    t0, seen = time.monotonic(), set()
    while True:
        active = [
            r for d in (DAILY, LATE) for r in runs(base, d) if r["state"] in ("queued", "running")
        ]
        for r in runs(base, DAILY):
            if r["dag_run_id"] in seen or r["state"] not in ("success", "failed"):
                continue
            if (ts(r.get("queued_at")) or since) < since:
                continue
            seen.add(r["dag_run_id"])
            s = summary(base, r)
            extra = f"  {s['not_success']}" if s["not_success"] else ""
            log(f"  {s['run_date']}  {s['trigger']:<10} {s['state']:<8} {s['seconds']:>6} s{extra}")
        done_last = last is None or any(
            run_date(r) == last
            and r["state"] in ("success", "failed")
            and (ts(r.get("queued_at")) or since) >= since
            for r in runs(base, DAILY)
        )
        if not active and done_last:
            break
        if time.monotonic() - t0 > timeout:
            raise SystemExit(f"timed out after {timeout:.0f} s; still active: "
                             f"{[r['dag_run_id'] for r in active]}, last day {last} "
                             f"{'done' if done_last else 'not run'}")  # fmt: skip
        time.sleep(3)
    done = [r for r in runs(base, DAILY) if (ts(r.get("queued_at")) or since) >= since]
    return [summary(base, r) for r in sorted(done, key=lambda r: ts(r["queued_at"]))]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="deploy/airflow_runs.py", description=__doc__.split("\n")[0])
    p.add_argument("cmd", choices=["wait"])
    p.add_argument("--since", required=True, help="UTC time; runs queued before it are ignored")
    p.add_argument("--last", help="UTC day (YYYY-MM-DD) whose daily run must have finished")
    p.add_argument("--report", type=Path)
    p.add_argument("--timeout", type=float, default=3600)
    p.add_argument("--base", default="http://localhost:8080")
    a = p.parse_args(argv)
    since = dt.datetime.fromisoformat(a.since.replace("Z", "+00:00"))
    t0 = time.monotonic()
    out = wait(a.base, since, a.timeout, a.last)
    total = round(time.monotonic() - t0, 1)
    ok = sum(s["state"] == "success" and s["tasks"] > 0 for s in out)
    for s in out:
        if s["tasks"] == 0:
            print(f"  {s['run_date']}: no task ran (logical date before the DAG's start date?)")
    print(f"  {ok}/{len(out)} daily runs succeeded; waited {total} s")
    if a.report:
        a.report.parent.mkdir(parents=True, exist_ok=True)
        run_seconds = round(sum(s["seconds"] or 0 for s in out), 1)
        body = {"waited_seconds": total, "run_seconds": run_seconds, "runs": out}
        a.report.write_text(json.dumps(body, indent=2) + "\n")
    return 0 if ok == len(out) else 1


if __name__ == "__main__":
    sys.exit(main())
