"""Late data: which materialized partitions are stale, and the sensor that re-runs them.

A partition D is **stale** when the fingerprint of its inputs now differs from
the one its ``exposure_table`` step recorded (orchestration/fingerprint.py).
Because every run date reads all ``date=`` partitions from the earliest
pre-period up to itself, a late event that lands in partition d makes every
materialized run date D ≥ d stale, and nothing before d: the cumulative
invalidation is a consequence of the fingerprint, not a separate rule.
"""

from __future__ import annotations

import datetime as dt
import time
from dataclasses import dataclass
from pathlib import Path

from orchestration import fingerprint


@dataclass(frozen=True)
class Stale:
    date: dt.date
    recorded: str
    current: str
    newest_mtime_ns: int


def materialized_dates(results_root: Path) -> list[dt.date]:
    """Run dates whose inputs were recorded (exposure_table ran at least once)."""
    out = []
    for d in Path(results_root).glob("date=*"):
        if (d / fingerprint.INPUTS_FILE).exists():
            out.append(dt.date.fromisoformat(d.name.split("=", 1)[1]))
    return sorted(out)


def stale_partitions(
    results_root: Path, data_root: Path, specs, settle_seconds: float = 0, now: float | None = None
) -> list[Stale]:
    """Materialized partitions whose inputs changed since they ran.

    A partition whose newest input file is younger than ``settle_seconds`` is
    left for a later tick, so a burst of late files triggers one re-run, not
    one per file.
    """
    now = time.time() if now is None else now
    out = []
    for day in materialized_dates(results_root):
        rec = fingerprint.recorded(Path(results_root) / f"date={day}" / fingerprint.INPUTS_FILE)
        cur = fingerprint.inputs(Path(data_root), specs, day)
        if rec is None or rec.fingerprint == cur.fingerprint:
            continue
        if now - cur.newest_mtime_ns / 1e9 < settle_seconds:
            continue
        out.append(Stale(day, rec.fingerprint, cur.fingerprint, cur.newest_mtime_ns))
    return out


def cascade(start: dt.date, end: dt.date, results_root: Path) -> list[dt.date]:
    """The partitions a backfill of ``[start, end]`` must run.

    Results are cumulative: the run for every date ≥ ``start`` read the dates
    being backfilled, so every already-materialized partition after ``end`` is
    re-run too (in date order). Partitions before ``start`` are not affected.
    """
    days = [start + dt.timedelta(days=i) for i in range((end - start).days + 1)]
    later = [d for d in materialized_dates(results_root) if d > end]
    return days + later
