"""The ``pipeline_runs`` table (migration 0006) and late-data detection.

``begin`` inserts a row with the input fingerprint before any step reads the
data, so a recorded fingerprint is never newer than the data the run saw.
``finish`` sets the status. :func:`stale` is what the late-data DAG runs:
the analysed dates whose latest finished run recorded a fingerprint that
differs from the files on disk now (DECISIONS.md D34). Because every run date
reads every ``date=`` partition from the earliest pre-period up to itself, a
late file in partition d changes the fingerprint of every analysed date
D >= d and of no date before it, so "re-run that date and every later
analysed date" falls out of the comparison.

Postgres is reached with ``psql`` (as in registry.py and analysis/store.py);
values are passed as psql variables and quoted by psql (``:'name'``).
"""

from __future__ import annotations

import datetime as dt
import json
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

from pipeline import fingerprint

ENGINE = "sql"


def psql(url: str, sql: str, **params) -> str:
    """Run one statement with ``:'name'`` parameters; returns unaligned output."""
    cmd = ["psql", url, "-X", "-q", "-tA", "-v", "ON_ERROR_STOP=1"]
    for k, v in params.items():
        cmd += ["-v", f"{k}={'' if v is None else v}"]
    p = subprocess.run(cmd, input=sql, capture_output=True, text=True, check=False)
    if p.returncode != 0:
        raise RuntimeError(f"pipeline_runs: {p.stderr.strip()}")
    return p.stdout.strip()


def begin(url: str, inp: fingerprint.Inputs, run_id: str, trigger: str) -> int:
    lo, hi = inp.read_dates or (None, None)
    out = psql(
        url,
        """INSERT INTO pipeline_runs (run_date, input_fingerprint, engine, run_id, trigger,
                                       read_from, read_to, input_files, input_bytes)
           VALUES (:'run_date', :'fp', :'engine', :'run_id', :'trigger',
                   NULLIF(:'lo', '')::date, NULLIF(:'hi', '')::date, :'files', :'bytes')
           RETURNING id""",
        run_date=inp.run_date,
        fp=inp.fingerprint,
        engine=ENGINE,
        run_id=run_id,
        trigger=trigger,
        lo=lo,
        hi=hi,
        files=inp.files,
        bytes=inp.bytes,
    )
    return int(out)


def finish(url: str, row_id: int, status: str, checks: dict, error: str = "") -> None:
    psql(
        url,
        """UPDATE pipeline_runs
              SET status = :'status', finished_at = now(), checks = :'checks'::jsonb,
                  error = NULLIF(:'error', '')
            WHERE id = :'id'""",
        status=status,
        checks=json.dumps(checks, sort_keys=True),
        error=error.replace("\n", " ")[:2000],
        id=row_id,
    )


@dataclass(frozen=True)
class Recorded:
    run_date: dt.date
    fingerprint: str
    status: str
    run_id: str


def latest(url: str) -> list[Recorded]:
    """Each analysed date's latest run, in date order."""
    out = psql(
        url,
        """SELECT DISTINCT ON (run_date) run_date, input_fingerprint, status, run_id
             FROM pipeline_runs ORDER BY run_date, id DESC""",
    )
    rows = [line.split("|", 3) for line in out.splitlines() if line]
    return [Recorded(dt.date.fromisoformat(d), f, s, r) for d, f, s, r in rows]


@dataclass(frozen=True)
class Stale:
    date: dt.date
    recorded: str
    current: str
    newest_mtime_ns: int


def stale(
    recorded: list[Recorded],
    data_root: Path,
    specs,
    settle_seconds: float = 0,
    now: float | None = None,
) -> list[Stale]:
    """Analysed dates whose inputs changed since their latest finished run.

    A date whose run is still going is left for a later tick (its row is
    compared once it finishes). A date whose newest input file is younger than
    ``settle_seconds`` is left too, so a burst of late files triggers one
    re-run, not one per file.
    """
    now = time.time() if now is None else now
    out = []
    for r in recorded:
        if r.status == "running":
            continue
        cur = fingerprint.inputs(Path(data_root), specs, r.run_date)
        if cur.fingerprint == r.fingerprint:
            continue
        if now - cur.newest_mtime_ns / 1e9 < settle_seconds:
            continue
        out.append(Stale(r.run_date, r.fingerprint, cur.fingerprint, cur.newest_mtime_ns))
    return out


def last_analysed(url: str) -> dt.date | None:
    out = psql(url, "SELECT max(run_date) FROM pipeline_runs")
    return dt.date.fromisoformat(out) if out else None
