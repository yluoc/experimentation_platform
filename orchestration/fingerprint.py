"""What a run read, as a hash: how the pipeline notices late data.

The run for date D reads the ``date=`` partitions ``[lo, D]`` of both topics
(:func:`analysis.jobs.suffstats.read_range`) and recomputes every daily
snapshot from the start, so its results depend on every file in that range.
Before reading, the ``exposure_table`` asset records a fingerprint of the
inputs: the registry digest plus ``(path, size, mtime)`` of every
``*.parquet`` file in the range. The sink only ever adds files (each Kafka
record is written once, files are renamed into place and never rewritten), so
a late event changes the fingerprint of every run date whose range covers the
partition it landed in, and of no other. That is exactly the set of results
the late event invalidates (DESIGN.md §13, DECISIONS.md D34).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from dataclasses import asdict, dataclass
from pathlib import Path

from analysis.jobs.suffstats import active_specs, read_range
from analysis.spec import ExperimentSpec
from orchestration import registry

TOPICS = ("exposures", "metrics")
INPUTS_FILE = "inputs.json"


@dataclass(frozen=True)
class Inputs:
    run_date: str
    read_dates: tuple[str, str] | None  # None: no experiment is active on run_date
    registry: str
    fingerprint: str
    files: int
    bytes: int
    newest_mtime_ns: int


def partition_files(data_root: Path, topic: str, date: dt.date) -> list[tuple[str, int, int]]:
    """``(relative path, size, mtime_ns)`` of the visible files in one ``date=`` partition."""
    d = Path(data_root) / topic / f"date={date.isoformat()}"
    if not d.is_dir():
        return []
    out = []
    for f in sorted(d.glob("hour=*/*.parquet")):
        st = f.stat()
        out.append((str(f.relative_to(data_root)), st.st_size, st.st_mtime_ns))
    return out


def inputs(data_root: Path, specs: list[ExperimentSpec], run_date: dt.date) -> Inputs:
    active = active_specs(specs, run_date)
    reg = registry.digest(active)
    if not active:
        return Inputs(run_date.isoformat(), None, reg, hashlib.sha256(reg.encode()).hexdigest(),
                      0, 0, 0)  # fmt: skip
    lo, hi = read_range(active, run_date)
    h = hashlib.sha256(reg.encode())
    n = size = newest = 0
    day = lo
    while day <= hi:
        for topic in TOPICS:
            for rel, sz, mt in partition_files(data_root, topic, day):
                h.update(f"{rel}\0{sz}\0{mt}\n".encode())
                n, size, newest = n + 1, size + sz, max(newest, mt)
        day += dt.timedelta(days=1)
    return Inputs(
        run_date.isoformat(), (lo.isoformat(), hi.isoformat()), reg, h.hexdigest(), n, size, newest
    )


def save(path: Path, x: Inputs) -> None:
    from analysis.store import write_json

    write_json(asdict(x), path)


def recorded(path: Path) -> Inputs | None:
    try:
        d = json.loads(Path(path).read_text())
    except FileNotFoundError:
        return None
    d["read_dates"] = tuple(d["read_dates"]) if d["read_dates"] else None
    return Inputs(**d)
