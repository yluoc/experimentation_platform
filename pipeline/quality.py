"""Data-quality checks on the raw event tree, one ``date=`` partition at a time.

Each function returns an :class:`Outcome`; :mod:`pipeline.steps` decides
what a failure does (DESIGN.md §13): schema and freshness block, volume and
duplicates warn. The checks read the Parquet with DuckDB, the way the SQL
engine reads it (``analysis/sql/01_events.sql``): the same file list, columns
matched by name.

- **freshness**: the newest ``hour=`` partition of the topic (any date) must
  end no earlier than ``max_lag_hours`` before the end of the run date. The
  reference is the end of the partition, not the wall clock, so the check
  means the same for the daily run (02:00 the next day) and for a backfill of
  an old date: "the sink had caught up with this day".
- **volume**: rows in ``date=D`` within ±``tolerance`` of the median of the
  ``history_days`` days before it. Skipped (passes, says so) while fewer than
  ``history_days`` earlier days have data, e.g. the first week of exposures.
- **schema**: the partition is read into the analysis column types, as the
  analysis reads it; every key column must be non-null and non-empty. A file
  whose schema lacks a column reads as nulls in it, so this also finds files
  with missing or renamed columns, and names them.
- **duplicates**: the share of rows in ``date=D`` that repeat an ``event_id``.
  The analysis removes them; a high rate points at a producer retry bug.
"""

from __future__ import annotations

import datetime as dt
import statistics
from dataclasses import dataclass, field
from pathlib import Path

import duckdb

from analysis.sqlengine import list_files

# The analysis column types of the key columns (analysis/sql/01_events.sql).
KEY_TYPES = {
    "event_id": "VARCHAR",
    "ts": "TIMESTAMPTZ",
    "unit_id": "VARCHAR",
    "unit_type": "VARCHAR",
    "experiment_id": "BIGINT",
    "variant": "VARCHAR",
    "metric_name": "VARCHAR",
    "value": "DOUBLE",
    "ingest_ts": "TIMESTAMPTZ",
}
KEY_COLUMNS = {
    "exposures": (
        "event_id",
        "ts",
        "unit_id",
        "unit_type",
        "experiment_id",
        "variant",
        "ingest_ts",
    ),
    "metrics": ("event_id", "ts", "unit_id", "unit_type", "metric_name", "value", "ingest_ts"),
}


@dataclass
class Outcome:
    passed: bool
    description: str
    metadata: dict = field(default_factory=dict)


def _day_end(d: dt.date) -> dt.datetime:
    return dt.datetime.combine(d + dt.timedelta(days=1), dt.time(), dt.UTC)


def newest_hour(data_root: Path, topic: str) -> dt.datetime | None:
    """Start of the newest ``date=/hour=`` directory that holds a visible file."""
    root = Path(data_root) / topic
    if not root.is_dir():
        return None
    for d in sorted(root.glob("date=*"), reverse=True):
        for h in sorted(d.glob("hour=*"), reverse=True):
            if any(h.glob("*.parquet")):
                day = dt.date.fromisoformat(d.name.split("=", 1)[1])
                return dt.datetime.combine(day, dt.time(int(h.name.split("=", 1)[1])), dt.UTC)
    return None


def freshness(data_root: Path, topic: str, run_date: dt.date, max_lag_hours: float) -> Outcome:
    newest = newest_hour(data_root, topic)
    end = _day_end(run_date)
    if newest is None:
        return Outcome(False, f"no {topic} data at all", {"max_lag_hours": max_lag_hours})
    through = newest + dt.timedelta(hours=1)
    lag = (end - through).total_seconds() / 3600
    ok = lag <= max_lag_hours
    return Outcome(
        ok,
        f"{topic} data through {through:%Y-%m-%d %H:%M}Z; "
        + (f"{lag:.0f} h before the end of {run_date}" if lag > 0 else f"covers {run_date}"),
        {
            "data_through": through.isoformat(),
            "lag_hours": round(lag, 2),
            "max_lag_hours": max_lag_hours,
        },
    )


def _files(data_root: Path, topic: str, lo: dt.date, hi: dt.date) -> list[str]:
    return list_files(Path(data_root), topic, lo, hi)


def _con() -> duckdb.DuckDBPyConnection:
    """Counts and null checks only: nothing large enough to spill."""
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")
    return con


def daily_rows(data_root: Path, topic: str, lo: dt.date, hi: dt.date) -> dict[dt.date, int]:
    files = _files(data_root, topic, lo, hi)
    if not files:
        return {}
    rows = (
        _con()
        .execute(
            "SELECT date, count(*) FROM read_parquet($f, hive_partitioning = true, "
            "union_by_name = true) GROUP BY date",
            {"f": files},
        )
        .fetchall()
    )
    return {d: n for d, n in rows}


def volume(
    data_root: Path,
    topic: str,
    run_date: dt.date,
    tolerance: float,
    history_days: int = 7,
) -> Outcome:
    lo = run_date - dt.timedelta(days=history_days)
    counts = daily_rows(data_root, topic, lo, run_date)
    rows = counts.get(run_date, 0)
    history = [counts.get(lo + dt.timedelta(days=i), 0) for i in range(history_days)]
    meta = {"rows": rows, "trailing_days": history, "tolerance": tolerance}
    if sum(1 for x in history if x > 0) < history_days:
        return Outcome(
            True,
            f"skipped: {sum(1 for x in history if x > 0)} of the {history_days} days before "
            f"{run_date} have {topic} data",
            meta | {"skipped": True},
        )
    median = statistics.median(history)
    change = rows / median - 1
    ok = abs(change) <= tolerance
    return Outcome(
        ok,
        f"{rows:,} {topic} rows, {change:+.0%} vs the trailing {history_days}-day median "
        f"{median:,.0f} (allowed ±{tolerance:.0%})",
        meta | {"median": median, "change": round(change, 4)},
    )


def _bad(c: str) -> str:
    col = f"CAST({c} AS {KEY_TYPES[c]})"  # names are constants of this module
    if KEY_TYPES[c] == "VARCHAR":
        return f"({col} IS NULL OR length({col}) = 0)"
    return f"({col} IS NULL)"


def schema(data_root: Path, topic: str, run_date: dt.date) -> Outcome:
    files = _files(data_root, topic, run_date, run_date)
    if not files:
        return Outcome(True, f"no {topic} partition for {run_date}", {"rows": 0})
    keys = KEY_COLUMNS[topic]
    con = _con()
    src = "read_parquet($f, union_by_name = true, filename = true)"
    try:
        sums = ", ".join(f"sum(CASE WHEN {_bad(c)} THEN 1 ELSE 0 END)" for c in keys)
        rows, *bad = con.execute(f"SELECT count(*), {sums} FROM {src}", {"f": files}).fetchone()
        null_counts = {c: int(n) for c, n in zip(keys, bad, strict=True) if n}
        files_bad = []
        if null_counts:
            any_bad = " OR ".join(_bad(c) for c in keys)
            files_bad = [
                r[0]
                for r in con.execute(
                    f"SELECT DISTINCT filename FROM {src} WHERE {any_bad} ORDER BY 1 LIMIT 5",
                    {"f": files},
                ).fetchall()
            ]
    except duckdb.Error as e:  # unreadable file or incompatible column type
        return Outcome(False, f"{topic} partition {run_date} is unreadable: {e}"[:500])
    missing = {}
    for f in files_bad:
        cols = {
            r[0] for r in con.execute("SELECT name FROM parquet_schema($f)", {"f": f}).fetchall()
        }
        if gone := [c for c in keys if c not in cols]:
            missing[f.rsplit("/", 1)[-1]] = gone
    meta = {
        "rows": rows,
        "bad_key_rows": null_counts,
        "files": [f.rsplit("/", 1)[-1] for f in files_bad],
    }
    if missing:
        meta["missing_columns"] = missing
    if not null_counts:
        return Outcome(True, f"{rows:,} {topic} rows, all key columns set", meta)
    what = "; ".join(f"{n:,} rows without {c}" for c, n in null_counts.items())
    extra = f" (files missing columns: {missing})" if missing else ""
    return Outcome(False, f"{topic} {run_date}: {what}{extra}", meta)


def duplicates(data_root: Path, topic: str, run_date: dt.date, max_rate: float) -> Outcome:
    files = _files(data_root, topic, run_date, run_date)
    if not files:
        return Outcome(True, f"no {topic} partition for {run_date}", {"rows": 0})
    rows, distinct = (
        _con()
        .execute(
            "SELECT count(*), count(DISTINCT event_id) FROM read_parquet($f, union_by_name = true)",
            {"f": files},
        )
        .fetchone()
    )
    rate = 1 - distinct / rows if rows else 0.0
    return Outcome(
        rate <= max_rate,
        f"{rows - distinct:,} of {rows:,} {topic} rows repeat an event_id ({rate:.2%}; "
        f"allowed {max_rate:.1%})",
        {
            "rows": rows,
            "duplicate_rows": rows - distinct,
            "rate": round(rate, 6),
            "max_rate": max_rate,
        },
    )
