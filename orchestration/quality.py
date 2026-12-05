"""Data-quality checks on the raw event tree, one ``date=`` partition at a time.

Each function returns an :class:`Outcome`; orchestration/assets.py turns it
into a Dagster asset check result. Which checks block is decided there
(DESIGN.md §13): schema and freshness block, volume and duplicates warn.

- **freshness**: the newest ``hour=`` partition of the topic (any date) must
  end no earlier than ``max_lag_hours`` before the end of the run date. The
  reference is the end of the partition, not the wall clock, so the check
  means the same for the daily run (02:00 the next day) and for a backfill of
  an old date: "the sink had caught up with this day".
- **volume**: rows in ``date=D`` within ±``tolerance`` of the median of the
  ``history_days`` days before it. Skipped (passes, says so) while fewer than
  ``history_days`` earlier days have data, e.g. the first week of exposures.
- **schema**: the partition is read with the analysis schema, as the analysis
  reads it; every key column must be non-null and non-empty. A file whose
  schema lacks a column reads as nulls in it, so this also finds files with
  missing or renamed columns, and names them.
- **duplicates**: the share of rows in ``date=D`` that repeat an ``event_id``.
  The analysis removes them; a high rate points at a producer retry bug.
"""

from __future__ import annotations

import datetime as dt
import statistics
from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from analysis.jobs.suffstats import EXPOSURE_SCHEMA, METRIC_SCHEMA

SCHEMAS = {"exposures": EXPOSURE_SCHEMA, "metrics": METRIC_SCHEMA}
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
STRING_KEYS = {"event_id", "unit_id", "unit_type", "variant", "metric_name"}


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


def _read(spark: SparkSession, data_root: Path, topic: str, lo: dt.date, hi: dt.date):
    root = Path(data_root) / topic
    if not root.is_dir():
        return None
    df = (
        spark.read.schema(SCHEMAS[topic])
        .option("basePath", str(root))
        .option("pathGlobFilter", "*.parquet")
        .parquet(str(root))
    )
    return df.where((F.col("date") >= F.lit(lo)) & (F.col("date") <= F.lit(hi)))


def daily_rows(
    spark: SparkSession, data_root: Path, topic: str, lo: dt.date, hi: dt.date
) -> dict[dt.date, int]:
    df = _read(spark, data_root, topic, lo, hi)
    if df is None:
        return {}
    return {r["date"]: r["count"] for r in df.groupBy("date").count().collect()}


def volume(
    spark: SparkSession,
    data_root: Path,
    topic: str,
    run_date: dt.date,
    tolerance: float,
    history_days: int = 7,
) -> Outcome:
    lo = run_date - dt.timedelta(days=history_days)
    counts = daily_rows(spark, data_root, topic, lo, run_date)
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


def schema(spark: SparkSession, data_root: Path, topic: str, run_date: dt.date) -> Outcome:
    try:
        df = _read(spark, data_root, topic, run_date, run_date)
        if df is None:
            return Outcome(True, f"no {topic} partition for {run_date}", {"rows": 0})
        keys = KEY_COLUMNS[topic]

        def bad(c):
            col = F.col(c)
            return col.isNull() | (F.length(col) == 0) if c in STRING_KEYS else col.isNull()

        any_bad = F.lit(False)
        for c in keys:
            any_bad = any_bad | bad(c)
        agg = df.agg(
            F.count(F.lit(1)).alias("rows"),
            *[F.sum(bad(c).cast("long")).alias(c) for c in keys],
        ).collect()[0]
        rows = agg["rows"]
        null_counts = {c: int(agg[c] or 0) for c in keys if agg[c]}
        files = []
        if null_counts:
            files = [
                r["f"]
                for r in df.where(any_bad)
                .select(F.input_file_name().alias("f"))
                .distinct()
                .limit(5)
                .collect()
            ]
    except Exception as e:  # unreadable file or incompatible column type
        return Outcome(False, f"{topic} partition {run_date} is unreadable: {e}"[:500])
    missing = {}
    for f in files:
        cols = set(spark.read.parquet(f).columns)
        if gone := [c for c in keys if c not in cols]:
            missing[f.rsplit("/", 1)[-1]] = gone
    meta = {
        "rows": rows,
        "bad_key_rows": null_counts,
        "files": [f.rsplit("/", 1)[-1] for f in files],
    }
    if missing:
        meta["missing_columns"] = missing
    if not null_counts:
        return Outcome(True, f"{rows:,} {topic} rows, all key columns set", meta)
    what = "; ".join(f"{n:,} rows without {c}" for c, n in null_counts.items())
    extra = f" (files missing columns: {missing})" if missing else ""
    return Outcome(False, f"{topic} {run_date}: {what}{extra}", meta)


def duplicates(
    spark: SparkSession, data_root: Path, topic: str, run_date: dt.date, max_rate: float
) -> Outcome:
    df = _read(spark, data_root, topic, run_date, run_date)
    if df is None:
        return Outcome(True, f"no {topic} partition for {run_date}", {"rows": 0})
    r = df.agg(
        F.count(F.lit(1)).alias("rows"), F.countDistinct("event_id").alias("distinct")
    ).collect()[0]
    rows, distinct = r["rows"], r["distinct"]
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
