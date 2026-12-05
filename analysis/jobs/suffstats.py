"""Raw events -> per-(experiment, variant, metric, as-of day) sufficient statistics.

Input is the sink's tree (DESIGN.md §8): ``<root>/exposures/date=*/hour=*/*.parquet``
and ``<root>/metrics/...``. ``late/`` lives outside those directories and is
never read; only ``*.parquet`` files are read, so a crashed writer's ``.tmp``
files are ignored.

Steps (DESIGN.md §9):

1. **Dedupe** each topic by ``event_id`` (D24). The sink writes every Kafka
   record exactly once but keeps producer retries; the copy with the earliest
   ``(ingest_ts, kafka_partition, kafka_offset)`` is kept, so the choice is
   deterministic.
2. **Exposure table**: per (experiment, unit) the first exposure time ``t0``
   and its variant, and ``t_conflict``, the first exposure in any *other*
   variant. A unit is excluded from the snapshot for day d once
   ``t_conflict`` falls before d's end; the exclusions are counted.
3. **Unit-level metrics**: per unit and UTC day, the sum of each raw metric
   over events with ``t0 ≤ ts < end``, then a running sum over days, giving
   the cumulative value at every as-of day. Exposed units without metric
   events get 0.
4. **Pre-period covariate**: the same sums over ``[start − pre_days, start)``
   (before the experiment *start*, D9), 0 plus a ``has_pre`` indicator when
   the unit had no events then.
5. **Sufficient statistics** per (experiment, variant, as-of day): ``n`` and,
   per metric, ``ΣY, ΣY², ΣX, ΣX², ΣXY`` (mean metrics, X = covariate) or
   ``ΣY, ΣY², ΣD, ΣD², ΣYD`` (ratio metrics, Y/D = numerator/denominator).

Every snapshot only uses events before its own end, so the rows for day d are
what a run on day d would have produced from the same data. That is what makes
re-running idempotent and gives mSPRT its sequence of looks.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from analysis.metrics import METRICS, RATIO_PAIRS, RAW_METRICS
from analysis.spec import ExperimentSpec

EXPOSURE_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("ts", T.TimestampType()),
        T.StructField("unit_id", T.StringType()),
        T.StructField("unit_type", T.StringType()),
        T.StructField("experiment_id", T.LongType()),
        T.StructField("layer_id", T.LongType()),
        T.StructField("variant", T.StringType()),
        T.StructField("config_version", T.LongType()),
        T.StructField("ingest_ts", T.TimestampType()),
        T.StructField("kafka_partition", T.IntegerType()),
        T.StructField("kafka_offset", T.LongType()),
        T.StructField("date", T.DateType()),
        T.StructField("hour", T.IntegerType()),
    ]
)

METRIC_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("ts", T.TimestampType()),
        T.StructField("unit_id", T.StringType()),
        T.StructField("unit_type", T.StringType()),
        T.StructField("metric_name", T.StringType()),
        T.StructField("value", T.DoubleType()),
        T.StructField("ingest_ts", T.TimestampType()),
        T.StructField("kafka_partition", T.IntegerType()),
        T.StructField("kafka_offset", T.LongType()),
        T.StructField("date", T.DateType()),
        T.StructField("hour", T.IntegerType()),
    ]
)

SUFFSTATS_SCHEMA = T.StructType(
    [
        T.StructField("experiment_id", T.LongType(), False),
        T.StructField("variant", T.StringType(), False),
        T.StructField("metric", T.StringType(), False),
        T.StructField("kind", T.StringType(), False),
        T.StructField("as_of_date", T.DateType(), False),
        T.StructField("n", T.LongType(), False),
        T.StructField("n_multi_variant", T.LongType(), False),
        T.StructField("n_no_pre", T.LongType(), False),
        *[
            T.StructField(c, T.DoubleType(), True)
            for c in ("sum_y", "sum_y2", "sum_x", "sum_x2", "sum_xy", "sum_d", "sum_d2", "sum_yd")
        ],
    ]
)

UNIT = ["experiment_id", "unit_type", "unit_id"]


@dataclass
class SuffStats:
    rows: list[dict]  # SUFFSTATS_SCHEMA rows
    summary: dict = field(default_factory=dict)


def read_events(spark: SparkSession, root: Path, topic: str, schema, lo: dt.date, hi: dt.date):
    """Read one topic's tree, pruned to ``date`` partitions in ``[lo, hi]``.

    Partition pruning is exact at the upper end: an event in a partition after
    ``hi`` has ``ts`` after ``hi`` (event-time placement, or ingest-time
    placement for skewed events, whose ``ts`` is later still). At the lower end
    the caller passes one extra day; only events whose clock was more than a
    day ahead of ingest could be missed.
    """
    path = root / topic
    if not path.is_dir():
        return spark.createDataFrame([], schema)
    df = (
        spark.read.schema(schema)
        .option("basePath", str(path))
        .option("pathGlobFilter", "*.parquet")
        .parquet(str(path))
    )
    return df.where((F.col("date") >= F.lit(lo)) & (F.col("date") <= F.lit(hi)))


def dedupe(df: DataFrame) -> DataFrame:
    """Add ``_dup`` (True for every copy but the first of an ``event_id``)."""
    w = Window.partitionBy("event_id").orderBy("ingest_ts", "kafka_partition", "kafka_offset")
    return df.withColumn("_dup", F.row_number().over(w) > 1)


def _specs_df(spark: SparkSession, specs: list[ExperimentSpec], run_date: dt.date):
    rows, variants = [], []
    for s in specs:
        dates = s.as_of_dates(run_date)
        if not dates:
            continue
        rows.append(
            (s.experiment_id, s.unit_type, s.started_at, s.end(dates[-1]), s.pre_start, dates[-1])
        )
        variants += [(s.experiment_id, v.key) for v in s.variants]
    schema = (
        "experiment_id long, unit_type string, started_at timestamp, end_ts timestamp, "
        "pre_start timestamp, last_as_of date"
    )
    return (
        spark.createDataFrame(rows, schema),
        spark.createDataFrame(variants, "experiment_id long, variant string"),
    )


def exposure_table(exposures: DataFrame, specs_df: DataFrame, variants_df: DataFrame) -> DataFrame:
    """One row per (experiment, unit): first exposure ``t0``, its ``variant``, ``t_conflict``.

    Ties at the first timestamp are broken by variant key (deterministic); a
    tie between two variants also sets ``t_conflict = t0``, so such a unit is
    excluded from every snapshot.
    """
    e = (
        exposures.join(F.broadcast(specs_df), ["experiment_id", "unit_type"])
        .join(F.broadcast(variants_df), ["experiment_id", "variant"])
        .where((F.col("ts") >= F.col("started_at")) & (F.col("ts") < F.col("end_ts")))
        .select(*UNIT, "ts", "variant")
    )
    first = (
        e.groupBy(*UNIT)
        .agg(F.min(F.struct("ts", "variant")).alias("f"))
        .select(*UNIT, F.col("f.ts").alias("t0"), F.col("f.variant").alias("variant"))
    )
    conflict = (
        e.alias("e")
        .join(first.alias("f"), UNIT)
        .where(F.col("e.variant") != F.col("f.variant"))
        .groupBy(*UNIT)
        .agg(F.min("e.ts").alias("t_conflict"))
    )
    return first.join(conflict, UNIT, "left")


def unit_snapshots(units: DataFrame, metrics: DataFrame, specs_df: DataFrame) -> DataFrame:
    """One row per (experiment, unit, as_of): cumulative ``y_<m>``, covariate ``x_<m>``,
    ``has_pre`` and ``excluded``."""
    u = units.join(F.broadcast(specs_df), ["experiment_id", "unit_type"])
    m = metrics.where(F.col("metric_name").isin(*RAW_METRICS)).join(
        u.select(*UNIT, "t0", "started_at", "end_ts", "pre_start"), ["unit_type", "unit_id"]
    )

    post = (
        m.where((F.col("ts") >= F.col("t0")) & (F.col("ts") < F.col("end_ts")))
        .withColumn("as_of", F.to_date("ts"))
        .groupBy(*UNIT, "as_of")
        .pivot("metric_name", list(RAW_METRICS))
        .agg(F.sum("value"))
    )
    pre = (
        m.where((F.col("ts") >= F.col("pre_start")) & (F.col("ts") < F.col("started_at")))
        .groupBy(*UNIT)
        .pivot("metric_name", list(RAW_METRICS))
        .agg(F.sum("value"))
        .select(*UNIT, *[F.col(r).alias(f"x_{r}") for r in RAW_METRICS], F.lit(1).alias("_pre"))
    )

    # Every as-of day from the unit's first-exposure day to the last snapshot.
    grid = u.select(
        *UNIT,
        "variant",
        "t_conflict",
        "end_ts",
        F.explode(F.sequence(F.to_date("t0"), F.col("last_as_of"))).alias("as_of"),
    )
    w = (
        Window.partitionBy(*UNIT)
        .orderBy("as_of")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    snap = grid.join(post, [*UNIT, "as_of"], "left")
    for r in RAW_METRICS:
        snap = snap.withColumn(f"y_{r}", F.sum(F.coalesce(F.col(r), F.lit(0.0))).over(w)).drop(r)
    snap = snap.join(pre, UNIT, "left")
    for r in RAW_METRICS:
        snap = snap.withColumn(f"x_{r}", F.coalesce(F.col(f"x_{r}"), F.lit(0.0)))
    snapshot_end = F.least(F.date_add("as_of", 1).cast("timestamp"), F.col("end_ts"))
    return (
        snap.withColumn("has_pre", F.col("_pre").isNotNull())
        .withColumn(
            "excluded", F.col("t_conflict").isNotNull() & (F.col("t_conflict") < snapshot_end)
        )
        .drop("_pre")
    )


def aggregate(snap: DataFrame) -> tuple[list, list]:
    """Sums per (experiment, variant, as_of) over included units, and exclusion counts."""
    keys = ["experiment_id", "variant", "as_of"]
    aggs = [
        F.count(F.lit(1)).alias("n"),
        F.sum(F.when(F.col("has_pre"), 0).otherwise(1)).alias("n_no_pre"),
    ]
    for r in RAW_METRICS:
        y, x = F.col(f"y_{r}"), F.col(f"x_{r}")
        aggs += [
            F.sum(y).alias(f"sy_{r}"),
            F.sum(y * y).alias(f"syy_{r}"),
            F.sum(x).alias(f"sx_{r}"),
            F.sum(x * x).alias(f"sxx_{r}"),
            F.sum(x * y).alias(f"sxy_{r}"),
        ]
    for num, den in RATIO_PAIRS:
        aggs.append(F.sum(F.col(f"y_{num}") * F.col(f"y_{den}")).alias(f"syd_{num}_{den}"))
    included = snap.where(~F.col("excluded")).groupBy(*keys).agg(*aggs).collect()
    excluded = (
        snap.where(F.col("excluded")).groupBy(*keys).agg(F.count(F.lit(1)).alias("n")).collect()
    )
    return included, excluded


def to_rows(included: list, excluded: list) -> list[dict]:
    """Reshape the wide aggregate into SUFFSTATS_SCHEMA rows (one per metric)."""
    n_excl = {(r.experiment_id, r.variant, r.as_of): r.n for r in excluded}
    by_key = {(r.experiment_id, r.variant, r.as_of): r.asDict() for r in included}
    for k in n_excl:
        by_key.setdefault(k, None)
    rows = []
    for (exp_id, variant, as_of), a in sorted(by_key.items()):
        base = {
            "experiment_id": exp_id,
            "variant": variant,
            "as_of_date": as_of,
            "n": a["n"] if a else 0,
            "n_multi_variant": n_excl.get((exp_id, variant, as_of), 0),
            "n_no_pre": a["n_no_pre"] if a else 0,
        }
        for m in METRICS.values():
            row = dict(base, metric=m.name, kind=m.kind)
            row.update(
                dict.fromkeys(
                    ("sum_y", "sum_y2", "sum_x", "sum_x2", "sum_xy", "sum_d", "sum_d2", "sum_yd"),
                    0.0 if a else None,
                )
            )
            if a:
                y = m.numerator
                row.update(sum_y=a[f"sy_{y}"], sum_y2=a[f"syy_{y}"])
                if m.kind == "mean":
                    row.update(
                        sum_x=a[f"sx_{y}"],
                        sum_x2=a[f"sxx_{y}"],
                        sum_xy=a[f"sxy_{y}"],
                        sum_d=None,
                        sum_d2=None,
                        sum_yd=None,
                    )
                else:
                    d = m.denominator
                    row.update(
                        sum_d=a[f"sy_{d}"],
                        sum_d2=a[f"syy_{d}"],
                        sum_yd=a[f"syd_{y}_{d}"],
                        sum_x=None,
                        sum_x2=None,
                        sum_xy=None,
                    )
            rows.append(row)
    return rows


def active_specs(specs: list[ExperimentSpec], run_date: dt.date) -> list[ExperimentSpec]:
    """The experiments with at least one snapshot on or before ``run_date``."""
    return [s for s in specs if s.as_of_dates(run_date)]


def read_range(specs: list[ExperimentSpec], run_date: dt.date) -> tuple[dt.date, dt.date]:
    """The ``date`` partitions a run for ``run_date`` reads (inclusive).

    One day before the earliest pre-period (see :func:`read_events`) up to the
    run date. Orchestration fingerprints exactly these partitions to decide
    when a run's inputs changed.
    """
    lo = min(s.pre_start for s in specs).date() - dt.timedelta(days=1)
    return lo, run_date


def _counts(df: DataFrame) -> dict:
    r = df.agg(F.count(F.lit(1)).alias("rows"), F.sum(F.col("_dup").cast("long")).alias("d"))
    r = r.collect()[0]
    return {"rows_read": r["rows"], "duplicates_removed": r["d"] or 0}


# The stages below are what `compute` chains in memory. Orchestration runs
# them as separate assets and stores each result as Parquet in between
# (orchestration/assets.py); both paths produce the same rows.


def stage_exposure_table(
    spark: SparkSession, root: Path, specs: list[ExperimentSpec], run_date: dt.date
) -> tuple[DataFrame, dict]:
    """Step 1-2: deduped exposures -> exposure table, plus read counts."""
    specs = active_specs(specs, run_date)
    specs_df, variants_df = _specs_df(spark, specs, run_date)
    lo, hi = read_range(specs, run_date)
    exp_raw = dedupe(read_events(spark, root, "exposures", EXPOSURE_SCHEMA, lo, hi)).cache()
    units = exposure_table(exp_raw.where(~F.col("_dup")), specs_df, variants_df)
    summary = {"read_dates": [lo.isoformat(), hi.isoformat()], "exposures": _counts(exp_raw)}
    return units, summary


def stage_unit_metrics(
    spark: SparkSession,
    root: Path,
    specs: list[ExperimentSpec],
    run_date: dt.date,
    units: DataFrame,
) -> tuple[DataFrame, dict]:
    """Step 3-4: per-unit cumulative metrics and covariates for every as-of day."""
    specs = active_specs(specs, run_date)
    specs_df, _ = _specs_df(spark, specs, run_date)
    lo, hi = read_range(specs, run_date)
    met_raw = dedupe(read_events(spark, root, "metrics", METRIC_SCHEMA, lo, hi)).cache()
    snap = unit_snapshots(units, met_raw.where(~F.col("_dup")), specs_df)
    return snap, {"metrics": _counts(met_raw)}


def stage_suffstats(snap: DataFrame) -> list[dict]:
    """Step 5: sufficient statistics rows from the unit snapshots."""
    return to_rows(*aggregate(snap))


def compute(
    spark: SparkSession, root: Path, specs: list[ExperimentSpec], run_date: dt.date
) -> SuffStats:
    """Sufficient statistics for every experiment and as-of day up to ``run_date``."""
    specs = active_specs(specs, run_date)
    if not specs:
        return SuffStats([], {"experiments": 0})
    units, s_exp = stage_exposure_table(spark, root, specs, run_date)
    units = units.cache()
    snap, s_met = stage_unit_metrics(spark, root, specs, run_date, units)
    rows = stage_suffstats(snap)
    summary = {"run_date": run_date.isoformat(), **s_exp, **s_met}
    units.unpersist()
    spark.catalog.clearCache()
    return SuffStats(rows, summary)
