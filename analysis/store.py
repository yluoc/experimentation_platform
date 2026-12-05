"""Write sufficient statistics and results: Parquet files and the Postgres ``results`` table.

Layout under the results root, per run date D::

    date=D/suffstats.parquet/   daily cumulative snapshots, as_of_date = start..D
    date=D/results.parquet/     results rows, as_of_date = start..D
    date=D/summary.json         counts (rows read, duplicates, exclusions)

Both Parquet outputs are Spark directories, overwritten as a whole, so
re-running a date is idempotent.

Postgres is loaded with ``psql`` (already used by deploy/migrate.sh; no new
driver dependency): one transaction that ``COPY``s the rows into a temporary
table, deletes the matching keys from ``results`` and inserts the new rows.
"""

from __future__ import annotations

import csv
import io
import json
import shutil
import subprocess
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from analysis.jobs.suffstats import SUFFSTATS_SCHEMA
from analysis.results import COLUMN_NAMES, RESULT_COLUMNS

_SPARK_TYPES = {
    "bigint": T.LongType(),
    "text": T.StringType(),
    "boolean": T.BooleanType(),
    "date": T.DateType(),
    "double precision": T.DoubleType(),
}
RESULTS_SCHEMA = T.StructType([T.StructField(c, _SPARK_TYPES[t], True) for c, t in RESULT_COLUMNS])


def run_dir(root: Path, date) -> Path:
    return Path(root) / f"date={date.isoformat()}"


def write_parquet(spark: SparkSession, rows: list[dict], schema, path: Path) -> None:
    df = spark.createDataFrame([tuple(r[f.name] for f in schema.fields) for r in rows], schema)
    df.coalesce(1).write.mode("overwrite").parquet(str(path))


def write_run(
    spark: SparkSession, root: Path, date, suff: list[dict], results: list[dict], summary: dict
) -> Path:
    d = run_dir(root, date)
    d.mkdir(parents=True, exist_ok=True)
    write_parquet(spark, suff, SUFFSTATS_SCHEMA, d / "suffstats.parquet")
    write_parquet(spark, results, RESULTS_SCHEMA, d / "results.parquet")
    tmp = d / "summary.json.tmp"
    tmp.write_text(json.dumps(summary, indent=2, sort_keys=True, default=str) + "\n")
    shutil.move(tmp, d / "summary.json")
    return d


def to_csv(rows: list[dict]) -> str:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(COLUMN_NAMES)
    for r in rows:
        out = []
        for c in COLUMN_NAMES:
            v = r[c]
            if v is None:
                out.append("")  # NULL in CSV format
            elif isinstance(v, bool):
                out.append("true" if v else "false")
            elif isinstance(v, float):
                out.append(repr(v))  # round-trips exactly
            else:
                out.append(str(v))
        w.writerow(out)
    return buf.getvalue()


def load_sql() -> list[str]:
    cols = ", ".join(COLUMN_NAMES)
    keys = ("experiment_id", "variant", "metric", "as_of_date")
    match = " AND ".join(f"r.{k} = l.{k}" for k in keys)
    return [
        "CREATE TEMP TABLE results_load (LIKE results INCLUDING DEFAULTS) ON COMMIT DROP",
        f"COPY results_load ({cols}) FROM STDIN WITH (FORMAT csv, HEADER true)",
        f"DELETE FROM results r USING results_load l WHERE {match}",
        f"INSERT INTO results ({cols}) SELECT {cols} FROM results_load",
    ]


def write_postgres(rows: list[dict], database_url: str, psql: str = "psql") -> int:
    """Upsert rows into ``results`` in one transaction. Returns the number of rows."""
    cmd = [psql, database_url, "-X", "-q", "-v", "ON_ERROR_STOP=1", "--single-transaction"]
    for stmt in load_sql():
        cmd += ["-c", stmt]
    p = subprocess.run(cmd, input=to_csv(rows), text=True, capture_output=True, check=False)
    if p.returncode != 0:
        raise RuntimeError(f"loading results into Postgres failed: {p.stderr.strip()}")
    return len(rows)
