"""Write sufficient statistics and results: Parquet files and the Postgres ``results`` table.

Layout under the results root, per run date D::

    date=D/suffstats.parquet/   daily cumulative snapshots, as_of_date = start..D
    date=D/results.parquet/     results rows, as_of_date = start..D
    date=D/summary.json         counts (rows read, duplicates, exclusions)

Both Parquet outputs are directories holding one ``part-00000.parquet``
(written by analysis.sqlengine), overwritten as a whole, so
re-running a date is idempotent. Every output is first written next to its
final path and then swapped in (:func:`swap_into_place`), so a crashed run
never leaves a half-written directory under the final name.

Postgres is loaded with ``psql`` (already used by deploy/migrate.sh; no new
driver dependency): one transaction that upserts the metric catalogue
(``metric_catalog``, from analysis/metrics.py), ``COPY``s the rows into a
temporary table, deletes the matching keys from ``results`` and inserts the new
rows with their provenance columns.
"""

from __future__ import annotations

import csv
import io
import json
import os
import shutil
import subprocess
import uuid
from pathlib import Path

from analysis.metrics import CATALOG_COLUMNS, catalog_rows
from analysis.results import COLUMN_NAMES

# Provenance columns of `results` (migration 0007): which code and which run
# wrote a row. Not part of RESULT_COLUMNS (the analysis output); added at load.
PROVENANCE_COLUMNS: tuple[str, ...] = (
    "engine",
    "engine_version",
    "sql_version",
    "run_date",
    "input_fingerprint",
)


def run_dir(root: Path, date) -> Path:
    return Path(root) / f"date={date.isoformat()}"


def temp_path(final: Path) -> Path:
    """A sibling of ``final`` that no reader looks at (hidden, unique)."""
    return final.with_name(f".{final.name}.tmp-{uuid.uuid4().hex[:12]}")


def swap_into_place(tmp: Path, final: Path) -> None:
    """Replace ``final`` (file or directory) with ``tmp``.

    A file is replaced atomically (``rename``). A directory cannot be renamed
    over a non-empty one, so the old one is first renamed aside: readers can
    see no ``final`` for the instant between the two renames, but never a
    partial one. Leftover ``.tmp-``/``.old-`` siblings of crashed runs are
    removed on the next write.
    """
    final = Path(final)
    for stale in final.parent.glob(f".{final.name}.*-*"):
        if stale != tmp:
            shutil.rmtree(stale, ignore_errors=True) if stale.is_dir() else stale.unlink(True)
    if tmp.is_dir() and final.exists():
        old = final.with_name(f".{final.name}.old-{uuid.uuid4().hex[:12]}")
        os.rename(final, old)
        os.rename(tmp, final)
        shutil.rmtree(old, ignore_errors=True)
    else:
        os.replace(tmp, final)


def write_json(obj, path: Path) -> None:
    tmp = temp_path(Path(path))
    tmp.write_text(json.dumps(obj, indent=2, sort_keys=True, default=str) + "\n")
    swap_into_place(tmp, Path(path))


def read_rows(path: Path) -> list[dict]:
    """Rows of a Parquet file or directory written by the SQL engine, in file order."""
    import duckdb

    con = duckdb.connect(":memory:")
    p = Path(path)
    src = str(p / "*.parquet") if p.is_dir() else str(p)
    # hive_partitioning off: the path has date=D in it, which is not a column of the file.
    cur = con.execute("SELECT * FROM read_parquet($p, hive_partitioning = false)", {"p": src})
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


def to_csv(rows: list[dict], columns: tuple[str, ...] = COLUMN_NAMES) -> str:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(columns)
    for r in rows:
        out = []
        for c in columns:
            v = r.get(c)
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


# Transaction-level advisory lock held by every write to `results` (the load
# here, the trust-status update in pipeline/trust.py). Two pipeline runs can be
# active at once (an Airflow backfill run beside the scheduled run, phase 13) and
# both rewrite the same as-of rows; without it the second DELETE misses the first
# one's uncommitted INSERT and its own INSERT fails on the primary key (D78).
RESULTS_LOCK = "SELECT pg_advisory_xact_lock(7461001)"


def _literal(v) -> str:
    """A SQL literal for a catalogue value (code constants from analysis/metrics.py)."""
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return repr(float(v))
    return "'" + str(v).replace("'", "''") + "'"


def catalog_sql() -> str:
    """Upsert every metric of analysis/metrics.py into metric_catalog."""
    cols = ", ".join(CATALOG_COLUMNS)
    values = ",\n".join(
        "(" + ", ".join(_literal(r[c]) for c in CATALOG_COLUMNS) + ")" for r in catalog_rows()
    )
    update = ", ".join(f"{c} = EXCLUDED.{c}" for c in CATALOG_COLUMNS[1:])
    return (
        f"INSERT INTO metric_catalog ({cols}) VALUES\n{values}\n"
        f"ON CONFLICT (metric) DO UPDATE SET {update}, updated_at = now()"
    )


def load_sql() -> list[str]:
    cols = ", ".join((*COLUMN_NAMES, *PROVENANCE_COLUMNS))
    keys = ("experiment_id", "variant", "metric", "as_of_date")
    match = " AND ".join(f"r.{k} = l.{k}" for k in keys)
    return [
        RESULTS_LOCK,
        catalog_sql(),
        "CREATE TEMP TABLE results_load (LIKE results INCLUDING DEFAULTS) ON COMMIT DROP",
        f"COPY results_load ({cols}) FROM STDIN WITH (FORMAT csv, HEADER true)",
        f"DELETE FROM results r USING results_load l WHERE {match}",
        f"INSERT INTO results ({cols}) SELECT {cols} FROM results_load",
    ]


def write_postgres(
    rows: list[dict], database_url: str, provenance: dict | None = None, psql: str = "psql"
) -> int:
    """Upsert rows into ``results`` in one transaction, each with the same
    ``provenance`` (keys of :data:`PROVENANCE_COLUMNS`; missing keys are NULL).
    Returns the number of rows."""
    cmd = [psql, database_url, "-X", "-q", "-v", "ON_ERROR_STOP=1", "--single-transaction"]
    for stmt in load_sql():
        cmd += ["-c", stmt]
    prov = {c: (provenance or {}).get(c) for c in PROVENANCE_COLUMNS}
    data = to_csv([r | prov for r in rows], (*COLUMN_NAMES, *PROVENANCE_COLUMNS))
    p = subprocess.run(cmd, input=data, text=True, capture_output=True, check=False)
    if p.returncode != 0:
        raise RuntimeError(f"loading results into Postgres failed: {p.stderr.strip()}")
    return len(rows)
