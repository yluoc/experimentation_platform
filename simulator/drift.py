"""Schema-drift fault: one Parquet file from a "legacy writer" (phase 5).

The sink validates every record and always writes the same schema, so a bad
file can only come from somewhere else: an old sink version, a backfill
script, a second writer. This writes such a file into one ``date=`` partition
of the exposures tree: exposures of that day under new event ids, but the unit column is
called ``user_id`` instead of ``unit_id``. The analysis reads every topic with
an explicit schema, so these rows come back with a null ``unit_id``, which the
orchestration schema check must catch before they reach any result.

Written with DuckDB: timestamps as TIMESTAMP(MICROS, UTC), like the sink.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import numpy as np

from simulator.simulate import SimResult, _uuids, unit_id

ROWS = 200
FILE_NAME = "exposures.v1-legacy-0-0.parquet"


def write_drift_file(res: SimResult, data_dir: Path, date: dt.date) -> Path:
    e = res.exposures
    day0 = int(dt.datetime.combine(date, dt.time(), dt.UTC).timestamp()) * 1_000_000
    idx = np.flatnonzero((e.ts_us >= day0) & (e.ts_us < day0 + 86_400_000_000))[:ROWS]
    meta = [(x.experiment_id, x.layer_id, x.variant_keys) for x in res.ids]
    # Its own event ids (the legacy writer's events are not copies of the sink's).
    ids = _uuids(e.id_hi[idx] ^ np.int64(0x5DEECE66D), e.id_lo[idx])
    rows = []
    for j, i in enumerate(idx.tolist()):
        exp_id, layer_id, vkeys = meta[int(e.a[i])]
        ts = dt.datetime.fromtimestamp(int(e.ts_us[i]) / 1e6, dt.UTC)
        rows.append(
            (
                ids[j],
                ts,
                unit_id(int(e.user[i])),
                "user_id",
                exp_id,
                layer_id,
                vkeys[int(e.b[i])],
                res.cfg.config_version,
                ts,
                0,
                j,
            )
        )
    columns = (
        "event_id VARCHAR, ts TIMESTAMPTZ, user_id VARCHAR, unit_type VARCHAR, "
        "experiment_id BIGINT, layer_id BIGINT, variant VARCHAR, config_version BIGINT, "
        "ingest_ts TIMESTAMPTZ, kafka_partition INTEGER, kafka_offset BIGINT"
    )
    hour_dir = data_dir / "exposures" / f"date={date.isoformat()}" / "hour=12"
    hour_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"CREATE TABLE legacy ({columns})")  # a constant
    con.executemany(f"INSERT INTO legacy VALUES ({', '.join('?' * 11)})", rows)
    target = hour_dir / FILE_NAME
    tmp = hour_dir / (FILE_NAME + ".tmp")  # the sink's convention: never read as *.parquet
    con.table("legacy").write_parquet(str(tmp))
    tmp.rename(target)
    return target
