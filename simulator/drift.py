"""Schema-drift fault: one Parquet file from a "legacy writer" (phase 5).

The sink validates every record and always writes the same schema, so a bad
file can only come from somewhere else: an old sink version, a backfill
script, a second writer. This writes such a file into one ``date=`` partition
of the exposures tree: exposures of that day under new event ids, but the unit column is
called ``user_id`` instead of ``unit_id``. The analysis reads every topic with
an explicit schema, so these rows come back with a null ``unit_id``, which the
orchestration schema check must catch before they reach any result.
"""

from __future__ import annotations

import datetime as dt
import shutil
import tempfile
from pathlib import Path

import numpy as np

from simulator.simulate import SimResult, _uuids, unit_id

ROWS = 200
FILE_NAME = "exposures.v1-legacy-0-0.parquet"


def write_drift_file(res: SimResult, data_dir: Path, date: dt.date) -> Path:
    from analysis.jobs.spark import session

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
    schema = (
        "event_id string, ts timestamp, user_id string, unit_type string, experiment_id long, "
        "layer_id long, variant string, config_version long, ingest_ts timestamp, "
        "kafka_partition int, kafka_offset long"
    )
    spark = session(shuffle_partitions=1, driver_memory="1g")
    hour_dir = data_dir / "exposures" / f"date={date.isoformat()}" / "hour=12"
    hour_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=data_dir) as tmp:
        out = Path(tmp) / "x"
        spark.createDataFrame(rows, schema).coalesce(1).write.parquet(str(out))
        part = next(out.glob("part-*.parquet"))
        target = hour_dir / FILE_NAME
        shutil.move(part, target)
    return target
