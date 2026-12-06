"""Event tables and the emit line format shared by the adapters."""

from __future__ import annotations

import datetime as dt
import hashlib
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import xxhash

US_PER_S = 1_000_000
US_PER_H = 3600 * US_PER_S
US_PER_DAY = 24 * US_PER_H


def to_us(t: dt.datetime) -> int:
    return int(t.timestamp()) * US_PER_S


def rng_for(dataset: str, seed: int, stream: str) -> np.random.Generator:
    """An independent, reproducible random stream per (dataset, purpose)."""
    return np.random.default_rng([seed, xxhash.xxh32_intdigest(f"{dataset}/{stream}".encode())])


@dataclass
class Events:
    """One row per event. ``etype`` names what the event is (``exposure``, a
    metric, or ``spend_pre``); ``k`` numbers repeated events of one type."""

    ts: np.ndarray  # int64 µs
    row: np.ndarray  # int64, the dataset row (unit)
    etype: np.ndarray  # str
    k: np.ndarray  # int64
    metric: np.ndarray  # str ("" for exposures)
    value: np.ndarray  # float64

    @staticmethod
    def make(ts, row, etype: str, metric: str, value, k=None) -> Events:
        n = len(row)
        return Events(
            np.asarray(ts, np.int64),
            np.asarray(row, np.int64),
            np.full(n, etype, dtype=object),
            np.zeros(n, np.int64) if k is None else np.asarray(k, np.int64),
            np.full(n, metric, dtype=object),
            np.asarray(value, np.float64),
        )

    @staticmethod
    def concat(parts: list[Events]) -> Events:
        return Events(*(np.concatenate([getattr(p, f) for p in parts]) for f in Events.FIELDS))

    FIELDS = ("ts", "row", "etype", "k", "metric", "value")

    def __len__(self) -> int:
        return len(self.ts)

    def sorted(self) -> Events:
        """Event-time order, ties broken by (row, etype, k): fully deterministic."""
        et = pd.factorize(self.etype, sort=True)[0]
        order = np.lexsort((self.k, et, self.row, self.ts))
        return Events(*(getattr(self, f)[order] for f in Events.FIELDS))


def event_id(dataset: str, row: int, etype: str, k: int) -> str:
    """UUID-shaped id from xxh3-128 of (dataset, row, event type, k)."""
    h = xxhash.xxh3_128_hexdigest(f"{dataset}|{row}|{etype}|{k}".encode())
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"


def fmt_value(v: float) -> str:
    return str(int(v)) if float(v).is_integer() else repr(float(v))


def write_lines(
    path: Path,
    ev: Events,
    dataset: str,
    experiment_id: int,
    units: np.ndarray,
    variants: np.ndarray,
    chunk: int = 200_000,
) -> dict:
    """Write ``ev`` (sorted) as emit lines; arrival = event time (on-time delivery).

    Exposure: ``E id ts arrival unit user_id experiment layer variant config_version``
    with layer = the experiment id and config_version 0 (no published config:
    the assignment comes from the dataset). Metric: ``M id ts arrival unit user_id
    metric value``. Returns counts and the SHA-256 of the file.
    """
    h = hashlib.sha256()
    counts = {"exposures.v1": 0, "metrics.v1": 0}
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        for lo in range(0, len(ev), chunk):
            sl = slice(lo, lo + chunk)
            lines = []
            for ts, row, et, k, m, v in zip(
                ev.ts[sl].tolist(),
                ev.row[sl].tolist(),
                ev.etype[sl],
                ev.k[sl].tolist(),
                ev.metric[sl],
                ev.value[sl].tolist(),
                strict=True,
            ):
                eid = event_id(dataset, row, et, k)
                if et == "exposure":
                    lines.append(
                        f"E\t{eid}\t{ts}\t{ts}\t{units[row]}\tuser_id\t{experiment_id}"
                        f"\t{experiment_id}\t{variants[row]}\t0\n"
                    )
                    counts["exposures.v1"] += 1
                else:
                    lines.append(
                        f"M\t{eid}\t{ts}\t{ts}\t{units[row]}\tuser_id\t{m}\t{fmt_value(v)}\n"
                    )
                    counts["metrics.v1"] += 1
            text = "".join(lines)
            h.update(text.encode())
            f.write(text)
    return {"events": counts, "sha256": h.hexdigest()}
