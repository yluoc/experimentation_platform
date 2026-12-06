"""Adapt a dataset into the platform's events.

    python -m datasets adapt hillstrom [--sample 0.05] [--raw data/raw] [--out data/datasets]

Writes ``<out>/<name>/`` (name = key, or ``<key>-s<sample>``):

  events.tsv     emit lines in event-time order (input of `replay`)
  registry.json  the analysis registry (one imported experiment)
  units.csv.gz   one row per unit: unit_id, variant, outcomes (the pandas
                 reference reads this to use the same sample)
  meta.json      counts, seed, sample, input checksum, SHA-256 of events.tsv

Deterministic: the same input file, seed and sample give byte-identical files.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from datasets import frames
from datasets.adapters import ADAPTERS
from datasets.adapters.common import write_lines
from datasets.catalog import DATASETS, RAW_ROOT, REPO
from datasets.experiments import EXPERIMENTS, SEED

OUT_ROOT = REPO / "data" / "datasets"


def run_name(key: str, sample: float | None) -> str:
    return f"{key}-s{sample:g}" if sample else key


def load_frame(key: str, raw_path: Path, sample: float | None):
    if key == "criteo_uplift":
        return frames.criteo(raw_path, sample)
    df = frames.LOADERS[key](raw_path)
    if sample:
        df = df[frames.in_sample(df["unit_id"], sample)].reset_index(drop=True)
    return df


def adapt(
    key: str,
    raw: Path = RAW_ROOT,
    out: Path = OUT_ROOT,
    sample: float | None = None,
    seed: int = SEED,
    raw_path: Path | None = None,
) -> Path:
    d, x = DATASETS[key], EXPERIMENTS[key]
    src = raw_path or d.raw_path(raw)
    t = time.monotonic()
    df = load_frame(key, src, sample)
    ev = ADAPTERS[key](df, seed).sorted()
    dest = out / run_name(key, sample)
    dest.mkdir(parents=True, exist_ok=True)
    info = write_lines(
        dest / "events.tsv",
        ev,
        key,
        x.experiment_id,
        df["unit_id"].to_numpy(),
        df["variant"].to_numpy(),
    )
    df.to_csv(dest / "units.csv.gz", index=False, compression={"method": "gzip", "mtime": 0})
    (dest / "registry.json").write_text(
        json.dumps({"experiments": [x.registry_entry()]}, indent=2) + "\n"
    )
    meta = {
        "dataset": key,
        "input": str(src.name),
        "rows": len(df),
        "sample": sample,
        "seed": seed,
        "arms": {k: int(v) for k, v in df["variant"].value_counts().sort_index().items()},
        "first_event": int(ev.ts.min()),
        "last_event": int(ev.ts.max()),
        **info,
        "seconds": round(time.monotonic() - t, 1),
    }
    (dest / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")
    return dest


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m datasets adapt")
    p.add_argument("keys", nargs="+", choices=sorted(DATASETS))
    p.add_argument("--raw", type=Path, default=RAW_ROOT)
    p.add_argument("--out", type=Path, default=OUT_ROOT)
    p.add_argument(
        "--sample", type=float, help="deterministic share of units (xxHash64 of unit_id)"
    )
    p.add_argument("--seed", type=int, default=SEED)
    a = p.parse_args(argv)
    for k in a.keys:
        if not DATASETS[k].raw_path(a.raw).exists():
            print(f"{k}: {DATASETS[k].raw_path(a.raw)} missing; run `make datasets` (skipped)")
            continue
        dest = adapt(k, a.raw, a.out, a.sample, a.seed)
        m = json.loads((dest / "meta.json").read_text())
        print(f"{k}: {m['rows']} units, {m['events']} -> {dest} ({m['seconds']} s)")
    return 0
