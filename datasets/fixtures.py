"""Small checked-in fixtures for CI (``datasets/fixtures/<key>/<file>``).

    python -m datasets fixtures [--rows 1000]

They use the raw layout, so every command takes ``--raw datasets/fixtures``.

- **hillstrom**: a real sample (the Kaggle upload is Apache-2.0): the rows
  whose ``hillstrom-<row>`` id falls in a deterministic xxHash64 sample,
  written verbatim. Needs the downloaded file.
- **cookie_cats**, **criteo_uplift**: *synthetic* rows with the real schema
  and roughly the real base rates (the licenses do not clearly allow
  redistributing rows; datasets/README.md). Generated from a fixed seed; they
  carry no information about the real data.
"""

from __future__ import annotations

import argparse
import sys

import numpy as np
import pandas as pd

from datasets import frames
from datasets.catalog import DATASETS, FIXTURES, RAW_ROOT

SEED = 20261206


def hillstrom_sample(rows: int) -> pd.DataFrame:
    d = DATASETS["hillstrom"]
    raw = pd.read_csv(d.raw_path(RAW_ROOT), dtype=str, keep_default_na=False)
    ids = [f"hillstrom-{i:05d}" for i in range(len(raw))]
    return raw[frames.in_sample(ids, rows / len(raw))]


def cookie_cats_synthetic(rows: int, rng: np.random.Generator) -> pd.DataFrame:
    rounds = np.floor(np.exp(rng.normal(2.8, 1.5, rows))).astype(int)
    engaged = np.clip(np.log1p(rounds) / 6, 0, 1)
    r1 = rng.random(rows) < 0.15 + 0.6 * engaged
    r7 = rng.random(rows) < 0.02 + 0.35 * engaged
    return pd.DataFrame(
        {
            "userid": np.sort(rng.choice(10_000_000, rows, replace=False)),
            "version": np.where(rng.random(rows) < 0.5, "gate_30", "gate_40"),
            "sum_gamerounds": rounds,
            "retention_1": np.where(r1, "True", "False"),
            "retention_7": np.where(r7, "True", "False"),
        }
    )


def criteo_synthetic(rows: int, rng: np.random.Generator) -> pd.DataFrame:
    treat = (rng.random(rows) < 0.85).astype(int)
    visit = (rng.random(rows) < np.where(treat == 1, 0.049, 0.038)).astype(int)
    conv = visit * (rng.random(rows) < 0.06).astype(int)
    exposure = treat * (rng.random(rows) < np.where(visit == 1, 0.3, 0.025)).astype(int)
    feats = {f"f{i}": np.round(rng.normal(5, 3, rows), 6) for i in range(12)}
    return pd.DataFrame(
        {**feats, "treatment": treat, "conversion": conv, "visit": visit, "exposure": exposure}
    )


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m datasets fixtures")
    p.add_argument("--rows", type=int, default=1000)
    a = p.parse_args(argv)
    rng = np.random.default_rng(SEED)
    made = {
        "cookie_cats": cookie_cats_synthetic(a.rows, rng),
        "criteo_uplift": criteo_synthetic(a.rows, rng),
    }
    if DATASETS["hillstrom"].raw_path(RAW_ROOT).exists():
        made["hillstrom"] = hillstrom_sample(a.rows)
    else:
        print("hillstrom: raw file missing (make datasets); its fixture is left as is")
    for key, df in made.items():
        d = DATASETS[key]
        assert tuple(df.columns) == d.columns, key
        out = FIXTURES / key / d.file
        out.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(out, index=False, lineterminator="\n")
        print(f"{key}: {len(df)} rows ({d.fixture}) -> {out.relative_to(FIXTURES.parent.parent)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
