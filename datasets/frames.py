"""Raw CSV -> one row per unit with the experiment's arm and outcomes.

Both the pandas reference (datasets/reference.py) and the adapters start
here, so they agree on which rows exist, which arm each is in and what each
outcome means. Nothing here is synthesized: only renaming.

Columns of every frame: ``unit_id``, ``variant`` and the outcome columns named
as the analysis metrics (analysis/metrics.py). Extra per-dataset columns:
Hillstrom ``history`` (the pre-period covariate), Criteo ``exposure``.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import xxhash

HILLSTROM_ARMS = {
    "No E-Mail": "no_email",
    "Mens E-Mail": "mens_email",
    "Womens E-Mail": "womens_email",
}


def hillstrom(path: Path) -> pd.DataFrame:
    raw = pd.read_csv(path)
    out = pd.DataFrame(
        {
            "unit_id": [f"hillstrom-{i:05d}" for i in range(len(raw))],
            "variant": raw["segment"].map(HILLSTROM_ARMS),
            "visit": raw["visit"].astype(np.int64),
            "conversion": raw["conversion"].astype(np.int64),
            "spend": raw["spend"].astype(np.float64),
            "history": raw["history"].astype(np.float64),
        }
    )
    if out["variant"].isna().any():
        raise ValueError(f"unknown Hillstrom segment: {set(raw['segment']) - set(HILLSTROM_ARMS)}")
    return out


def cookie_cats(path: Path) -> pd.DataFrame:
    raw = pd.read_csv(path)

    def as_int(s: pd.Series) -> pd.Series:
        if s.dtype == bool:
            return s.astype(np.int64)
        return s.astype(str).str.lower().map({"true": 1, "false": 0}).astype(np.int64)

    return pd.DataFrame(
        {
            "unit_id": "cookie_cats-" + raw["userid"].astype(str),
            "variant": raw["version"].astype(str),
            "active_d1": as_int(raw["retention_1"]),
            "active_d7": as_int(raw["retention_7"]),
            "gamerounds": raw["sum_gamerounds"].astype(np.float64),
        }
    )


def in_sample(unit_ids: pd.Series | list[str], share: float) -> np.ndarray:
    """Deterministic sample: xxHash64(unit_id) mod 10^6 < share · 10^6."""
    cut = int(round(share * 1_000_000))
    return np.fromiter(
        (xxhash.xxh64_intdigest(u.encode()) % 1_000_000 < cut for u in unit_ids),
        bool,
        len(unit_ids),
    )


def criteo(path: Path, sample: float | None = None) -> pd.DataFrame:
    """Criteo uplift v2.1; ``sample`` keeps a deterministic share of users."""
    cols = ["treatment", "conversion", "visit", "exposure"]
    raw = pd.read_csv(path, usecols=cols, dtype={c: np.int8 for c in cols}, engine="c")
    ids = pd.Series([f"criteo-{i:08d}" for i in range(len(raw))])
    keep = in_sample(ids, sample) if sample else np.ones(len(raw), bool)
    raw, ids = raw[keep], ids[keep]
    return pd.DataFrame(
        {
            "unit_id": ids.to_numpy(),
            "variant": np.where(raw["treatment"].to_numpy() == 1, "treatment", "control"),
            "visit": raw["visit"].to_numpy(np.int64),
            "conversion": raw["conversion"].to_numpy(np.int64),
            "exposure": raw["exposure"].to_numpy(np.int64),
        }
    ).reset_index(drop=True)


LOADERS = {"hillstrom": hillstrom, "cookie_cats": cookie_cats, "criteo_uplift": criteo}
