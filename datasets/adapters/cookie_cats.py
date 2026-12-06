"""Cookie Cats -> events.

Synthesized timestamps (seeded; the dataset has none):
- **exposure** = install: uniform over the first 7 days. The gate version is
  assigned at install, so that is when the player is in the experiment.
- **active_d1** (value 1, when ``retention_1``): during day 1 after install
  ([+24 h, +48 h)); **active_d7** (value 1, when ``retention_7``): during day 7
  ([+168 h, +192 h)). Absent when false; the analysis zero-fills.
- **gamerounds**: ``sum_gamerounds`` split across days 0–13 after install by a
  uniform multinomial draw, one event per day with rounds, at a random time
  in that day. The per-unit sum over the 14 days equals the dataset's value.

There is no pre-period data, so CUPED is not applicable to this experiment
(the analysis reports no variance reduction rather than a fake one).
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from datasets.adapters.common import US_PER_DAY, Events, rng_for, to_us
from datasets.experiments import EXPERIMENTS, SEED

KEY = "cookie_cats"
DAYS = 14


def adapt(df: pd.DataFrame, seed: int = SEED) -> Events:
    x = EXPERIMENTS[KEY]
    t0 = to_us(x.started_at)
    n = len(df)
    rows = np.arange(n)
    r = rng_for(KEY, seed, "times")
    install = t0 + r.integers(0, 7 * US_PER_DAY, n)
    d1 = df["active_d1"].to_numpy() > 0
    d7 = df["active_d7"].to_numpy() > 0
    t_d1 = install + US_PER_DAY + r.integers(0, US_PER_DAY, n)
    t_d7 = install + 7 * US_PER_DAY + r.integers(0, US_PER_DAY, n)

    # Rounds per day: multinomial(total, uniform over 14 days), row by row.
    total = df["gamerounds"].to_numpy().astype(np.int64)
    rr = rng_for(KEY, seed, "rounds")
    per_day = rr.multinomial(total, np.full(DAYS, 1 / DAYS))  # (n, 14)
    unit_idx, day = np.nonzero(per_day)
    t_rounds = install[unit_idx] + day * US_PER_DAY + rr.integers(0, US_PER_DAY, len(day))
    assert (per_day.sum(axis=1) == total).all()
    return Events.concat(
        [
            Events.make(install, rows, "exposure", "", np.zeros(n)),
            Events.make(t_d1[d1], rows[d1], "active_d1", "active_d1", np.ones(d1.sum())),
            Events.make(t_d7[d7], rows[d7], "active_d7", "active_d7", np.ones(d7.sum())),
            Events.make(
                t_rounds, unit_idx, "gamerounds", "gamerounds", per_day[unit_idx, day], k=day
            ),
        ]
    )
