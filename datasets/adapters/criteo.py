"""Criteo uplift v2.1 -> events.

The assignment is ``treatment`` (intent to treat: being eligible for ads), not
``exposure`` (whether an ad was actually shown). ``exposure`` stays a unit
attribute in the adapter's ``units.csv.gz``; the platform's analysis is ITT,
so its effect is the effect of *eligibility*, diluted by the treated users who
never saw an ad. A treated-on-treated estimate would need ``exposure`` and is
not computed by the platform (docs/datasets/criteo_uplift.md).

Synthesized timestamps (seeded; the dataset has none; its labels cover a
2-week test period):
- **exposure** = entering the test: uniform over the first 7 days.
- **visit** (value 1, when ``visit``): uniform in the 7 days after that.
- **conversion** (value 1, when ``conversion``): in the hour after the visit
  (or after a random point of the same 7 days if a row converted without a
  visit).
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from datasets.adapters.common import US_PER_DAY, US_PER_H, Events, rng_for, to_us
from datasets.experiments import EXPERIMENTS, SEED

KEY = "criteo_uplift"


def adapt(df: pd.DataFrame, seed: int = SEED) -> Events:
    x = EXPERIMENTS[KEY]
    t0 = to_us(x.started_at)
    n = len(df)
    rows = np.arange(n)
    r = rng_for(KEY, seed, "times")
    enter = t0 + r.integers(0, 7 * US_PER_DAY, n)
    visit_t = enter + r.integers(0, 7 * US_PER_DAY - US_PER_H, n)
    conv_t = visit_t + r.integers(0, US_PER_H, n)
    visit = df["visit"].to_numpy() > 0
    conv = df["conversion"].to_numpy() > 0
    return Events.concat(
        [
            Events.make(enter, rows, "exposure", "", np.zeros(n)),
            Events.make(visit_t[visit], rows[visit], "visit", "visit", np.ones(visit.sum())),
            Events.make(conv_t[conv], rows[conv], "conversion", "conversion", np.ones(conv.sum())),
        ]
    )
