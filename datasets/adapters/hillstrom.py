"""Hillstrom (MineThatData e-mail test) -> events.

Synthesized timestamps (seeded; the dataset has none):
- **exposure** = the e-mail send: day 0, uniform over the first 6 hours. Every
  customer, mailed or not, is exposed then (the control's "no e-mail" is
  decided at the same moment).
- **visit** (value 1, when ``visit`` = 1): uniform in the 14 days after the send,
  minus one hour so the conversion fits.
- **conversion** (value 1) and **spend** (the dollar amount, when > 0): the
  same moment, uniform in the hour after the visit (or after a random point
  of the window if a row converted without a visit).
- **pre-period spend**: ``history`` (dollars spent in the past year) as one
  ``spend`` event at day −7 ± 12 h, inside the analysis pre-period
  ([start − 14 d, start)), so CUPED uses it as the spend covariate.

Visit, conversion and spend are the dataset's own values; only their times
are made up. The 14-day window is the one the dataset describes.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from datasets.adapters.common import US_PER_DAY, US_PER_H, Events, rng_for, to_us
from datasets.experiments import EXPERIMENTS, SEED

KEY = "hillstrom"


def adapt(df: pd.DataFrame, seed: int = SEED) -> Events:
    x = EXPERIMENTS[KEY]
    t0 = to_us(x.started_at)
    n = len(df)
    rows = np.arange(n)
    r = rng_for(KEY, seed, "times")
    send = t0 + r.integers(0, 6 * US_PER_H, n)
    window = 14 * US_PER_DAY - US_PER_H
    visit_t = send + r.integers(0, window, n)
    conv_t = visit_t + r.integers(0, US_PER_H, n)  # after the visit (or a random point)
    pre_t = t0 - 7 * US_PER_DAY + r.integers(-12 * US_PER_H, 12 * US_PER_H, n)

    visit = df["visit"].to_numpy() > 0
    conv = df["conversion"].to_numpy() > 0
    spend = df["spend"].to_numpy()
    paid = spend > 0
    hist = df["history"].to_numpy()
    has_hist = hist > 0
    return Events.concat(
        [
            Events.make(send, rows, "exposure", "", np.zeros(n)),
            Events.make(visit_t[visit], rows[visit], "visit", "visit", np.ones(visit.sum())),
            Events.make(conv_t[conv], rows[conv], "conversion", "conversion", np.ones(conv.sum())),
            Events.make(conv_t[paid], rows[paid], "spend", "spend", spend[paid]),
            Events.make(pre_t[has_hist], rows[has_hist], "spend_pre", "spend", hist[has_hist]),
        ]
    )
