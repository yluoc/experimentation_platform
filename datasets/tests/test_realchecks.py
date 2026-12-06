"""datasets.realchecks helpers against closed forms and scipy."""

from __future__ import annotations

import gzip

import numpy as np
import pandas as pd
import pytest
from scipy import stats

from datasets import realchecks
from datasets.adapt import adapt
from datasets.catalog import FIXTURES


@pytest.mark.parametrize("k,n", [(0, 1000), (3, 1000), (50, 1000), (1000, 1000)])
def test_clopper_pearson_matches_scipy(k, n):
    lo, hi = realchecks.clopper_pearson(k, n)
    ci = stats.binomtest(k, n).proportion_ci(0.95, method="exact")
    assert (lo, hi) == pytest.approx((ci.low, ci.high), abs=1e-12)


def test_mean_cmp_is_welch():
    rng = np.random.default_rng(1)
    y = rng.exponential(2.0, 500)
    mask = rng.random(500) < 0.4
    r = realchecks.mean_cmp(y, mask)
    ref = stats.ttest_ind(y[mask], y[~mask], equal_var=False)
    assert r.p_value == pytest.approx(ref.pvalue, rel=1e-9)


def test_placebo_and_semisynthetic_on_fixture(tmp_path):
    src = adapt("hillstrom", raw=FIXTURES, out=tmp_path)
    with gzip.open(src / "units.csv.gz", "rt") as f:
        df = pd.read_csv(f)
    rng = np.random.default_rng(0)
    p = realchecks.placebo(
        df, "no_email", ["spend", "visit", "conversion_per_visit"], 50, rng, cuped_x="history"
    )
    assert set(p["fpr"]) == {"spend", "visit", "conversion_per_visit", "spend (CUPED)"}
    assert all(0 <= v["rate"] <= 1 and v["n"] == 50 for v in p["fpr"].values())
    s = realchecks.semisynthetic(df, 50, rng)
    assert s["true_relative_lift"] == pytest.approx(0.05)
    assert 0 <= s["coverage_raw"]["rate"] <= 1
