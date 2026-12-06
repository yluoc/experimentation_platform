"""Adapters on the checked-in fixtures: deterministic, faithful to the rows,
and timestamps where each adapter's docstring says they are."""

from __future__ import annotations

import datetime as dt
import gzip
from collections import Counter, defaultdict

import pandas as pd
import pytest

from datasets.adapt import adapt
from datasets.catalog import DATASETS, FIXTURES
from datasets.experiments import EXPERIMENTS

KEYS = ["hillstrom", "cookie_cats", "criteo_uplift"]


def us(t: dt.datetime) -> int:
    return int(t.timestamp() * 1_000_000)


def read_events(path):
    return [line.split("\t") for line in path.read_text().splitlines()]


@pytest.fixture(scope="module")
def adapted(tmp_path_factory):
    root = tmp_path_factory.mktemp("adapted")
    return {k: adapt(k, raw=FIXTURES, out=root) for k in KEYS}


@pytest.mark.parametrize("key", KEYS)
def test_deterministic(key, adapted, tmp_path):
    again = adapt(key, raw=FIXTURES, out=tmp_path)
    assert (again / "events.tsv").read_bytes() == (adapted[key] / "events.tsv").read_bytes()
    other = adapt(key, raw=FIXTURES, out=tmp_path / "s2", seed=7)
    assert (other / "events.tsv").read_bytes() != (adapted[key] / "events.tsv").read_bytes()


@pytest.mark.parametrize("key", KEYS)
def test_events_match_the_rows(key, adapted):
    x = EXPERIMENTS[key]
    ev = read_events(adapted[key] / "events.tsv")
    with gzip.open(adapted[key] / "units.csv.gz", "rt") as f:
        units = pd.read_csv(f)
    ids = [e[1] for e in ev]
    assert len(ids) == len(set(ids)), "event ids must be unique"
    ts = [int(e[2]) for e in ev]
    assert ts == sorted(ts), "events are written in event-time order"
    assert all(e[2] == e[3] for e in ev), "arrival = event time"

    exposures = [e for e in ev if e[0] == "E"]
    assert len(exposures) == len(units)
    arm = dict(zip(units["unit_id"], units["variant"], strict=True))
    assert all(arm[e[4]] == e[8] for e in exposures), "assignment comes from the dataset"
    assert all(e[6] == str(x.experiment_id) for e in exposures)

    # Per-unit sums of the metric events == the dataset's outcome columns
    # (history is the pre-period covariate, dated before the start).
    start = us(x.started_at)
    sums: dict[tuple[str, str], float] = defaultdict(float)
    for e in ev:
        if e[0] == "M" and int(e[2]) >= start:
            sums[(e[4], e[6])] += float(e[7])
    raw_metrics = {
        m for m in units.columns if m not in ("unit_id", "variant", "history", "exposure")
    }
    for m in raw_metrics:
        got = units["unit_id"].map(lambda u, m=m: sums.get((u, m), 0.0))
        assert got.to_numpy() == pytest.approx(units[m].to_numpy(float), abs=1e-9), m


def test_hillstrom_history_is_pre_period(adapted):
    x = EXPERIMENTS["hillstrom"]
    ev = read_events(adapted["hillstrom"] / "events.tsv")
    start, stop = us(x.started_at), us(x.stopped_at)
    pre = [e for e in ev if e[0] == "M" and int(e[2]) < start]
    with gzip.open(adapted["hillstrom"] / "units.csv.gz", "rt") as f:
        units = pd.read_csv(f)
    assert len(pre) == (units["history"] > 0).sum()
    assert all(e[6] == "spend" for e in pre)
    day = 86_400_000_000
    assert all(start - 8 * day <= int(e[2]) < start - 6 * day for e in pre)
    pre_ids = {e[1] for e in pre}
    assert all(start <= int(e[2]) < stop for e in ev if e[1] not in pre_ids)


def test_cookie_cats_timeline(adapted):
    ev = read_events(adapted["cookie_cats"] / "events.tsv")
    install = {e[4]: int(e[2]) for e in ev if e[0] == "E"}
    day = 86_400_000_000
    per_unit_days = Counter()
    for e in ev:
        if e[0] != "M":
            continue
        d = int(e[2]) - install[e[4]]
        if e[6] == "active_d1":
            assert day <= d < 2 * day
        elif e[6] == "active_d7":
            assert 7 * day <= d < 8 * day
        else:
            assert e[6] == "gamerounds" and 0 <= d < 14 * day
            per_unit_days[e[4]] += 1
    assert max(per_unit_days.values()) <= 14, "at most one gamerounds event per day"


def test_registry_has_intended_split(adapted):
    import json

    for key in KEYS:
        doc = json.loads((adapted[key] / "registry.json").read_text())
        (e,) = doc["experiments"]
        x = EXPERIMENTS[key]
        assert e["experiment_id"] == DATASETS[key].experiment_id == x.experiment_id
        w = {v["key"]: v["weight"] for v in e["variants"]}
        assert sum(w.values()) == pytest.approx(1.0)
        assert w == {a.key: (a.buckets[1] - a.buckets[0]) / 10_000 for a in x.arms}
    criteo = json.loads((adapted["criteo_uplift"] / "registry.json").read_text())["experiments"][0]
    # The v2.1 "Treatment Ratio: .85" (ailab.criteo.com), not v1's .846.
    assert {v["key"]: v["weight"] for v in criteo["variants"]} == {
        "control": 0.15,
        "treatment": 0.85,
    }
