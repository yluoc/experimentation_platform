"""One simulated experiment, in memory, through the real model and the real stats code.

    simulator.model (users, sessions, metric events, exact ground truth)
      -> simulator.simulate.inject_faults (dropped / cross-variant exposures)
      -> validation.fastpath.suffstats (numpy twin of the SQL engine's suffstats)
      -> analysis.results.analyze (the production stats code)

What is skipped, and why it does not change the statistics:

- **Assignment** is a seeded categorical draw with the configured weights
  instead of the Go SDK's xxHash bucketing. The SDK path is validated in
  phase 1 (uniformity and golden vectors) and costs a subprocess per run.
- **Delivery** (event IDs, duplicates, lateness, Parquet) is skipped. The
  pipeline removes duplicates exactly (D24), and ``fastpath`` equals the SQL engine on
  the same events (validation/tests/test_fastpath.py, docs/RESULTS.md §1.6).

The experiment has one layer with full allocation, so every user is eligible;
"users" below is the number of simulated users, of whom about 90% are exposed
within 14 days.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

import numpy as np

from analysis import spec as spec_mod
from analysis.metrics import RAW_METRICS
from analysis.results import Options, analyze
from simulator import config as config_mod
from simulator.assign import ExperimentIds
from simulator.config import METRICS, Behavior, Effect, Experiment, Faults, SimConfig, Variant
from simulator.model import (
    draw_metrics,
    draw_sessions,
    draw_users,
    resolve_factors,
    rngs,
    true_effects,
    unit_factors,
)
from simulator.simulate import first_exposures, inject_faults, to_us
from validation import fastpath

EXPERIMENT_ID = 100
START = dt.datetime(2026, 3, 2, tzinfo=dt.UTC)


def config(
    seed: int,
    users: int,
    days: int = 14,
    pre_days: int = 14,
    effects: dict[str, float] | None = None,
    faults: Faults | None = None,
    weights: tuple[float, float] = (0.5, 0.5),
) -> SimConfig:
    """A one-experiment config: control vs treatment, relative ``effects`` per component."""
    eff = {"treatment": {m: Effect(v) for m, v in (effects or {}).items() if v}}
    cfg = SimConfig(
        seed=seed,
        users=users,
        start=START,
        days=days,
        pre_days=pre_days,
        experiments=(
            Experiment(
                key="exp",
                layer="l",
                variants=(
                    Variant("control", weights[0], True),
                    Variant("treatment", weights[1]),
                ),
                effects=eff,
            ),
        ),
        behavior=Behavior(),
        faults=faults or Faults(),
    )
    config_mod.validate(cfg)
    return cfg


def spec_for(cfg: SimConfig) -> spec_mod.ExperimentSpec:
    e = cfg.experiments[0]
    return spec_mod.ExperimentSpec(
        experiment_id=EXPERIMENT_ID,
        key=e.key,
        unit_type="user_id",
        started_at=cfg.start,
        stopped_at=cfg.start + dt.timedelta(days=cfg.days),
        variants=tuple(spec_mod.VariantSpec(v.key, v.weight, v.is_control) for v in e.variants),
        primary_metric="sessions",
        guardrails=("latency_per_session",),
        pre_days=cfg.pre_days,
    )


@dataclass
class Run:
    cfg: SimConfig
    spec: spec_mod.ExperimentSpec
    suffstats: list[dict]
    results: list[dict]
    truth: dict  # metric -> {"relative", "absolute", ...} for the treatment variant
    exposed: dict[str, int]  # true exposed units per variant (before faults)
    dropped_exposures: int


# The fastpath reads the simulator's metric codes: they must be a prefix of RAW_METRICS.
assert RAW_METRICS[: len(METRICS)] == METRICS


def run(cfg: SimConfig, opts: Options | None = None, last_day_only: bool = False) -> Run:
    """Simulate and analyse one experiment. ``last_day_only`` skips the earlier
    snapshots (faster; the always-valid p-value then has a single look)."""
    r_users, r_sess, r_metrics, r_x, r_drop, r_assign = rngs(cfg.seed, 6)
    u = draw_users(cfg, r_users)
    e = cfg.experiments[0]
    ids = [
        ExperimentIds(
            key=e.key,
            experiment_id=EXPERIMENT_ID,
            layer_id=1,
            variant_keys=tuple(v.key for v in e.variants),
            control=next(j for j, v in enumerate(e.variants) if v.is_control),
        )
    ]
    w = np.array([v.weight for v in e.variants])
    codes = r_assign.choice(len(w), size=u.n, p=w / w.sum()).astype(np.int8)[None, :]
    factors = resolve_factors(cfg, ids, u, codes)
    uf = unit_factors(factors, np.where(u.exposed[None, :], codes, -1), np.arange(u.n))
    sessions = draw_sessions(cfg, u, uf["sessions"], r_sess)
    mev = draw_metrics(cfg, u, sessions, uf, r_metrics)
    del sessions
    ex0 = first_exposures(cfg, u, codes)
    ex, fault_gt = inject_faults(cfg, ids, u, ex0, r_x, r_drop)

    vkeys = np.array(ids[0].variant_keys)
    exposures = fastpath.Exposures(
        unit=ex.user.astype(np.int64),
        experiment_id=np.full(len(ex.user), EXPERIMENT_ID, dtype=np.int64),
        variant=vkeys[ex.variant],
        ts_us=to_us(cfg, ex.t),
    )
    metrics = fastpath.Metrics(
        unit=mev.user.astype(np.int64, copy=False),
        metric=mev.metric,  # int8 codes, same order as RAW_METRICS
        value=mev.value,
        ts_us=to_us(cfg, mev.t),
    )
    del mev  # the arrays live on in `metrics`; mev.t is no longer needed
    spec = spec_for(cfg)
    last = spec.as_of_dates(dt.date.max)[-1]
    rows = fastpath.suffstats([spec], exposures, metrics, last, last_only=last_day_only)
    results = analyze(spec, rows, opts or Options())
    truth = true_effects(cfg, ids, u, codes, factors)[0]["treatment"]
    counts = np.bincount(ex0.variant, minlength=len(vkeys))
    return Run(
        cfg=cfg,
        spec=spec,
        suffstats=rows,
        results=results,
        truth=truth,
        exposed={k: int(c) for k, c in zip(vkeys, counts, strict=True)},
        dropped_exposures=fault_gt[e.key]["dropped_exposures"],
    )
