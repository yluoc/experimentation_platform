"""One simulation run: users -> assignment (Go SDK) -> events -> faults -> output.

`simulate()` is pure given (config, seed) and returns everything in memory;
`write_events()` streams the events as the line format `sink/cmd/emit` reads.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import IO

import numpy as np

from simulator import assign as assign_mod
from simulator.config import METRICS, SimConfig
from simulator.model import (
    US_PER_DAY,
    Factors,
    MetricEvents,
    Users,
    draw_metrics,
    draw_sessions,
    draw_users,
    resolve_factors,
    rngs,
    true_effects,
    unit_factors,
)

EXPOSURE_TOPIC = "exposures.v1"
METRIC_TOPIC = "metrics.v1"
INGEST_JITTER_US = 2_000_000  # normal events reach Kafka within 0-2 s
DUPLICATE_DELAY_US = 60_000_000  # a duplicate arrives up to 60 s after the original


@dataclass
class Exposures:
    user: np.ndarray
    exp: np.ndarray  # index into ids
    variant: np.ndarray  # variant code
    t: np.ndarray  # days


@dataclass
class EventTable:
    """All events of one topic, after fault injection, in arrival order."""

    user: np.ndarray
    ts_us: np.ndarray
    arrival_us: np.ndarray
    id_hi: np.ndarray
    id_lo: np.ndarray
    # exposures: exp index, variant code; metrics: metric code, value
    a: np.ndarray
    b: np.ndarray


@dataclass
class SimResult:
    cfg: SimConfig
    ids: list[assign_mod.ExperimentIds]
    snapshot: dict
    users: Users
    codes: np.ndarray  # (n_exp, n_users) variant codes, -1 = not in experiment
    exposures: EventTable
    metrics: EventTable
    ground_truth: dict
    factors: Factors

    def unit_id(self, i: int) -> str:
        return unit_id(i)


def unit_id(i: int) -> str:
    return f"u{i:08d}"


def first_exposures(cfg: SimConfig, u: Users, codes: np.ndarray) -> Exposures:
    users, exps, variants, ts = [], [], [], []
    for k in range(codes.shape[0]):
        idx = np.flatnonzero((codes[k] >= 0) & u.exposed)
        users.append(idx)
        exps.append(np.full(len(idx), k, np.int16))
        variants.append(codes[k, idx])
        ts.append(u.t0[idx])
    return Exposures(*(np.concatenate(x) for x in (users, exps, variants, ts)))


def to_us(cfg: SimConfig, days: np.ndarray) -> np.ndarray:
    return cfg.start_us + np.round(days * US_PER_DAY).astype(np.int64)


def _ids(rng, n):
    return rng.integers(0, 2**63, n, dtype=np.int64), rng.integers(0, 2**63, n, dtype=np.int64)


def inject_faults(cfg: SimConfig, ids, u: Users, ex: Exposures, rng_x, rng_drop):
    """Cross-variant exposures, then dropped treatment exposures."""
    f = cfg.faults
    gt = {x.key: {"cross_variant_units": 0, "dropped_exposures": 0} for x in ids}
    if f.cross_variant_units > 0:
        pick = rng_x.random(len(ex.user)) < f.cross_variant_units
        sel = np.flatnonzero(pick)
        n_var = np.array([len(ids[k].variant_keys) for k in ex.exp[sel]])
        # a different variant, uniformly among the others
        other = (ex.variant[sel] + 1 + (rng_x.random(len(sel)) * (n_var - 1)).astype(int)) % n_var
        t_extra = ex.t[sel] + rng_x.random(len(sel)) * (cfg.days - ex.t[sel])
        for k in ex.exp[sel]:
            gt[ids[k].key]["cross_variant_units"] += 1
        ex = Exposures(
            user=np.concatenate([ex.user, ex.user[sel]]),
            exp=np.concatenate([ex.exp, ex.exp[sel]]),
            variant=np.concatenate([ex.variant, other.astype(ex.variant.dtype)]),
            t=np.concatenate([ex.t, t_extra]),
        )
    # P(drop) per experiment: its own override, else the global rate.
    by_key = {e.key: e.drop_treatment_exposures for e in cfg.experiments}
    rate = np.array(
        [f.drop_treatment_exposures if by_key[x.key] is None else by_key[x.key] for x in ids]
    )
    if (rate > 0).any():
        control = np.array([x.control for x in ids])[ex.exp]
        treat = ex.variant != control
        p = rate[ex.exp]
        if f.drop_mode == "light_users" and treat.any():
            # Normalised over all treatment exposures (one rate: the mean is that rate).
            w = 1.0 / u.lam[ex.user]
            p = np.minimum(p * w / w[treat].mean(), 1.0)
        drop = treat & (rng_drop.random(len(ex.user)) < p)
        for k in ex.exp[drop]:
            gt[ids[k].key]["dropped_exposures"] += 1
        keep = ~drop
        ex = Exposures(ex.user[keep], ex.exp[keep], ex.variant[keep], ex.t[keep])
    return ex, gt


def deliver(cfg: SimConfig, user, t, a, b, rng_ids, rng_dup, rng_late, rng_jit):
    """Assign event IDs and arrival times; inject duplicates and late delivery."""
    f = cfg.faults
    n = len(user)
    ts_us = to_us(cfg, t)
    hi, lo = _ids(rng_ids, n)
    arrival = ts_us + rng_jit.integers(0, INGEST_JITTER_US, n)
    dup = rng_dup.random(n) < f.duplicate_rate if f.duplicate_rate > 0 else np.zeros(n, bool)
    d = np.flatnonzero(dup)
    user, ts_us, a, b, hi, lo = (np.concatenate([x, x[d]]) for x in (user, ts_us, a, b, hi, lo))
    arrival = np.concatenate(
        [arrival, arrival[d] + rng_dup.integers(0, DUPLICATE_DELAY_US, len(d))]
    )
    lateness_us = int(cfg.lateness_hours * 3600 * 1_000_000)
    late = (
        rng_late.random(len(user)) < f.late_rate if f.late_rate > 0 else np.zeros(len(user), bool)
    )
    arrival = np.where(late, ts_us + rng_late.integers(0, 2 * lateness_us + 1, len(user)), arrival)
    # Outage: events arriving inside the window are lost (after duplicates and
    # delays, so a late copy can survive an outage its original fell into).
    lost = np.zeros(len(user), bool)
    window = f.outage_window_us()
    if window is not None:
        lost = (arrival >= window[0]) & (arrival < window[1])
        keep = ~lost
        user, ts_us, a, b, hi, lo, arrival, late = (
            x[keep] for x in (user, ts_us, a, b, hi, lo, arrival, late)
        )
        # a pair is still a duplicate in the output only if both copies survived
        dup_kept = int((keep[d] & keep[n:]).sum())
    else:
        dup_kept = len(d)
    order = np.argsort(arrival, kind="stable")
    table = EventTable(
        user[order], ts_us[order], arrival[order], hi[order], lo[order], a[order], b[order]
    )
    stats = {
        "events": int(len(user)),
        "duplicates": dup_kept,
        "late_delayed": int(late.sum()),
        "lost_in_outage": int(lost.sum()),
        # exactly the sink's rule: ingest - event > lateness  -> late/
        "late_beyond_window": int(((arrival - ts_us) > lateness_us).sum()),
    }
    return table, stats


def simulate(cfg: SimConfig, workdir: Path) -> SimResult:
    """Run the model. workdir receives snapshot.json (needed by the Go CLI)."""
    workdir.mkdir(parents=True, exist_ok=True)
    (r_users, r_sess, r_metrics, r_x, r_drop, r_eid, r_mid, r_dup, r_late, r_jit) = rngs(
        cfg.seed, 10
    )
    u = draw_users(cfg, r_users)
    snapshot, ids = assign_mod.build_snapshot(cfg)
    codes = assign_mod.assign(snapshot, ids, [unit_id(i) for i in range(u.n)], workdir)
    factors = resolve_factors(cfg, ids, u, codes)

    all_users = np.arange(u.n)
    # Component factors per user after exposure (product over exposed experiments).
    exp_codes = np.where(u.exposed[None, :], codes, -1)
    uf = unit_factors(factors, exp_codes, all_users)
    sessions = draw_sessions(cfg, u, uf["sessions"], r_sess)
    mev: MetricEvents = draw_metrics(cfg, u, sessions, uf, r_metrics)

    ex0 = first_exposures(cfg, u, codes)
    ex, fault_gt = inject_faults(cfg, ids, u, ex0, r_x, r_drop)

    exp_table, exp_stats = deliver(
        cfg,
        ex.user,
        ex.t,
        ex.exp.astype(np.int64),
        ex.variant.astype(np.int64),
        r_eid,
        r_dup,
        r_late,
        r_jit,
    )
    met_table, met_stats = deliver(
        cfg, mev.user, mev.t, mev.metric.astype(np.int64), mev.value, r_mid, r_dup, r_late, r_jit
    )

    gt = ground_truth(cfg, ids, u, codes, factors, ex0, fault_gt, exp_stats, met_stats, mev)
    return SimResult(cfg, ids, snapshot, u, codes, exp_table, met_table, gt, factors)


def ground_truth(cfg, ids, u, codes, factors, ex0, fault_gt, exp_stats, met_stats, mev) -> dict:
    effects = true_effects(cfg, ids, u, codes, factors)
    experiments = []
    for k, x in enumerate(ids):
        sel = ex0.exp == k
        counts = np.bincount(ex0.variant[sel], minlength=len(x.variant_keys))
        e = cfg.experiments[k]
        experiments.append(
            {
                "key": x.key,
                "experiment_id": x.experiment_id,
                "layer_id": x.layer_id,
                "layer": e.layer,
                "control": x.variant_keys[x.control],
                "weights": {v.key: v.weight for v in e.variants},
                "exposed_units": {v: int(c) for v, c in zip(x.variant_keys, counts, strict=True)},
                "component_factors": {
                    v: {m: float(factors.factor[k][m][j]) for m in METRICS}
                    for j, v in enumerate(x.variant_keys)
                },
                "true_effects": effects[k],
                **fault_gt[x.key],
            }
        )
    metric_counts = np.bincount(mev.metric, minlength=len(METRICS))
    return {
        "generator": "simulator (python -m simulator)",
        "seed": cfg.seed,
        "config": cfg.to_json(),
        "window": {
            "pre_period_start": _iso(cfg.start_us - cfg.pre_days * US_PER_DAY),
            "experiment_start": _iso(cfg.start_us),
            "analysis_end": _iso(cfg.start_us + cfg.days * US_PER_DAY),
        },
        "users": cfg.users,
        "exposed_users_any_experiment": int(
            np.any((codes >= 0) & u.exposed[None, :], axis=0).sum()
        ),
        "experiments": experiments,
        "metric_events_before_faults": {
            m: int(c) for m, c in zip(METRICS, metric_counts, strict=True)
        },
        "delivery": {EXPOSURE_TOPIC: exp_stats, METRIC_TOPIC: met_stats},
        "lateness_hours": cfg.lateness_hours,
        "notes": [
            "true_effects are exact expectations over the experiment's exposed units "
            "(before fault injection), computed from the simulated latents; "
            "see simulator/model.py.",
            "Unit-level metrics are sums over [first exposure, analysis_end); "
            "ratios are ratios of sums.",
            "late_beyond_window counts events with ingest_ts - ts > lateness: "
            "the sink writes them under late/.",
        ],
    }


def slice_arrivals(res: SimResult, lo_us: int | None, hi_us: int | None) -> SimResult:
    """Only the events arriving in ``[lo_us, hi_us)`` (None = unbounded).

    Used to deliver one run in two passes (phase 5 late-event test): the first
    pass is what the sink had written by a time T, the second what arrived
    after T. Ground truth stays that of the whole run.
    """

    def cut(t: EventTable) -> EventTable:
        m = np.ones(len(t.user), bool)
        if lo_us is not None:
            m &= t.arrival_us >= lo_us
        if hi_us is not None:
            m &= t.arrival_us < hi_us
        return EventTable(*(getattr(t, f.name)[m] for f in dataclasses.fields(t)))

    return dataclasses.replace(res, exposures=cut(res.exposures), metrics=cut(res.metrics))


def registry(cfg: SimConfig, snapshot: dict) -> dict:
    """The experiment registry the analysis reads (analysis/spec.py).

    This is what the admin API holds for these experiments: ids, variants and
    split weights (from the snapshot the SDK evaluated), start and stop times,
    and the analysis settings from the config. It carries no ground truth.
    """
    start = cfg.start_us
    exps = []
    by_key = {e.key: e for e in cfg.experiments}
    for layer in snapshot["layers"]:
        for e in layer["experiments"]:
            entry = {
                "experiment_id": int(e["id"]),
                "key": e["key"],
                "unit_type": e["unitType"],
                "started_at": _iso(start),
                "stopped_at": _iso(start + cfg.days * 86_400_000_000),
                "variants": [
                    {
                        "key": v["key"],
                        "weight": (v["split"]["end"] - v["split"]["start"]) / 10_000,
                        "is_control": bool(v.get("isControl", False)),
                    }
                    for v in e["variants"]
                ],
            }
            if cfg.pre_days > 0:
                entry["pre_days"] = cfg.pre_days
            entry.update(by_key[e["key"]].analysis)
            exps.append(entry)
    exps.sort(key=lambda x: x["experiment_id"])
    return {"config_version": cfg.config_version, "experiments": exps}


def _iso(us: int) -> str:
    import datetime as dt

    return dt.datetime.fromtimestamp(us / 1e6, dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _uuids(hi: np.ndarray, lo: np.ndarray) -> list[str]:
    """Format 128 random bits as UUIDv4 strings."""
    hi = (hi & ~np.int64(0xF000)) | np.int64(0x4000)
    lo_u = (lo.astype(np.uint64) & np.uint64(0x3FFF_FFFF_FFFF_FFFF)) | np.uint64(
        0x8000_0000_0000_0000
    )
    out = []
    for h, low in zip(hi.tolist(), lo_u.tolist(), strict=True):
        hs = f"{h:016x}"
        ls = f"{low:016x}"
        out.append(f"{hs[:8]}-{hs[8:12]}-{hs[12:]}-{ls[:4]}-{ls[4:]}")
    return out


def _exposure_lines(res: SimResult, idx: np.ndarray) -> list[str]:
    e = res.exposures
    ver = res.cfg.config_version
    meta = [(x.experiment_id, x.layer_id, x.variant_keys) for x in res.ids]
    out = []
    for eid, ts, arr, u, k, v in zip(
        _uuids(e.id_hi[idx], e.id_lo[idx]),
        e.ts_us[idx].tolist(),
        e.arrival_us[idx].tolist(),
        e.user[idx].tolist(),
        e.a[idx].tolist(),
        e.b[idx].tolist(),
        strict=True,
    ):
        exp_id, layer_id, vkeys = meta[k]
        out.append(
            f"E\t{eid}\t{ts}\t{arr}\t{unit_id(u)}\tuser_id\t{exp_id}\t{layer_id}\t{vkeys[v]}\t{ver}\n"
        )
    return out


def _metric_lines(res: SimResult, idx: np.ndarray) -> list[str]:
    m = res.metrics
    return [
        f"M\t{eid}\t{ts}\t{arr}\t{unit_id(u)}\tuser_id\t{METRICS[c]}\t{val!r}\n"
        for eid, ts, arr, u, c, val in zip(
            _uuids(m.id_hi[idx], m.id_lo[idx]),
            m.ts_us[idx].tolist(),
            m.arrival_us[idx].tolist(),
            m.user[idx].tolist(),
            m.a[idx].tolist(),
            m.b[idx].astype(np.float64).tolist(),
            strict=True,
        )
    ]


def write_events(res: SimResult, out: IO[str], chunk: int = 100_000) -> dict[str, int]:
    """Write every event in global arrival order as emit's tab-separated lines."""
    e, m = res.exposures, res.metrics
    n_e = len(e.user)
    order = np.argsort(np.concatenate([e.arrival_us, m.arrival_us]), kind="stable")
    for start in range(0, len(order), chunk):
        sl = order[start : start + chunk]
        is_e = sl < n_e
        lines: list[str] = [""] * len(sl)
        for p, line in zip(
            np.flatnonzero(is_e).tolist(), _exposure_lines(res, sl[is_e]), strict=True
        ):
            lines[p] = line
        for p, line in zip(
            np.flatnonzero(~is_e).tolist(), _metric_lines(res, sl[~is_e] - n_e), strict=True
        ):
            lines[p] = line
        out.write("".join(lines))
    return {EXPOSURE_TOPIC: n_e, METRIC_TOPIC: len(m.user)}


def digest(res: SimResult) -> str:
    """SHA-256 over the full event stream and ground truth (determinism checks)."""
    import io

    buf = io.StringIO()
    write_events(res, buf)
    h = hashlib.sha256(buf.getvalue().encode())
    h.update(json.dumps(res.ground_truth, sort_keys=True).encode())
    return h.hexdigest()
