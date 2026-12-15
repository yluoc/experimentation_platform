"""Sufficient statistics in numpy: the same numbers as the SQL engine, without Parquet.

The validation suite needs thousands of simulated experiments, so it cannot
push each one through Kafka and the SQL engine. This module computes what
``analysis.sqlengine`` computes (same rows, same semantics; it also emits the
metrics no experiment needs, which the SQL engine skips, D76), from
event arrays held in memory:

1. exposures: per (experiment, unit) the first exposure ``t0`` in
   ``[start, end)`` and its variant (ties broken by variant key), and
   ``t_conflict``, the first exposure in another variant;
2. post-exposure sums of each raw metric over ``[t0, end_d)`` for every as-of
   day ``d``, by UTC day of the event and a running sum;
3. the pre-period covariate over ``[start − pre_days, start)`` and ``has_pre``;
4. per (experiment, variant, as-of day) over the units not excluded on that
   day: ``n``, ``n_no_pre``, ``n_multi_variant`` and the ``sum_*`` columns of
   the suffstats rows (``analysis/sql/04_suffstats.sql``).

Only the summation order differs from the SQL engine, so the sums agree to float
rounding (≈1e-15 relative). ``validation/tests/test_fastpath.py`` checks that
on Parquet written by the sink's writer, and ``python -m validation e2e``
checks it on a run through Kafka and the sink (docs/VALIDATION.md §6).

:func:`events_from_sim` turns a full simulator run, including its delivery
faults, into the arrays the analysis would read: events the sink would have
sent to ``late/`` are dropped, and duplicate ``event_id``s are removed.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

import numpy as np

from analysis.metrics import METRICS, RATIO_PAIRS, RAW_METRICS
from analysis.spec import ExperimentSpec

US_PER_DAY = 86_400 * 1_000_000
NO_CONFLICT = np.iinfo(np.int64).max
SUM_COLS = ("sum_y", "sum_y2", "sum_x", "sum_x2", "sum_xy", "sum_d", "sum_d2", "sum_yd")
RAW_INDEX = {m: i for i, m in enumerate(RAW_METRICS)}


@dataclass
class Exposures:
    unit: np.ndarray  # int64 unit index
    experiment_id: np.ndarray  # int64
    variant: np.ndarray  # str (variant key)
    ts_us: np.ndarray  # int64 microseconds since the epoch


@dataclass
class Metrics:
    unit: np.ndarray  # int64 unit index
    metric: np.ndarray  # int code into RAW_METRICS
    value: np.ndarray  # float64
    ts_us: np.ndarray  # int64


def _us(t: dt.datetime) -> int:
    return int(t.timestamp()) * 1_000_000 + t.microsecond


def _epoch_day(d: dt.date) -> int:
    return (d - dt.date(1970, 1, 1)).days


def suffstats(
    specs: list[ExperimentSpec],
    ex: Exposures,
    met: Metrics,
    run_date: dt.date,
    last_only: bool = False,
) -> list[dict]:
    """``SUFFSTATS_SCHEMA`` rows for every experiment and as-of day up to ``run_date``
    (only the last as-of day with ``last_only``)."""
    rows: list[dict] = []
    for s in specs:
        dates = s.as_of_dates(run_date)
        if dates:
            rows += _experiment(s, dates, ex, met, last_only)
    rows.sort(key=lambda r: (r["experiment_id"], r["variant"], r["as_of_date"]))
    return rows


def _experiment(s: ExperimentSpec, dates: list[dt.date], ex: Exposures, met: Metrics, last_only):
    start_us, pre_us = _us(s.started_at), _us(s.pre_start)
    day_end = np.array([_us(s.end(d)) for d in dates], dtype=np.int64)
    end_us = int(day_end[-1])
    vkeys = sorted(v.key for v in s.variants)  # sorted: ties go to the smallest key
    nd = len(dates)

    # 1. Exposure table.
    sel = (
        (ex.experiment_id == s.experiment_id)
        & np.isin(ex.variant, vkeys)
        & (ex.ts_us >= start_us)
        & (ex.ts_us < end_us)
    )
    unit, ts = ex.unit[sel], ex.ts_us[sel]
    vcode = np.searchsorted(vkeys, ex.variant[sel])
    order = np.lexsort((vcode, ts, unit))
    unit, ts, vcode = unit[order], ts[order], vcode[order]
    units, first = np.unique(unit, return_index=True)
    nu = len(units)
    if nu == 0:
        return []
    t0, var = ts[first], vcode[first]
    grp = np.repeat(np.arange(nu), np.diff(np.append(first, len(unit))))
    other = vcode != var[grp]
    t_conflict = np.full(nu, NO_CONFLICT, dtype=np.int64)
    np.minimum.at(t_conflict, grp[other], ts[other])
    first_day = t0 // US_PER_DAY - _epoch_day(dates[0])

    # 2./3. Unit-level metrics. pos maps a unit index to its row (or -1).
    pos = np.full(max(int(units.max()), int(met.unit.max(initial=0))) + 1, -1, dtype=np.int64)
    pos[units] = np.arange(nu)
    p = pos[met.unit]
    k = len(RAW_METRICS)
    known = (p >= 0) & (met.metric >= 0) & (met.metric < k)
    if known.all():  # the usual case: avoid copying every event array
        pm, mm, vm, tm = p, met.metric.astype(np.int64), met.value, met.ts_us
    else:
        pm, mm, vm, tm = (
            p[known],
            met.metric[known].astype(np.int64),
            met.value[known],
            met.ts_us[known],
        )
    del known

    post = (tm >= t0[pm]) & (tm < end_us)
    days = np.arange(nd)
    if last_only:  # one snapshot: no per-day array (memory for large runs)
        days, day_end, dates = days[-1:], day_end[-1:], dates[-1:]
        d_idx = np.zeros(int(post.sum()), dtype=np.int64)
    else:
        d_idx = tm[post] // US_PER_DAY - _epoch_day(dates[0])
    nd_out = len(days)
    flat = (pm[post] * nd_out + d_idx) * k + mm[post]
    y = np.bincount(flat, weights=vm[post], minlength=nu * nd_out * k).reshape(nu, nd_out, k)
    y = np.cumsum(y, axis=1)

    pre = (tm >= pre_us) & (tm < start_us)
    x = np.bincount(pm[pre] * k + mm[pre], weights=vm[pre], minlength=nu * k).reshape(nu, k)
    has_pre = np.bincount(pm[pre], minlength=nu) > 0

    # 4. Aggregate per variant and as-of day.
    active = first_day[None, :] <= days[:, None]  # (nd, nu): in the snapshot grid
    excluded = active & (t_conflict[None, :] < day_end[:, None])
    included = active & ~excluded
    by_v = {v.key: v for v in s.variants}
    out = []
    del p, pm, mm, vm, tm, post
    for c, key in enumerate(vkeys):
        if key not in by_v:
            continue
        in_v = var == c
        w = (included & in_v[None, :]).astype(np.float64)  # (nd, nu)
        n = w.sum(axis=1).astype(np.int64)
        n_excl = (excluded & in_v[None, :]).sum(axis=1)
        n_no_pre = (w * ~has_pre[None, :]).sum(axis=1).astype(np.int64)
        sy = np.einsum("du,udm->dm", w, y)
        syy = np.einsum("du,udm->dm", w, y * y)
        sx = w @ x
        sxx = w @ (x * x)
        sxy = np.einsum("du,udm,um->dm", w, y, x)
        syd = {
            (a, b): np.einsum("du,ud->d", w, y[:, :, RAW_INDEX[a]] * y[:, :, RAW_INDEX[b]])
            for a, b in RATIO_PAIRS
        }
        for i, as_of in enumerate(dates):
            if n[i] == 0 and n_excl[i] == 0:
                continue  # the SQL engine produces no row for an empty (variant, day)
            base = {
                "experiment_id": s.experiment_id,
                "variant": key,
                "as_of_date": as_of,
                "n": int(n[i]),
                "n_multi_variant": int(n_excl[i]),
                "n_no_pre": int(n_no_pre[i]),
            }
            for m in METRICS.values():
                row = dict(base, metric=m.name, kind=m.kind)
                row.update(dict.fromkeys(SUM_COLS, None))
                if n[i] > 0:
                    j = RAW_INDEX[m.numerator]
                    row.update(sum_y=float(sy[i, j]), sum_y2=float(syy[i, j]))
                    if m.kind == "mean":
                        row.update(
                            sum_x=float(sx[i, j]), sum_x2=float(sxx[i, j]), sum_xy=float(sxy[i, j])
                        )
                    else:
                        d = RAW_INDEX[m.denominator]
                        row.update(
                            sum_d=float(sy[i, d]),
                            sum_d2=float(syy[i, d]),
                            sum_yd=float(syd[(m.numerator, m.denominator)][i]),
                        )
                out.append(row)
    return out


def events_from_sim(res) -> tuple[Exposures, Metrics]:
    """What the analysis reads from a simulator run (``simulator.simulate.SimResult``).

    Applies the sink's late rule (``ingest − ts > lateness`` goes to ``late/``,
    which analysis never reads) and then removes duplicate ``event_id``s, as
    ``analysis/sql/01_events.sql`` does. Copies of one event carry the
    same payload, so which copy is kept does not matter here.
    """
    lateness = int(res.cfg.lateness_hours * 3600 * 1_000_000)

    def keep(t):
        ok = (t.arrival_us - t.ts_us) <= lateness
        idx = np.flatnonzero(ok)
        _, first = np.unique(
            np.stack([t.id_hi[idx], t.id_lo[idx]], axis=1), axis=0, return_index=True
        )
        return idx[np.sort(first)]

    e, m = res.exposures, res.metrics
    ie, im = keep(e), keep(m)
    exp_ids = np.array([x.experiment_id for x in res.ids], dtype=np.int64)
    vkeys = [np.array(x.variant_keys) for x in res.ids]
    exp_idx = e.a[ie]
    variant = np.empty(len(ie), dtype=object)
    for k, keys in enumerate(vkeys):
        sel = exp_idx == k
        variant[sel] = keys[e.b[ie][sel]]
    return (
        Exposures(e.user[ie], exp_ids[exp_idx], variant.astype(str), e.ts_us[ie]),
        Metrics(m.user[im], m.a[im], m.b[im].astype(np.float64), m.ts_us[im]),
    )
