"""The validation experiments (docs/VALIDATION.md, DESIGN.md §11).

Every simulated experiment is one call of :func:`validation.sim.run`, which
uses the simulator's generative model, the numpy twin of the SQL engine's suffstats and the
production stats code. A *cell* is a batch of runs with one configuration;
run ``i`` of a cell uses seed ``cell.seed0 + i``, so every number is
reproducible and independent of how runs are spread over processes.

Each ``check_*`` returns ``(summary, per-run records)``; :mod:`validation.__main__`
writes them to ``docs/results/validation/``.
"""

from __future__ import annotations

import math
import multiprocessing as mp
import os
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

import numpy as np

from analysis.results import Options, analyze
from analysis.stats.cuped import CovariateSums, fit
from analysis.stats.moments import mean_var
from analysis.stats.ratio import naive_proportion, ratio_estimate
from analysis.stats.srm import SRM_ALPHA
from simulator.config import Faults
from validation import sim
from validation import stats as vs

ALPHA = 0.05
Z = 1.959963984540054
METRICS = ("sessions", "revenue", "ctr")  # one mean, one heavy-tailed, one ratio metric
MEAN_METRICS = ("sessions", "revenue")


@dataclass(frozen=True)
class Cell:
    name: str
    users: int
    runs: int
    seed0: int
    days: int = 14
    pre_days: int = 14
    effect: float = 0.0  # relative, applied to the components in `components`
    components: tuple[str, ...] = ("sessions", "clicks")
    faults: Faults = Faults()
    all_days: bool = False  # every daily snapshot (peeking), else the last day only
    alt_mde: float | None = None  # also compute always-valid p-values with this τ

    def config(self, i: int):
        return sim.config(
            seed=self.seed0 + i,
            users=self.users,
            days=self.days,
            pre_days=self.pre_days,
            effects=dict.fromkeys(self.components, self.effect),
            faults=self.faults,
        )


# ---------------------------------------------------------------- execution


def _mem_available_gb() -> float:
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) / 1e6
    except OSError:
        pass
    return 8.0


def workers_for(cell: Cell, max_workers: int | None = None) -> int:
    """Processes for a cell: all cores but two, capped at 60% of available memory.

    Peak memory per process, measured with ``ru_maxrss``: 0.12 GB baseline plus
    ≈125 bytes per simulated user-day of history (0.80 GB for 200k users with
    14 + 14 days, 0.49 GB with 7 + 7), plus ≈100 bytes per unit-day for the
    per-day arrays when every snapshot is computed."""
    cpu = max_workers or max(1, (os.cpu_count() or 2) - 2)
    gb = 0.12 + cell.users * (cell.days + cell.pre_days) * 130e-9
    if cell.all_days:
        gb += cell.users * cell.days * 100e-9
    return max(1, min(cpu, int(0.6 * _mem_available_gb() / gb)))


def run_cells(cells: Iterable[Cell], max_workers: int | None = None, log=print) -> list[dict]:
    """Run every cell; returns per-run records (one per metric) in a fixed order."""
    out: list[dict] = []
    for cell in cells:
        n = workers_for(cell, max_workers)
        log(f"  {cell.name}: {cell.runs} runs x {cell.users:,} users, {cell.days} days ({n} procs)")
        tasks = [(cell, i) for i in range(cell.runs)]
        if n == 1:
            res = [_task(t) for t in tasks]
        else:
            with mp.get_context("fork").Pool(n, maxtasksperchild=200) as pool:
                res = pool.map(_task, tasks, chunksize=max(1, len(tasks) // (n * 8)))
        for recs in res:
            out += recs
    return out


def _task(arg: tuple[Cell, int]) -> list[dict]:
    cell, i = arg
    r = sim.run(cell.config(i), last_day_only=not cell.all_days)
    recs = _final_records(cell, i, r)
    if cell.all_days:
        _add_sequential(cell, r, recs)
    return recs


# ---------------------------------------------------------------- per-run records


def _final_records(cell: Cell, i: int, r: sim.Run) -> list[dict]:
    last = max(x["as_of_date"] for x in r.results)
    res = {
        x["metric"]: x for x in r.results if x["as_of_date"] == last and x["variant"] == "treatment"
    }
    ss = {(x["metric"], x["variant"]): x for x in r.suffstats if x["as_of_date"] == last}
    exposed = sum(r.exposed.values())
    out = []
    for m in METRICS:
        x, t = res[m], r.truth[m]
        rec = {
            "cell": cell.name,
            "run": i,
            "seed": cell.seed0 + i,
            "users": cell.users,
            "exposed": exposed,
            "effect": cell.effect,
            "metric": m,
            "n_c": x["control_n"],
            "n_t": x["n"],
            "true_rel": float(t["relative"]),
            "true_abs": float(t["absolute"]),
            "control_mean": x["control_mean"],
            "rel": x["rel_effect"],
            "rel_lo": x["rel_ci_low"],
            "rel_hi": x["rel_ci_high"],
            "abs": x["abs_effect"],
            "abs_lo": x["abs_ci_low"],
            "abs_hi": x["abs_ci_high"],
            "p": x["p_value"],
            "cuped_rel": x["cuped_rel_effect"],
            "cuped_rel_lo": x["cuped_rel_ci_low"],
            "cuped_rel_hi": x["cuped_rel_ci_high"],
            "cuped_p": x["cuped_p_value"],
            "var_red": x["variance_reduction"],
            "srm_p": x["srm_p_value"],
            "dropped": r.dropped_exposures,
        }
        c, tr = ss[(m, "control")], ss[(m, "treatment")]
        if m in MEAN_METRICS:
            # per-unit variances, raw and CUPED-adjusted (for sample sizes)
            g = {
                v: CovariateSums(
                    s["n"], s["sum_y"], s["sum_y2"], s["sum_x"], s["sum_x2"], s["sum_xy"]
                )
                for v, s in (("control", c), ("treatment", tr))
            }
            f = fit(g)
            rec.update(
                s2_c=mean_var(c["n"], c["sum_y"], c["sum_y2"]).var,
                s2_t=mean_var(tr["n"], tr["sum_y"], tr["sum_y2"]).var,
                s2_cuped_c=f.adjusted["control"].var,
                s2_cuped_t=f.adjusted["treatment"].var,
            )
        else:
            # delta-method per-unit variance n·Var(R̂), and the naive per-impression CI
            ec = ratio_estimate(
                c["n"], c["sum_y"], c["sum_y2"], c["sum_d"], c["sum_d2"], c["sum_yd"]
            )
            et = ratio_estimate(
                tr["n"], tr["sum_y"], tr["sum_y2"], tr["sum_d"], tr["sum_d2"], tr["sum_yd"]
            )
            pc, vc = naive_proportion(c["sum_y"], c["sum_d"])
            pt, vt = naive_proportion(tr["sum_y"], tr["sum_d"])
            se = math.sqrt(vc + vt)
            rec.update(
                s2_c=ec.var * ec.n,
                s2_t=et.var * et.n,
                naive_abs_lo=(pt - pc) - Z * se,
                naive_abs_hi=(pt - pc) + Z * se,
            )
        out.append(rec)
    return out


def _first(ps: list, alpha: float) -> int:
    """1-based index of the first look with p < alpha (≤ for always-valid), 0 if none."""
    for k, p in enumerate(ps, 1):
        if p is not None and p < alpha:
            return k
    return 0


def _add_sequential(cell: Cell, r: sim.Run, recs: list[dict]) -> None:
    """Per-run outcomes of daily peeking: first day each rule would have stopped."""
    alt = analyze(r.spec, r.suffstats, Options(mde_rel=cell.alt_mde)) if cell.alt_mde else None
    for rec in recs:
        m = rec["metric"]

        def series(rows, col, m=m):
            xs = sorted(
                (x for x in rows if x["metric"] == m and x["variant"] == "treatment"),
                key=lambda x: x["as_of_date"],
            )
            return [x[col] for x in xs]

        rec["looks"] = len(series(r.results, "p_value"))
        rec["stop_naive"] = _first(series(r.results, "p_value"), ALPHA)
        rec["stop_naive_cuped"] = _first(series(r.results, "cuped_p_value"), ALPHA)
        # always-valid: reject when p_t <= alpha (nextafter makes "<" act as "<=")
        a = math.nextafter(ALPHA, 1)
        rec["stop_msprt"] = _first(series(r.results, "always_valid_p"), a)
        rec["avp"] = series(r.results, "always_valid_p")[-1]
        if alt is not None:
            rec["stop_msprt_alt"] = _first(series(alt, "always_valid_p"), a)
            rec["avp_alt"] = series(alt, "always_valid_p")[-1]


# ---------------------------------------------------------------- the tests


@dataclass
class Plan:
    """Run counts and sizes. ``scale`` < 1 shrinks run counts for smoke tests."""

    scale: float = 1.0
    aa_runs: int = 2000
    aa_users: int = 10_000
    power_runs: int = 1000
    power_users: tuple[int, ...] = (5_000, 20_000, 80_000)
    power_effects: tuple[float, ...] = (0.01, 0.02, 0.05)
    n80_effect: float = 0.02
    n80_runs: int = 1000
    peek_runs: int = 2000
    peek_power_runs: int = 1000
    peek_users: int = 20_000
    peek_days: int = 28
    peek_effect: float = 0.05
    srm_runs: int = 300
    srm_users: int = 200_000
    srm_days: int = 7  # and a 7-day pre-period: SRM power depends on units, not days
    srm_levels: tuple[float, ...] = (0.005, 0.01, 0.02)
    seeds: dict = field(
        default_factory=lambda: {
            "aa": 1_000_000,
            "power": 2_000_000,
            "n80": 3_000_000,
            "peek": 4_000_000,
            "srm": 5_000_000,
        }
    )

    def n(self, runs: int) -> int:
        return max(4, int(round(runs * self.scale)))


def _rows(recs, **match) -> list[dict]:
    return [r for r in recs if all(r[k] == v for k, v in match.items())]


def _covers(r, lo, hi, truth="true_rel") -> bool:
    return r[lo] is not None and r[hi] is not None and r[lo] <= r[truth] <= r[hi]


def check_aa(plan: Plan, run: Callable) -> tuple[dict, list[dict]]:
    """§1: A/A false-positive rate and p-value uniformity, raw and CUPED."""
    cell = Cell("aa", plan.aa_users, plan.n(plan.aa_runs), plan.seeds["aa"])
    recs = run([cell])
    out = {"cell": _cell_desc(cell), "metrics": {}}
    from scipy import stats as sps

    for m in METRICS:
        rs = _rows(recs, metric=m)
        entry = {}
        for method, col in (("raw", "p"), ("cuped", "cuped_p")):
            ps = np.array([r[col] for r in rs if r[col] is not None])
            if ps.size == 0:
                continue
            fpr = vs.rate(ps < ALPHA)
            entry[method] = {
                "fpr": fpr.__dict__,
                "fpr_ci_contains_alpha": fpr.lo <= ALPHA <= fpr.hi,
                "ks_uniform_p": float(sps.kstest(ps, "uniform").pvalue),
                "runs": int(ps.size),
            }
        out["metrics"][m] = entry
    return out, recs


def check_power(plan: Plan, run: Callable) -> tuple[dict, list[dict]]:
    """§2/§3: coverage, bias and power across effects and sizes; naive vs delta for CTR."""
    cells = [
        Cell(
            f"power_u{u}_e{e:g}",
            u,
            plan.n(plan.power_runs),
            plan.seeds["power"] + 10_000 * k,
            effect=e,
        )
        for k, (u, e) in enumerate((u, e) for u in plan.power_users for e in plan.power_effects)
    ]
    recs = run(cells)
    table = []
    for cell in cells:
        for m in METRICS:
            rs = _rows(recs, cell=cell.name, metric=m)
            row = {
                "cell": cell.name,
                "users": cell.users,
                "effect": cell.effect,
                "metric": m,
                "runs": len(rs),
                "true_rel": float(np.mean([r["true_rel"] for r in rs])),
                "mean_exposed": float(np.mean([r["exposed"] for r in rs])),
            }
            for method, (est, lo, hi, p) in {
                "raw": ("rel", "rel_lo", "rel_hi", "p"),
                "cuped": ("cuped_rel", "cuped_rel_lo", "cuped_rel_hi", "cuped_p"),
            }.items():
                ok = [r for r in rs if r[est] is not None]
                if not ok:
                    continue
                row[method] = {
                    "coverage": vs.rate([_covers(r, lo, hi) for r in ok]).__dict__,
                    "bias": vs.mean_ci([r[est] - r["true_rel"] for r in ok]).__dict__,
                    "power": vs.rate([r[p] < ALPHA and r[est] > 0 for r in ok]).__dict__,
                    "ci_half_width": float(np.mean([(r[hi] - r[lo]) / 2 for r in ok])),
                }
                if m in MEAN_METRICS:
                    row[method]["bias_second_order"] = ratio_bias(ok, method)
            if m in MEAN_METRICS:
                row["var_red"] = vs.mean_ci([r["var_red"] for r in rs]).__dict__
            else:  # §3: naive per-impression CI vs delta method, absolute difference
                row["ratio"] = {
                    "delta_coverage": vs.rate(
                        [_covers(r, "abs_lo", "abs_hi", "true_abs") for r in rs]
                    ).__dict__,
                    "naive_coverage": vs.rate(
                        [_covers(r, "naive_abs_lo", "naive_abs_hi", "true_abs") for r in rs]
                    ).__dict__,
                    "naive_width_ratio": float(
                        np.mean(
                            [
                                (r["naive_abs_hi"] - r["naive_abs_lo"])
                                / (r["abs_hi"] - r["abs_lo"])
                                for r in rs
                            ]
                        )
                    ),
                }
            table.append(row)
    return {"cells": [_cell_desc(c) for c in cells], "table": table}, recs


def ratio_bias(rs: list[dict], method: str) -> float:
    """Predicted bias of the relative lift ``Ȳ_t/Ȳ_c − 1`` from the second-order
    Taylor term of ``1/Ȳ_c`` (independent arms):

        E[Ȳ_t/Ȳ_c] ≈ (μ_t/μ_c) (1 + Var(Ȳ_c)/μ_c²)  ⇒  bias ≈ (1 + δ) σ_c² / (n_c μ_c²)

    (e.g. Cochran, *Sampling Techniques* 3rd ed. §6.8, ratio-estimator bias).
    Averaged over runs with each run's own estimates; ``method`` picks the raw or
    the CUPED-adjusted control variance. It is O(1/n): visible for heavy-tailed
    revenue at small n, negligible elsewhere."""
    col = "s2_c" if method == "raw" else "s2_cuped_c"
    return float(
        np.mean([(1 + r["true_rel"]) * r[col] / (r["n_c"] * r["control_mean"] ** 2) for r in rs])
    )


def sample_sizes(power_recs: list[dict], users: int, effect: float) -> dict:
    """Units per arm for 80% power at relative ``effect`` from the measured per-unit
    variances (mean over the runs of one cell), without and with CUPED."""
    out = {}
    for m in METRICS:
        rs = _rows(power_recs, users=users, metric=m)
        rs = [r for r in rs if r["effect"] == effect]
        mu = float(np.mean([r["control_mean"] for r in rs]))
        exposed_share = float(np.mean([r["exposed"] for r in rs])) / users
        d = {"control_mean": mu, "exposed_share": exposed_share, "from_cell_users": users}
        s2c, s2t = (float(np.mean([r[k] for r in rs])) for k in ("s2_c", "s2_t"))
        d["n_per_arm_raw"] = vs.n_per_arm(s2c, s2t, effect * mu)
        if m in MEAN_METRICS:
            a, b = (float(np.mean([r[k] for r in rs])) for k in ("s2_cuped_c", "s2_cuped_t"))
            d["n_per_arm_cuped"] = vs.n_per_arm(a, b, effect * mu)
            d["ratio"] = d["n_per_arm_cuped"] / d["n_per_arm_raw"]
        out[m] = d
    return out


def check_n80(plan: Plan, run: Callable, power_recs: list[dict]) -> tuple[dict, list[dict]]:
    """§2 headline: sample size for 80% power on sessions, with vs without CUPED,
    then checked by simulating at exactly those sizes."""
    if plan.n80_effect not in plan.power_effects:
        raise ValueError("n80_effect must be one of power_effects (its variances are reused)")
    ref_users = max(plan.power_users)
    sizes = sample_sizes(power_recs, ref_users, plan.n80_effect)
    s = sizes["sessions"]
    users_raw = int(math.ceil(2 * s["n_per_arm_raw"] / s["exposed_share"]))
    users_cuped = int(math.ceil(2 * s["n_per_arm_cuped"] / s["exposed_share"]))
    cells = [
        Cell(
            "n80_raw",
            users_raw,
            plan.n(plan.n80_runs),
            plan.seeds["n80"],
            effect=plan.n80_effect,
            components=("sessions",),
        ),
        Cell(
            "n80_cuped",
            users_cuped,
            plan.n(plan.n80_runs),
            plan.seeds["n80"] + 10_000,
            effect=plan.n80_effect,
            components=("sessions",),
        ),
    ]
    recs = run(cells)
    raw = _rows(recs, cell="n80_raw", metric="sessions")
    cup = _rows(recs, cell="n80_cuped", metric="sessions")
    out = {
        "effect": plan.n80_effect,
        "sizes": sizes,
        "users_raw": users_raw,
        "users_cuped": users_cuped,
        "power_raw_at_users_raw": vs.rate([r["p"] < ALPHA and r["rel"] > 0 for r in raw]).__dict__,
        "power_cuped_at_users_cuped": vs.rate(
            [r["cuped_p"] < ALPHA and r["cuped_rel"] > 0 for r in cup]
        ).__dict__,
        "power_raw_at_users_cuped": vs.rate(
            [r["p"] < ALPHA and r["rel"] > 0 for r in cup]
        ).__dict__,
        "cells": [_cell_desc(c) for c in cells],
    }
    return out, recs


def check_peeking(plan: Plan, run: Callable) -> tuple[dict, list[dict]]:
    """§4: daily looks for 28 days; naive stopping vs mSPRT, A/A and with an effect."""
    alt = plan.peek_effect
    aa = Cell(
        "peek_aa",
        plan.peek_users,
        plan.n(plan.peek_runs),
        plan.seeds["peek"],
        days=plan.peek_days,
        all_days=True,
        alt_mde=alt,
    )
    eff = Cell(
        "peek_effect",
        plan.peek_users,
        plan.n(plan.peek_power_runs),
        plan.seeds["peek"] + 10_000,
        days=plan.peek_days,
        effect=plan.peek_effect,
        all_days=True,
        alt_mde=alt,
    )
    recs = run([aa, eff])
    out = {"cells": [_cell_desc(aa), _cell_desc(eff)], "alt_mde": alt, "aa": {}, "effect": {}}
    for m in METRICS:
        rs = _rows(recs, cell="peek_aa", metric=m)
        e = {
            "fixed_horizon_last_day": vs.rate([r["p"] < ALPHA for r in rs]).__dict__,
            "naive_peeking": vs.rate([r["stop_naive"] > 0 for r in rs]).__dict__,
            "msprt_peeking": vs.rate([r["stop_msprt"] > 0 for r in rs]).__dict__,
            "msprt_alt_peeking": vs.rate([r["stop_msprt_alt"] > 0 for r in rs]).__dict__,
        }
        if m in MEAN_METRICS:
            e["naive_cuped_peeking"] = vs.rate([r["stop_naive_cuped"] > 0 for r in rs]).__dict__
        out["aa"][m] = e
        rs = _rows(recs, cell="peek_effect", metric=m)
        stops = [r["stop_msprt"] for r in rs if r["stop_msprt"] > 0]
        stops_alt = [r["stop_msprt_alt"] for r in rs if r["stop_msprt_alt"] > 0]
        out["effect"][m] = {
            "true_rel": float(np.mean([r["true_rel"] for r in rs])),
            "fixed_horizon_power": vs.rate([r["p"] < ALPHA and r["rel"] > 0 for r in rs]).__dict__,
            "msprt_power": vs.rate([r["stop_msprt"] > 0 for r in rs]).__dict__,
            "msprt_alt_power": vs.rate([r["stop_msprt_alt"] > 0 for r in rs]).__dict__,
            "msprt_mean_stop_day": float(np.mean(stops)) if stops else None,
            "msprt_alt_mean_stop_day": float(np.mean(stops_alt)) if stops_alt else None,
        }
    return out, recs


def check_srm(plan: Plan, run: Callable, extra_no_fault: list[dict]) -> tuple[dict, list[dict]]:
    """§5: SRM detection per drop level and mode; false alarms; bias under SRM."""
    size = {"days": plan.srm_days, "pre_days": plan.srm_days}
    cells = [Cell("srm_none", plan.srm_users, plan.n(plan.srm_runs), plan.seeds["srm"], **size)]
    for k, lvl in enumerate(plan.srm_levels):
        for j, mode in enumerate(("uniform", "light_users")):
            cells.append(
                Cell(
                    f"srm_{mode}_{lvl:g}",
                    plan.srm_users,
                    plan.n(plan.srm_runs),
                    plan.seeds["srm"] + 10_000 * (1 + 2 * k + j),
                    faults=Faults(drop_treatment_exposures=lvl, drop_mode=mode),
                    **size,
                )
            )
    recs = run(cells)
    table = []
    for cell in cells:
        rs = _rows(recs, cell=cell.name, metric="sessions")
        lvl = cell.faults.drop_treatment_exposures
        exposed = float(np.mean([r["exposed"] for r in rs]))
        table.append(
            {
                "cell": cell.name,
                "mode": cell.faults.drop_mode if lvl else "none",
                "drop": lvl,
                "runs": len(rs),
                "mean_exposed": exposed,
                "mean_dropped": float(np.mean([r["dropped"] for r in rs])),
                "detection": vs.rate([r["srm_p"] < SRM_ALPHA for r in rs]).__dict__,
                "detection_theory": vs.srm_power(exposed, lvl) if lvl else SRM_ALPHA,
                "bias_raw": vs.mean_ci([r["rel"] - r["true_rel"] for r in rs]).__dict__,
                "bias_cuped": vs.mean_ci([r["cuped_rel"] - r["true_rel"] for r in rs]).__dict__,
                "fpr_raw": vs.rate([r["p"] < ALPHA for r in rs]).__dict__,
                "fpr_cuped": vs.rate([r["cuped_p"] < ALPHA for r in rs]).__dict__,
            }
        )
    no_fault = [
        r["srm_p"]
        for r in extra_no_fault + _rows(recs, cell="srm_none")
        if r["metric"] == "sessions"
    ]
    from scipy import stats as sps

    out = {
        "cells": [_cell_desc(c) for c in cells],
        "table": table,
        "false_alarm_pooled": vs.rate(np.array(no_fault) < SRM_ALPHA).__dict__,
        "false_alarm_pooled_ks_uniform_p": float(sps.kstest(no_fault, "uniform").pvalue),
        "srm_alpha": SRM_ALPHA,
    }
    return out, recs


def _cell_desc(c: Cell) -> dict:
    return {
        "name": c.name,
        "users": c.users,
        "runs": c.runs,
        "seeds": f"{c.seed0}..{c.seed0 + c.runs - 1}",
        "days": c.days,
        "pre_days": c.pre_days,
        "effect": c.effect,
        "components": list(c.components) if c.effect else [],
        "drop": c.faults.drop_treatment_exposures,
        "drop_mode": c.faults.drop_mode,
        "all_days": c.all_days,
    }
