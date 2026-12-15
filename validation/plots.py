"""PNG charts for docs/results/validation (matplotlib, Agg backend, no display needed)."""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

from validation import stats as vs  # noqa: E402
from validation.suite import ALPHA, METRICS  # noqa: E402

BLUE, ORANGE, GREY, RED, GREEN = "#2a6fdb", "#e07b00", "#888888", "#c0392b", "#2e8b57"
LABEL = {"sessions": "sessions (mean)", "revenue": "revenue (heavy-tailed)", "ctr": "CTR (ratio)"}


def _save(fig, path: Path) -> None:
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)


def aa(recs: list[dict], out: Path) -> list[str]:
    """p-value histograms and QQ plots against Uniform(0, 1), raw and CUPED."""
    cols = [("raw", "p"), ("CUPED", "cuped_p")]
    fig, axes = plt.subplots(len(METRICS), 2, figsize=(9, 8), sharex=True)
    fig2, axes2 = plt.subplots(1, len(METRICS), figsize=(12, 4))
    for i, m in enumerate(METRICS):
        rs = [r for r in recs if r["metric"] == m]
        for j, (name, col) in enumerate(cols):
            ax = axes[i, j]
            ps = np.array([r[col] for r in rs if r[col] is not None])
            if ps.size == 0:
                ax.text(0.5, 0.5, "no CUPED for ratio metrics (D25)", ha="center", va="center")
                ax.set_yticks([])
            else:
                ax.hist(ps, bins=20, range=(0, 1), color=BLUE if j == 0 else ORANGE, alpha=0.8)
                ax.axhline(ps.size / 20, color="black", lw=1, ls="--")
                fpr = vs.rate(ps < ALPHA)
                ax.set_title(f"{LABEL[m]}, {name}: FPR {fpr.fmt(3)}", fontsize=9)
            if i == len(METRICS) - 1:
                ax.set_xlabel("p-value")
        ax = axes2[i]
        x, lo, hi = vs.qq_band(len(rs))
        ax.fill_between(x, lo - x, hi - x, color=GREY, alpha=0.35, label="95% pointwise band")
        ax.axhline(0, color="black", lw=0.8)
        for name, col in cols:
            ps = np.sort([r[col] for r in rs if r[col] is not None])
            if ps.size:
                q = vs.qq_band(ps.size)[0]
                ax.plot(q, ps - q, lw=1.2, label=name)
        ax.set_title(LABEL[m], fontsize=10)
        ax.set_xlabel("Uniform(0,1) quantile")
        if i == 0:
            ax.set_ylabel("observed p − expected (detrended QQ)")
            ax.legend(fontsize=8)
    fig.suptitle(f"A/A p-values ({len(recs) // len(METRICS)} runs; dashed = uniform)", fontsize=11)
    _save(fig, out / "aa_pvalue_hist.png")
    fig2.suptitle("A/A p-values vs Uniform(0,1): detrended QQ plot", fontsize=11)
    _save(fig2, out / "aa_qq.png")
    return ["aa_pvalue_hist.png", "aa_qq.png"]


def power(summary: dict, out: Path) -> list[str]:
    """Coverage and power by users and effect, raw vs CUPED, per metric."""
    table = summary["table"]
    users = sorted({r["users"] for r in table})
    effects = sorted({r["effect"] for r in table})
    fig, axes = plt.subplots(2, len(METRICS), figsize=(13, 7))
    for i, m in enumerate(METRICS):
        ax = axes[0, i]
        k = 0
        ticks = []
        for u in users:
            for e in effects:
                row = next(
                    r for r in table if r["users"] == u and r["effect"] == e and r["metric"] == m
                )
                for off, method, color in ((-0.15, "raw", BLUE), (0.15, "cuped", ORANGE)):
                    if method not in row:
                        continue
                    c = row[method]["coverage"]
                    ax.errorbar(
                        k + off,
                        c["rate"],
                        yerr=[[c["rate"] - c["lo"]], [c["hi"] - c["rate"]]],
                        fmt="o",
                        color=color,
                        ms=4,
                        label=method if k == 0 else None,
                    )
                ticks.append(f"{u // 1000}k\n{e:.0%}")
                k += 1
        ax.axhline(0.95, color="black", lw=1, ls="--")
        ax.set_xticks(range(len(ticks)), ticks, fontsize=7)
        ax.set_ylim(0.9, 1.0)
        ax.set_title(f"{LABEL[m]}: 95% CI coverage", fontsize=10)
        if i == 0:
            ax.legend(fontsize=8)
            ax.set_ylabel("coverage (exact 95% CI)")
        ax = axes[1, i]
        for e, ls in zip(effects, ("-", "--", ":"), strict=False):
            for method, color in (("raw", BLUE), ("cuped", ORANGE)):
                rows = [
                    next(
                        r
                        for r in table
                        if r["users"] == u and r["effect"] == e and r["metric"] == m
                    )
                    for u in users
                ]
                if method not in rows[0]:
                    continue
                ax.plot(
                    users,
                    [r[method]["power"]["rate"] for r in rows],
                    ls=ls,
                    color=color,
                    marker="o",
                    ms=3,
                    label=f"{method} +{e:.0%}",
                )
        ax.axhline(0.8, color=GREY, lw=0.8)
        ax.set_xscale("log")
        ax.set_xticks(users, [f"{u // 1000}k" for u in users])
        ax.minorticks_off()
        ax.set_xlabel("simulated users (≈98% exposed, 14 days)")
        ax.set_title(f"{LABEL[m]}: power at α = 0.05", fontsize=10)
        ax.set_ylim(0, 1.02)
        if i == 0:
            ax.set_ylabel("power")
        ax.legend(fontsize=7)
    _save(fig, out / "power_coverage.png")
    return ["power_coverage.png"]


def ratio(summary: dict, out: Path) -> list[str]:
    rows = [r for r in summary["table"] if r["metric"] == "ctr"]
    fig, ax = plt.subplots(figsize=(8, 3.8))
    labels = [f"{r['users'] // 1000}k\n{r['effect']:.0%}" for r in rows]
    for off, key, color, name in (
        (-0.15, "delta_coverage", BLUE, "delta method (user-level)"),
        (0.15, "naive_coverage", RED, "naive per-impression"),
    ):
        c = [r["ratio"][key] for r in rows]
        ax.errorbar(
            np.arange(len(rows)) + off,
            [x["rate"] for x in c],
            yerr=[[x["rate"] - x["lo"] for x in c], [x["hi"] - x["rate"] for x in c]],
            fmt="o",
            color=color,
            ms=4,
            label=name,
        )
    ax.axhline(0.95, color="black", ls="--", lw=1)
    ax.set_xticks(range(len(rows)), labels, fontsize=7)
    ax.set_ylim(0, 1)
    ax.set_ylabel("coverage of the CTR difference")
    ax.set_title("CTR: 95% CI coverage, delta method vs naive per-impression test", fontsize=10)
    ax.legend(fontsize=8, loc="lower right")
    _save(fig, out / "ratio_coverage.png")
    return ["ratio_coverage.png"]


def peeking(recs: list[dict], summary: dict, out: Path) -> list[str]:
    """Cumulative share of A/A runs stopped by day, per rule; and power with an effect."""
    fig, axes = plt.subplots(1, len(METRICS), figsize=(13, 4), sharey=True)
    rules = [
        ("stop_naive", "naive t-test, stop at first p < 0.05", RED, "-"),
        ("stop_naive_cuped", "naive CUPED t-test", ORANGE, "-"),
        ("stop_msprt", "mSPRT, τ = 2% (default)", BLUE, "-"),
        ("stop_msprt_alt", f"mSPRT, τ = {summary['alt_mde']:.0%}", GREEN, "--"),
    ]
    for i, m in enumerate(METRICS):
        ax = axes[i]
        rs = [r for r in recs if r["cell"] == "peek_aa" and r["metric"] == m]
        days = rs[0]["looks"]
        d = np.arange(1, days + 1)
        for key, name, color, ls in rules:
            if key not in rs[0] or (key == "stop_naive_cuped" and m == "ctr"):
                continue
            s = np.array([r[key] for r in rs])
            ax.plot(d, [np.mean((s > 0) & (s <= k)) for k in d], color=color, ls=ls, label=name)
        ax.axhline(ALPHA, color="black", lw=1, ls=":")
        ax.set_title(f"{LABEL[m]} (A/A, {len(rs)} runs)", fontsize=10)
        ax.set_xlabel("day (one look per day)")
        if i == 0:
            ax.set_ylabel("false-positive rate so far")
            ax.legend(fontsize=7)
    _save(fig, out / "peeking_fpr.png")
    return ["peeking_fpr.png"]


def srm(summary: dict, out: Path) -> list[str]:
    table = summary["table"]
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    ax = axes[0]
    levels = sorted({r["drop"] for r in table})
    for mode, color, off in (("uniform", BLUE, -0.0006), ("light_users", ORANGE, 0.0006)):
        rows = [r for r in table if r["mode"] in (mode, "none")]
        rows.sort(key=lambda r: r["drop"])
        ax.errorbar(
            [r["drop"] + off for r in rows],
            [r["detection"]["rate"] for r in rows],
            yerr=[
                [r["detection"]["rate"] - r["detection"]["lo"] for r in rows],
                [r["detection"]["hi"] - r["detection"]["rate"] for r in rows],
            ],
            fmt="o",
            color=color,
            label=f"observed, drop mode {mode}",
        )
    xs = np.linspace(0, max(levels), 100)
    n = float(np.mean([r["mean_exposed"] for r in table]))
    ax.plot(xs, [vs.srm_power(n, x) for x in xs], color="black", lw=1, label="noncentral χ² theory")
    ax.set_xlabel("share of treatment exposures dropped")
    ax.set_ylabel("SRM flagged (p < 0.001)")
    ax.set_title(f"SRM detection, ≈{n / 1000:.0f}k exposed units per run", fontsize=10)
    ax.legend(fontsize=8)
    ax = axes[1]
    for mode, color, off in (("uniform", BLUE, -0.0006), ("light_users", ORANGE, 0.0006)):
        rows = sorted((r for r in table if r["mode"] in (mode, "none")), key=lambda r: r["drop"])
        for key, mk, ls in (("bias_raw", "o", "-"), ("bias_cuped", "s", "--")):
            b = [r[key] for r in rows]
            ax.errorbar(
                [r["drop"] + off for r in rows],
                [100 * x["mean"] for x in b],
                yerr=[
                    [100 * (x["mean"] - x["lo"]) for x in b],
                    [100 * (x["hi"] - x["mean"]) for x in b],
                ],
                fmt=mk,
                ls=ls,
                color=color,
                ms=4,
                label=f"{mode}, {'raw' if key == 'bias_raw' else 'CUPED'}",
            )
    ax.axhline(0, color="black", lw=0.8)
    ax.set_xlabel("share of treatment exposures dropped")
    ax.set_ylabel("mean estimate − truth, sessions (pp of lift)")
    ax.set_title("Bias of the sessions lift under SRM (A/A: truth = 0)", fontsize=10)
    ax.legend(fontsize=7)
    _save(fig, out / "srm.png")
    return ["srm.png"]
