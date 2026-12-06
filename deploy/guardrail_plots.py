"""Charts for docs/results/guardrails (make guardrail-bench).

uv run python deploy/guardrail_plots.py docs/results/guardrails
"""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


def false_kills(out: Path) -> None:
    d = json.loads((out / "false_kill.json").read_text())
    rows = [
        (
            "Sequential (this job):\nmSPRT + Dirichlet SRM,\np99 / max rules",
            d["sequential_auto_kill"],
        ),
        ("Naive: cumulative z-test\np < 0.05 every minute", d["naive_cumulative_z_p05"]),
        ("Naive: same, and\neffect > +0.2 pp", d["naive_cumulative_z_p05_threshold"]),
        ("Naive: z-test on each\n1-minute window", d["naive_per_window_z_p05"]),
    ]
    fig, ax = plt.subplots(figsize=(8, 4))
    shares = [100 * r["share_of_experiments"] for _, r in rows]
    lo = [
        100 * r["share_of_experiments"] - 100 * r["CI95"][0] * d["hours_each"] / 24 for _, r in rows
    ]
    hi = [
        100 * r["CI95"][1] * d["hours_each"] / 24 - 100 * r["share_of_experiments"] for _, r in rows
    ]
    bars = ax.bar(
        range(len(rows)),
        shares,
        color=["#2a7f62", "#c0504d", "#d98c3f", "#8064a2"],
        yerr=[lo, hi],
        capsize=4,
    )
    for b, s in zip(bars, shares, strict=True):
        ax.text(b.get_x() + b.get_width() / 2, s + 3, f"{s:.1f}%", ha="center")
    ax.set_xticks(range(len(rows)), [r[0] for r in rows], fontsize=8)
    ax.set_ylabel("A/A experiments falsely killed (%)")
    ax.set_ylim(0, 115)
    ax.set_title(
        f"False kills in {d['experiments']} A/A experiments x {d['hours_each']} h, "
        "checked every minute"
    )
    fig.tight_layout()
    fig.savefig(out / "false_kills.png", dpi=120)


def ttk(out: Path) -> None:
    p = out / "ttk_trials.csv"
    if not p.exists():
        return
    rows = [r for r in csv.DictReader(p.open()) if r["total_ms"] not in ("", "NaN")]
    stages = [
        ("detect_ms", "fault → detection"),
        ("stop_api_ms", "detection → stop API returned"),
        ("publish_to_sdk_ms", "config published → SDK"),
        ("sdk_to_recovered_ms", "SDK → first request served control"),
    ]
    fig, ax = plt.subplots(figsize=(8, 3.5))
    data = [[float(r[k]) / 1000 for r in rows] for k, _ in stages] + [
        [float(r["total_ms"]) / 1000 for r in rows]
    ]
    ax.boxplot(data, orientation="horizontal", tick_labels=[s for _, s in stages] + ["total"])
    ax.set_xscale("log")
    ax.set_xlabel("seconds (log scale)")
    ax.set_title(f"Time to kill, {len(rows)} trials (1000 req/s, treatment errors 1% → 5%)")
    fig.tight_layout()
    fig.savefig(out / "time_to_kill.png", dpi=120)


if __name__ == "__main__":
    o = Path(sys.argv[1])
    false_kills(o)
    ttk(o)
    print(f"charts in {o}")
