"""summary.md: the validation summary table, built only from the saved JSON files."""

from __future__ import annotations

import json
from pathlib import Path


def _load(out: Path, name: str) -> dict | None:
    p = out / f"{name}.json"
    return json.loads(p.read_text()) if p.exists() else None


def _r(x: dict, d: int = 3) -> str:
    return f"{x['rate']:.{d}f} [{x['lo']:.{d}f}, {x['hi']:.{d}f}]"


def _pp(x: dict, d: int = 2) -> str:
    return f"{100 * x['mean']:+.{d}f} pp [{100 * x['lo']:+.{d}f}, {100 * x['hi']:+.{d}f}]"


def _ok(b: bool) -> str:
    return "pass" if b else "**FAIL**"


def summary_md(out: Path) -> str:
    lines = [
        "| # | Check | Result (95% CI) | Expected | Verdict |",
        "|---|---|---|---|---|",
    ]

    def row(n, check, result, expected, ok):
        lines.append(f"| {n} | {check} | {result} | {expected} | {ok} |")

    aa = _load(out, "aa")
    if aa:
        runs = aa["cell"]["runs"]
        for m, e in aa["metrics"].items():
            for method, v in e.items():
                row(
                    "1",
                    f"A/A false-positive rate, {m}, {method} ({runs} runs)",
                    _r(v["fpr"]),
                    "CI contains 0.05",
                    _ok(v["fpr_ci_contains_alpha"]),
                )
    pw = _load(out, "power")
    if pw:
        t = pw["table"]
        for method in ("raw", "cuped"):
            cells = [r for r in t if method in r]
            inside = sum(
                r[method]["coverage"]["lo"] <= 0.95 <= r[method]["coverage"]["hi"] for r in cells
            )
            k = sum(r[method]["coverage"]["k"] for r in cells)
            n = sum(r[method]["coverage"]["n"] for r in cells)
            rates = [r[method]["coverage"]["rate"] for r in cells]
            row(
                "2",
                f"95% CI coverage, {method}, {len(cells)} cells (pooled {n:,} runs)",
                f"pooled {k / n:.4f}; cells {min(rates):.3f}–{max(rates):.3f}; "
                f"{inside}/{len(cells)} cell CIs contain 0.95",
                "≈ 0.95",
                _ok(abs(k / n - 0.95) < 0.01),
            )
            zero = sum(r[method]["bias"]["lo"] <= 0 <= r[method]["bias"]["hi"] for r in cells)
            mean_cells = [r for r in cells if "bias_second_order" in r[method]]
            pred = sum(
                r[method]["bias"]["lo"] <= r[method]["bias_second_order"] <= r[method]["bias"]["hi"]
                for r in mean_cells
            )
            row(
                "2",
                f"bias of the relative lift, {method}",
                f"{zero}/{len(cells)} cell CIs contain 0; {pred}/{len(mean_cells)} mean-metric "
                "cell CIs contain the predicted O(1/n) ratio bias",
                "≈ 95% of cells",
                _ok(pred >= 0.85 * len(mean_cells) and zero >= 0.8 * len(cells)),
            )
        big = max(r["users"] for r in t)
        for m in ("sessions", "revenue"):
            vr = [r["var_red"]["mean"] for r in t if r["metric"] == m and r["users"] == big]
            row(
                "2",
                f"CUPED variance reduction, {m} ({big:,} users)",
                f"{100 * min(vr):.1f}–{100 * max(vr):.1f}%",
                "measured",
                "—",
            )
    n80 = _load(out, "n80")
    if n80:
        s = n80["sizes"]["sessions"]
        row(
            "2",
            f"users for 80% power, sessions +{n80['effect']:.0%}",
            f"raw {n80['users_raw']:,}; CUPED {n80['users_cuped']:,} "
            f"({100 * (1 - s['ratio']):.0f}% fewer)",
            "measured",
            "—",
        )
        row(
            "2",
            "simulated power at those sizes (raw; CUPED)",
            f"{_r(n80['power_raw_at_users_raw'])}; {_r(n80['power_cuped_at_users_cuped'])}",
            "≈ 0.80",
            _ok(
                all(
                    abs(n80[k]["rate"] - 0.8) < 0.04
                    for k in ("power_raw_at_users_raw", "power_cuped_at_users_cuped")
                )
            ),
        )
    if pw:
        ctr = [r for r in pw["table"] if r["metric"] == "ctr"]
        k = sum(r["ratio"]["delta_coverage"]["k"] for r in ctr)
        kn = sum(r["ratio"]["naive_coverage"]["k"] for r in ctr)
        n = sum(r["ratio"]["delta_coverage"]["n"] for r in ctr)
        w = sum(r["ratio"]["naive_width_ratio"] for r in ctr) / len(ctr)
        row(
            "3",
            f"CTR CI coverage: delta method vs naive per-impression ({n:,} runs)",
            f"delta {k / n:.4f}; naive {kn / n:.4f} (naive CI {w:.2f}× as wide)",
            "delta ≈ 0.95; naive under-covers",
            _ok(abs(k / n - 0.95) < 0.01 and kn / n < 0.9),
        )
    pk = _load(out, "peeking")
    if pk:
        runs = pk["cells"][0]["runs"]
        looks = pk["cells"][0]["days"]
        for m, e in pk["aa"].items():
            row(
                "4",
                f"A/A, {looks} daily looks, {m}: naive stop-at-first-p<0.05 ({runs} runs)",
                _r(e["naive_peeking"]),
                "inflated above 0.05",
                _ok(e["naive_peeking"]["lo"] > 0.05),
            )
            row(
                "4",
                f"same runs, mSPRT always-valid p ≤ 0.05, {m}",
                f"{_r(e['msprt_peeking'])} (τ 2%); {_r(e['msprt_alt_peeking'])} "
                f"(τ {pk['alt_mde']:.0%})",
                "≤ 0.05",
                _ok(e["msprt_peeking"]["lo"] <= 0.05 and e["msprt_alt_peeking"]["lo"] <= 0.05),
            )
        for m in ("sessions", "ctr"):
            e = pk["effect"][m]
            row(
                "4",
                f"power, {m} +{e['true_rel']:.0%}, {looks} looks: fixed horizon vs mSPRT",
                f"fixed {_r(e['fixed_horizon_power'])}; mSPRT τ 2% {_r(e['msprt_power'])}; "
                f"τ {pk['alt_mde']:.0%} {_r(e['msprt_alt_power'])}",
                "mSPRT costs power",
                "—",
            )
    srm = _load(out, "srm")
    if srm:
        for r in srm["table"]:
            if r["drop"] == 0:
                continue
            row(
                "5",
                f"SRM detection, drop {r['drop']:.1%} ({r['mode']}), "
                f"≈{r['mean_exposed'] / 1000:.0f}k units",
                f"{_r(r['detection'])} (theory {r['detection_theory']:.3f})",
                "matches noncentral χ²",
                _ok(r["detection"]["lo"] <= r["detection_theory"] <= r["detection"]["hi"]),
            )
        fa = srm["false_alarm_pooled"]
        row(
            "5",
            f"SRM false alarms, no fault (all {fa['n']:,} fault-free runs)",
            _r(fa, 4),
            "≈ 0.001",
            _ok(fa["lo"] <= 0.001 <= fa["hi"]),
        )
        for r in srm["table"]:
            if r["drop"] == max(x["drop"] for x in srm["table"]):
                row(
                    "5",
                    f"bias of sessions lift under SRM, drop {r['drop']:.0%} ({r['mode']})",
                    f"raw {_pp(r['bias_raw'])}; CUPED {_pp(r['bias_cuped'])}",
                    "biased when the drop depends on the user",
                    "—",
                )
    e2e = _load(out, "e2e")
    if e2e:
        row(
            "6",
            "Kafka → sink → SQL engine vs fast path, same seed "
            f"({e2e['suffstats']['rows']:,} suffstats rows)",
            f"counts identical; max relative difference: suffstats "
            f"{e2e['suffstats']['max_rel_diff']:.1e}, results {e2e['results']['max_rel_diff']:.1e}",
            "≤ 1e-9",
            _ok(e2e["ok"]),
        )
    meta = _load(out, "run_meta")
    foot = []
    if meta:
        foot.append(
            f"Runtime of `{meta['command']}`: {meta['seconds_total']:.0f} s "
            f"({', '.join(f'{k} {v:.0f} s' for k, v in meta['seconds'].items())})."
        )
    if e2e:
        foot.append(
            f"End-to-end check ({e2e['command']}): analysis and comparison {e2e['seconds']:.0f} s, "
            "after the Kafka replay by deploy/simulate-e2e.sh."
        )
    return "\n".join(lines) + "\n\n" + "\n".join(foot) + "\n"
