"""Compare analysis results with the simulator's ground truth.

    uv run python -m analysis.report --results data/runs/fast/results \\
        --ground-truth data/runs/fast/ground_truth.json --date 2026-11-29

For the last as-of day of every experiment, prints per (variant, metric):
the true relative effect, the raw and CUPED estimates with their 95% CIs,
whether each CI covers the truth, the error in standard errors, and the CUPED
variance reduction. Exits non-zero if any |z| exceeds --max-z (a gross
error, not a statistical miss: at |z| > 5 the chance is < 1e-6 per row).
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path

from analysis.jobs import spark as spark_mod
from analysis.store import run_dir

GT_METRICS = {  # analysis metric -> ground-truth key
    "sessions": "sessions",
    "impressions": "impressions",
    "clicks": "clicks",
    "revenue": "revenue",
    "latency_ms": "latency_ms",
    "ctr": "ctr",
    "latency_per_session": "latency_per_session",
}


def load_results(results_root: Path, date) -> list[dict]:
    spark = spark_mod.session(shuffle_partitions=1)
    path = run_dir(results_root, date) / "results.parquet"
    return [r.asDict() for r in spark.read.parquet(str(path)).collect()]


def compare_rows(results: list[dict], gt: dict) -> list[dict]:
    out = []
    by_id = {e["experiment_id"]: e for e in gt["experiments"]}
    for exp_id in sorted({r["experiment_id"] for r in results}):
        rs = [r for r in results if r["experiment_id"] == exp_id]
        last = max(r["as_of_date"] for r in rs)
        truth = by_id[exp_id]["true_effects"]
        for r in sorted(rs, key=lambda r: (r["variant"], r["metric"])):
            if r["as_of_date"] != last or r["is_control"] or r["variant"] not in truth:
                continue
            t = truth[r["variant"]][GT_METRICS[r["metric"]]]
            row = {
                "experiment": r["experiment_key"],
                "variant": r["variant"],
                "metric": r["metric"],
                "as_of": str(last),
                "n_t": r["n"],
                "n_c": r["control_n"],
                "true_rel": t["relative"],
                "rel": r["rel_effect"],
                "rel_lo": r["rel_ci_low"],
                "rel_hi": r["rel_ci_high"],
                "cuped_rel": r["cuped_rel_effect"],
                "cuped_lo": r["cuped_rel_ci_low"],
                "cuped_hi": r["cuped_rel_ci_high"],
                "vr": r["variance_reduction"],
                "srm_p": r["srm_p_value"],
                "n_multi": r["n_multi_variant"],
            }
            for pre, lo, hi, est in (
                ("", "rel_lo", "rel_hi", "rel"),
                ("cuped_", "cuped_lo", "cuped_hi", "cuped_rel"),
            ):
                if row[est] is None:
                    row[pre + "covers"] = None
                    row[pre + "z"] = None
                    continue
                se = (row[hi] - row[lo]) / (2 * 1.959963984540054)
                row[pre + "covers"] = row[lo] <= t["relative"] <= row[hi]
                row[pre + "z"] = (row[est] - t["relative"]) / se if se > 0 else math.nan
            out.append(row)
    return out


def _pct(x, digits=2):
    return "      -" if x is None else f"{100 * x:+.{digits}f}%"


def format_table(rows: list[dict]) -> str:
    lines = []
    hdr = (
        f"{'experiment':<16} {'variant':<9} {'metric':<20} {'n_t':>6} {'n_c':>6} "
        f"{'true':>8} {'raw est':>8} {'raw 95% CI':>19} {'z':>5} {'cov':>3}  "
        f"{'cuped':>8} {'cuped 95% CI':>19} {'z':>5} {'cov':>3} {'var.red':>7}"
    )
    lines.append(hdr)
    for r in rows:

        def ci(lo, hi):
            return "-" if lo is None else f"[{_pct(lo)}, {_pct(hi)}]"

        def z(v):
            return "    -" if v is None else f"{v:+5.2f}"

        def cov(v):
            return "  -" if v is None else (" ok" if v else " NO")

        vr = "" if r["vr"] is None else f"{100 * r['vr']:6.1f}%"
        lines.append(
            f"{r['experiment']:<16} {r['variant']:<9} {r['metric']:<20} "
            f"{r['n_t']:>6} {r['n_c']:>6} "
            f"{_pct(r['true_rel']):>8} {_pct(r['rel']):>8} {ci(r['rel_lo'], r['rel_hi']):>19} "
            f"{z(r['z'])} {cov(r['covers'])}  {_pct(r['cuped_rel']):>8} "
            f"{ci(r['cuped_lo'], r['cuped_hi']):>19} {z(r['cuped_z'])} {cov(r['cuped_covers'])} "
            f"{vr:>7}"
        )
    raw = [r for r in rows if r["covers"] is not None]
    cup = [r for r in rows if r["cuped_covers"] is not None]
    lines.append("")
    lines.append(f"raw CIs covering the true effect:   {sum(r['covers'] for r in raw)}/{len(raw)}")
    lines.append(
        f"CUPED CIs covering the true effect: {sum(r['cuped_covers'] for r in cup)}/{len(cup)}"
    )
    vrs = sorted(r["vr"] for r in rows if r["vr"] is not None)
    if vrs:
        lines.append(
            f"CUPED variance reduction: min {100 * vrs[0]:.1f}%, "
            f"median {100 * vrs[len(vrs) // 2]:.1f}%, max {100 * vrs[-1]:.1f}%"
        )
    srm = {(r["experiment"], r["srm_p"]) for r in rows}
    lines.append("SRM p-values: " + ", ".join(f"{e} {p:.3g}" for e, p in sorted(srm)))
    multi = sum({(r["experiment"], r["variant"]): r["n_multi"] for r in rows}.values())
    lines.append(f"units excluded for multiple variants: {multi}")
    return "\n".join(lines)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m analysis.report")
    p.add_argument("--results", required=True, type=Path)
    p.add_argument("--ground-truth", required=True, type=Path)
    p.add_argument("--date", required=True)
    p.add_argument("--max-z", type=float, default=5.0)
    a = p.parse_args(argv)
    import datetime as dt

    gt = json.loads(a.ground_truth.read_text())
    rows = compare_rows(load_results(a.results, dt.date.fromisoformat(a.date)), gt)
    print(format_table(rows))
    bad = [r for r in rows for k in ("z", "cuped_z") if r[k] is not None and abs(r[k]) > a.max_z]
    if bad:
        print(f"FAIL: {len(bad)} estimates more than {a.max_z} SE from the truth", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
