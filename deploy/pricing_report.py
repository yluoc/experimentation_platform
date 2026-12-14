"""The pricing demo's scorecard against the simulator's true effects (phase 17).

    python deploy/pricing_report.py --results data/runs/pricing/results.tsv \
        --truth data/runs/pricing/truth.json

--results: the treatment rows of the results table (tab-separated with a
header, from deploy/pricing-demo.sh). --truth: examples/pricing-sim's -truth
output. For surge_rule_v1 each metric's 95% CI must contain the true effect
(absolute for the rates, relative for fare and revenue); for the A/A
experiment surge_rule_aa it must contain 0. SRM must pass (p >= 0.001) for
both. Exits 1 if any check fails. Standard library only.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys

KIND = {  # how the true effect is stated: absolute or relative
    "booking_conversion": ("abs", "booking_conversion_abs"),
    "fare_per_trip": ("rel", "fare_per_trip_rel"),
    "revenue_per_rider": ("rel", "revenue_per_rider_rel"),
    "cancellation_rate": ("abs", "cancellation_rate_abs"),
}
SRM_ALPHA = 0.001


def fmt(kind: str, x: float) -> str:
    return f"{100 * x:+.2f} pp" if kind == "abs" else f"{100 * x:+.2f}%"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", required=True)
    ap.add_argument("--truth", required=True)
    a = ap.parse_args(argv)
    truth = json.load(open(a.truth))
    rows = list(csv.DictReader(open(a.results), delimiter="\t"))
    if not rows:
        print("no results rows", file=sys.stderr)
        return 1
    ok = True
    print(f"as of {rows[0]['as_of_date']}; treatment vs control; 95% CIs (Welch / delta method)")
    for exp in ("surge_rule_v1", "surge_rule_aa"):
        rs = [r for r in rows if r["experiment_key"] == exp]
        if not rs:
            print(f"{exp}: no rows", file=sys.stderr)
            ok = False
            continue
        r0 = rs[0]
        srm = float(r0["srm_p_value"])
        print(
            f"\n{exp}  (n = {r0['n']} treatment / {r0['control_n']} control riders; "
            f"SRM p = {srm:.3f} {'pass' if srm >= SRM_ALPHA else 'FAIL'})"
        )
        ok &= srm >= SRM_ALPHA
        print(
            f"  {'metric':20s} {'role':10s} {'control':>9s} {'treatment':>9s} {'true':>10s} "
            f"{'measured':>10s} {'95% CI':>22s} {'p':>8s}  CI holds truth"
        )
        for r in sorted(rs, key=lambda r: list(KIND).index(r["metric"])):
            kind, field = KIND[r["metric"]]
            t = truth[field] if exp == "surge_rule_v1" else 0.0
            est, lo, hi = (
                (r["abs_effect"], r["abs_ci_low"], r["abs_ci_high"])
                if kind == "abs"
                else (r["rel_effect"], r["rel_ci_low"], r["rel_ci_high"])
            )
            est, lo, hi = float(est), float(lo), float(hi)
            held = lo <= t <= hi
            ok &= held
            ci = f"[{fmt(kind, lo)}, {fmt(kind, hi)}]"
            print(
                f"  {r['metric']:20s} {r['metric_role']:10s} {float(r['control_mean']):9.4f} "
                f"{float(r['mean']):9.4f} {fmt(kind, t):>10s} {fmt(kind, est):>10s} {ci:>22s} "
                f"{float(r['p_value']):8.2g}  {'yes' if held else 'NO'}"
                + (f"  (guardrail: {r['guardrail_status']})" if r["guardrail_status"] else "")
            )
    print("\nall checks passed" if ok else "\nSOME CHECKS FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
