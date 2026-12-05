"""Compare what the dashboard shows (the results API) with the simulator's
ground truth: for every treatment variant and metric at the newest as-of
date, does the decision-basis CI contain the true relative effect?

    uv run python deploy/dashboard_truth.py --run data/runs/dashboard --api http://127.0.0.1:8091

Called by `make dashboard-truth`. With 95% CIs about 1 in 20 intervals miss
the truth by chance; an SRM-faulted experiment may miss more (biased).
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.request
from pathlib import Path


def get(api: str, path: str):
    with urllib.request.urlopen(api.rstrip("/") + path, timeout=30) as r:
        return json.load(r)


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--run", type=Path, required=True)
    p.add_argument("--api", default="http://127.0.0.1:8091")
    a = p.parse_args(argv)
    gt = json.loads((a.run / "ground_truth.json").read_text())
    total = covered = 0
    print(
        f"{'experiment':16} {'variant':9} {'metric':20} {'role':9} {'true':>8} {'shown':>8} "
        f"{'CI (basis)':>28} {'in CI':>5}  trust"
    )
    for e in gt["experiments"]:
        res = get(a.api, f"/api/experiments/{e['experiment_id']}/results")
        trust = res["trust"]["status"]
        if res["trust"]["srm_flag"]:
            trust += f" (SRM p={res['trust']['srm_p_value']:.1e})"
        for r in res["rows"]:
            if r["is_control"]:
                continue
            truth = e["true_effects"].get(r["variant"], {}).get(r["metric"])
            if truth is None:
                continue
            cuped = r["decision_basis"] == "cuped" and r["cuped_rel_effect"] is not None
            k = "cuped_" if cuped else ""
            lo, hi, est = r[f"{k}rel_ci_low"], r[f"{k}rel_ci_high"], r[f"{k}rel_effect"]
            t = truth["relative"]
            ok = lo <= t <= hi
            total += 1
            covered += ok
            ci = f"[{lo:+.2%}, {hi:+.2%}] ({'cuped' if cuped else 'raw'})"
            print(
                f"{e['key']:16} {r['variant']:9} {r['metric']:20} {r['metric_role']:9} {t:+8.2%} "
                f"{est:+8.2%} {ci:>28} {'yes' if ok else 'NO':>5}  {trust}"
            )
        print(
            f"  as of {res['as_of']}; exposed units (truth, before faults): {e['exposed_units']}; "
            f"dropped exposures: {e['dropped_exposures']}"
        )
    print(f"\ntrue effect inside the shown CI: {covered}/{total}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
