"""Golden vectors for the real-time guardrail detection rules (extension A).

Run with `make vectors` (or `uv run python testdata/gen_guardrail_vectors.py`).
Deterministic (fixed seed). The values come from analysis/stats/sequential.py;
the Go port in guardrails/detect must reproduce every one (to 1e-9 relative).

Output: testdata/guardrail_vectors.json
  rate     (x_t, n_t, x_c, n_c, tau) -> delta, var, log_lr
  srm      (counts, weights)          -> log_bf  (concentration = SRM_CONCENTRATION)
  sequence  a path of (x_t, n_t, x_c, n_c) looks -> running always-valid p
"""

from __future__ import annotations

import json
import math
import random
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parent
sys.path.insert(0, str(OUT.parent))

from analysis.stats.sequential import (  # noqa: E402
    SRM_CONCENTRATION,
    dm_log_bf,
    proportion_diff,
    rate_log_lr,
    update_p,
)

SEED = 20261205


def num(x: float):
    return None if math.isnan(x) else x


def main() -> None:
    rnd = random.Random(SEED)
    rate = []
    for _ in range(300):
        n_t = rnd.choice([0, 1, 10, 100, 1000, 10_000, 250_000])
        n_c = rnd.choice([1, 10, 100, 1000, 10_000, 250_000])
        p = rnd.choice([0.0, 0.0005, 0.01, 0.05, 0.3])
        x_t = min(n_t, round(n_t * p * rnd.uniform(0.5, 2.5)))
        x_c = min(n_c, round(n_c * p * rnd.uniform(0.5, 1.5)))
        tau = rnd.choice([0.0025, 0.005, 0.01, 0.05])
        d, v = proportion_diff(x_t, n_t, x_c, n_c)
        rate.append(
            {
                "x_t": x_t,
                "n_t": n_t,
                "x_c": x_c,
                "n_c": n_c,
                "tau": tau,
                "delta": num(d),
                "var": num(v),
                "log_lr": num(rate_log_lr(x_t, n_t, x_c, n_c, tau)),
            }
        )
    srm = []
    for _ in range(300):
        k = rnd.choice([2, 2, 3, 4])
        weights = [rnd.choice([1, 1, 2, 3]) for _ in range(k)]
        n = rnd.choice([0, 1, 50, 1000, 100_000, 2_000_000])
        counts = [0] * k
        tot = sum(weights)
        for i in range(k):
            counts[i] = round(n * weights[i] / tot * rnd.uniform(0.9, 1.1))
        srm.append({"counts": counts, "weights": weights, "log_bf": dm_log_bf(counts, weights)})
    seqs = []
    for _ in range(20):
        p0 = rnd.choice([0.005, 0.01, 0.02])
        lift = rnd.choice([0.0, 0.0, 0.002, 0.01])
        tau = 0.01
        xt = nt = xc = nc = 0
        looks, ps, p = [], [], 1.0
        for _ in range(60):
            m = rnd.randint(50, 500)
            nt += m
            nc += m
            xt += sum(rnd.random() < p0 + lift for _ in range(m))
            xc += sum(rnd.random() < p0 for _ in range(m))
            p = update_p(p, rate_log_lr(xt, nt, xc, nc, tau))
            looks.append([xt, nt, xc, nc])
            ps.append(p)
        seqs.append({"tau": tau, "looks": looks, "p": ps})
    doc = {
        "seed": SEED,
        "srm_concentration": SRM_CONCENTRATION,
        "rate": rate,
        "srm": srm,
        "sequence": seqs,
    }
    (OUT / "guardrail_vectors.json").write_text(json.dumps(doc, indent=1) + "\n")
    print(
        f"wrote {OUT / 'guardrail_vectors.json'}: "
        f"{len(rate)} rate, {len(srm)} srm, {len(seqs)} sequences"
    )


if __name__ == "__main__":
    main()
