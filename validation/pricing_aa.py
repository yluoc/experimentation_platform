"""Pricing kit calibration (phase 17): many seeded runs of examples/pricing-sim,
direct to Parquet (no Kafka), through the SQL analysis engine.

    python -m validation.pricing_aa --seeds 200 --riders 4000 --out docs/results/v2/pricing

- **A/A** (``-aa``: both arms get the default rule, no true effect): the
  false-positive rate of every pricing metric at α = 0.05, with its exact 95%
  CI, and the SRM failure rate (α = 0.001).
- **A/B** (the treatment rule, +8% fare, -2 pp conversion): how often each
  metric's 95% CI contains the true effect (coverage), with its exact CI.

Each run: ``pricing-sim -mode lines`` → ``replay -mode parquet`` → ``sqlengine.compute``.
Writes ``aa_fpr.txt`` and ``aa_runs.csv`` (one row per seed and metric).
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import subprocess
import tempfile
import time
from pathlib import Path

from analysis import spec as spec_mod
from analysis import sqlengine
from analysis.metrics import PRICING_METRICS
from validation.stats import rate

REPO = Path(__file__).resolve().parents[1]
SIM_DIR = REPO / "examples" / "pricing-sim"
START = dt.datetime(2026, 3, 2, tzinfo=dt.UTC)
DAYS = 3
RUN_DATE = dt.date(2026, 3, 10)
AS_OF = dt.date(2026, 3, 4)  # last day of arrivals (START + DAYS - 1)
ALPHA, SRM_ALPHA = 0.05, 0.001

SPEC = spec_mod.from_dict(
    {
        "experiment_id": 1,
        "key": "surge_rule_v1",
        "unit_type": "rider_id",
        "started_at": START.isoformat().replace("+00:00", "Z"),
        "stopped_at": (START + dt.timedelta(days=DAYS)).isoformat().replace("+00:00", "Z"),
        "pre_days": 1,
        "primary_metric": "revenue_per_rider",
        "guardrails": ["cancellation_rate"],
        "metrics": list(PRICING_METRICS),
        "variants": [
            {"key": "control", "weight": 0.5, "is_control": True},
            {"key": "treatment", "weight": 0.5},
        ],
    }
)

# What each metric's true effect is compared with: absolute or relative.
TRUTH_FIELD = {
    "booking_conversion": ("abs", "booking_conversion_abs"),
    "fare_per_trip": ("rel", "fare_per_trip_rel"),
    "revenue_per_rider": ("rel", "revenue_per_rider_rel"),
    "cancellation_rate": ("abs", "cancellation_rate_abs"),
}


def build(bin_dir: Path) -> tuple[Path, Path]:
    bin_dir.mkdir(parents=True, exist_ok=True)
    sim = bin_dir / "pricing-sim"
    env = {**os.environ, "GOWORK": "off"}
    subprocess.run(["go", "build", "-o", str(sim), "."], cwd=SIM_DIR, env=env, check=True)
    replay = bin_dir / "replay"
    subprocess.run(["go", "build", "-o", str(replay), "./replay/cmd/replay"], cwd=REPO, check=True)
    return sim, replay


def one_run(sim: Path, replay: Path, seed: int, riders: int, aa: bool, work: Path) -> list[dict]:
    root = work / f"{'aa' if aa else 'ab'}-{seed}"
    lines, truth = root / "events.tsv", root / "truth.json"
    root.mkdir(parents=True)
    cmd = [str(sim), "-mode", "lines", "-riders", str(riders), "-seed", str(seed)]
    cmd += [
        "-out",
        str(lines),
        "-truth",
        str(truth),
        "-start",
        START.isoformat(),
        "-days",
        str(DAYS),
    ]
    subprocess.run(cmd + (["-aa"] if aa else []), check=True, capture_output=True)
    subprocess.run(
        [
            str(replay),
            "-mode",
            "parquet",
            "-in",
            str(lines),
            "-out",
            str(root / "data"),
            "-restart",
        ],
        check=True,
        capture_output=True,
    )
    t = json.loads(truth.read_text())
    run = sqlengine.compute(root / "data", [SPEC], RUN_DATE)
    out = []
    for r in run.results:
        if r["is_control"] or r["as_of_date"] != AS_OF:
            continue
        kind, field = TRUTH_FIELD[r["metric"]]
        lo, hi = (
            (r["abs_ci_low"], r["abs_ci_high"])
            if kind == "abs"
            else (r["rel_ci_low"], r["rel_ci_high"])
        )
        out.append(
            {
                "mode": "aa" if aa else "ab",
                "seed": seed,
                "metric": r["metric"],
                "n": r["n"],
                "control_n": r["control_n"],
                "rel_effect": r["rel_effect"],
                "abs_effect": r["abs_effect"],
                "p_value": r["p_value"],
                "srm_p_value": r["srm_p_value"],
                "truth_kind": kind,
                "truth": t[field],
                "ci_low": lo,
                "ci_high": hi,
                "covered": lo <= t[field] <= hi,
            }
        )
    for p in root.rglob("*"):
        if p.is_file():
            p.unlink()
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m validation.pricing_aa", description=__doc__)
    ap.add_argument("--seeds", type=int, default=200)
    ap.add_argument("--first-seed", type=int, default=1)
    ap.add_argument("--riders", type=int, default=4000)
    ap.add_argument("--out", default="docs/results/v2/pricing")
    ap.add_argument("--bin-dir", default=str(REPO / "bin"))
    a = ap.parse_args(argv)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    sim, replay = build(Path(a.bin_dir))
    t0 = time.monotonic()
    rows: list[dict] = []
    with tempfile.TemporaryDirectory(prefix="pricing-aa-") as tmp:
        for aa in (True, False):
            for seed in range(a.first_seed, a.first_seed + a.seeds):
                rows += one_run(sim, replay, seed, a.riders, aa, Path(tmp))
    secs = time.monotonic() - t0

    with open(out / "aa_runs.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    lines = [
        f"# python -m validation.pricing_aa --seeds {a.seeds} --first-seed {a.first_seed}"
        f" --riders {a.riders} --out {a.out}",
        f"# date: {dt.datetime.now(dt.UTC):%Y-%m-%dT%H:%M:%SZ}; {secs:.0f} s; per run: pricing-sim"
        " -mode lines -> replay -mode parquet -> SQL engine (analysis.sqlengine)",
        f"# {a.riders} riders per run, 50/50, arrivals over {DAYS} days; scored as of {AS_OF}",
        "",
        f"A/A ({a.seeds} seeds from {a.first_seed}, both arms on the default rule):"
        f" false-positive rate at α = {ALPHA}",
        f"{'metric':22s} {'FPR [exact 95% CI]':28s} hits",
    ]
    aa = [r for r in rows if r["mode"] == "aa"]
    for m in PRICING_METRICS:
        x = rate([r["p_value"] < ALPHA for r in aa if r["metric"] == m])
        lines.append(f"{m:22s} {x.fmt(3):28s} {x.k}/{x.n}")
    srm = rate([r["srm_p_value"] < SRM_ALPHA for r in aa if r["metric"] == PRICING_METRICS[0]])
    lines.append(f"{'SRM (p < 0.001)':22s} {srm.fmt(3):28s} {srm.k}/{srm.n}")
    lines += [
        "",
        f"A/B ({a.seeds} seeds from {a.first_seed}, treatment rule): "
        "95% CI coverage of the true effect",
        f"{'metric':22s} {'truth':>16s} {'coverage [exact 95% CI]':28s} hits",
    ]
    ab = [r for r in rows if r["mode"] == "ab"]
    for m in PRICING_METRICS:
        rs = [r for r in ab if r["metric"] == m]
        x = rate([r["covered"] for r in rs])
        truth = f"{rs[0]['truth']:+.4f} ({rs[0]['truth_kind']})"
        lines.append(f"{m:22s} {truth:>16s} {x.fmt(3):28s} {x.k}/{x.n}")
    text = "\n".join(lines) + "\n"
    (out / "aa_fpr.txt").write_text(text)
    print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
