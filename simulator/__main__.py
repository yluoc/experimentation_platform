"""Simulator CLI.

    uv run python -m simulator --config simulator/configs/e2e.toml --mode kafka \
        --out data/runs/e2e
    uv run python -m simulator --config simulator/configs/e2e.toml --mode parquet \
        --out data/runs/fast

Modes:
  kafka    produce Protobuf events to Redpanda (the sink writes the Parquet)
  parquet  write Parquet directly with the sink's own writer (no Kafka)
  tsv      only write events.tsv (debugging)

Every run writes <out>/ground_truth.json, <out>/snapshot.json and <out>/experiments.json
(the experiment registry the analysis reads; it carries no ground truth).
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import subprocess
import sys
import time
from pathlib import Path

from simulator import config as config_mod
from simulator import gobin
from simulator.simulate import registry, simulate, slice_arrivals, write_events


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m simulator",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--config", required=True, help="TOML config (see simulator/configs/)")
    p.add_argument("--mode", choices=("kafka", "parquet", "tsv"), default="parquet")
    p.add_argument("--out", required=True, help="run directory for ground_truth.json etc.")
    p.add_argument("--data-dir", help="Parquet root for --mode parquet (default <out>/data)")
    p.add_argument("--brokers", default="localhost:19092")
    p.add_argument(
        "--fsync",
        action="store_true",
        help="fsync Parquet files in --mode parquet (off by default)",
    )
    p.add_argument("--seed", type=int)
    p.add_argument("--users", type=int)
    p.add_argument("--drop-treatment-exposures", type=float)
    p.add_argument("--drop-mode", choices=config_mod.DROP_MODES)
    p.add_argument("--duplicate-rate", type=float)
    p.add_argument("--late-rate", type=float)
    p.add_argument("--cross-variant-units", type=float)
    p.add_argument("--outage-start", help="lose every event arriving in [start, start + hours)")
    p.add_argument("--outage-hours", type=float)
    p.add_argument(
        "--schema-drift-date", help="--mode parquet: add a legacy-schema exposures file that day"
    )
    p.add_argument(
        "--arrived-before",
        help="only output events that arrive before this time (ISO 8601); ground truth is "
        "still for all events",
    )
    p.add_argument("--arrived-from", help="only output events that arrive at or after this time")
    p.add_argument(
        "--first-offset",
        type=int,
        default=0,
        help="--mode parquet: first offset per partition (a second pass into the same tree "
        "needs a higher one)",
    )
    return p.parse_args(argv)


def apply_overrides(cfg: config_mod.SimConfig, a: argparse.Namespace) -> config_mod.SimConfig:
    over = {}
    if a.seed is not None:
        over["seed"] = a.seed
    if a.users is not None:
        over["users"] = a.users
    fault_over = {
        name: getattr(a, name)
        for name in (
            "drop_treatment_exposures",
            "drop_mode",
            "duplicate_rate",
            "late_rate",
            "cross_variant_units",
            "outage_start",
            "outage_hours",
            "schema_drift_date",
        )
        if getattr(a, name) is not None
    }
    if fault_over:
        over["faults"] = dataclasses.replace(cfg.faults, **fault_over)
    cfg = cfg.with_overrides(**over)
    config_mod.validate(cfg)
    return cfg


def emit(mode: str, res, args, data_dir: Path) -> dict:
    cmd = [str(gobin.binary("emit")), "-mode", mode]
    if mode == "kafka":
        cmd += ["-brokers", args.brokers]
    else:
        cmd += ["-out", str(data_dir), "-lateness", f"{res.cfg.lateness_hours}h"]
        cmd += ["-first-offset", str(args.first_offset)]
        if args.fsync:
            cmd += ["-fsync"]
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    assert proc.stdin is not None and proc.stdout is not None
    write_events(res, proc.stdin)
    proc.stdin.close()
    out = proc.stdout.read()
    proc.stdout.close()
    if proc.wait() != 0:
        raise SystemExit(f"emit failed (exit {proc.returncode})")
    return json.loads(out)


def _us(s: str | None) -> int | None:
    if not s:
        return None
    return int(config_mod._parse_time(s).timestamp()) * 1_000_000


def main(argv=None) -> int:
    a = parse_args(argv)
    cfg = apply_overrides(config_mod.load(a.config), a)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    res = simulate(cfg, out)
    t_sim = time.monotonic() - t0
    gt = dict(res.ground_truth)
    data_dir = Path(a.data_dir) if a.data_dir else out / "data"
    gt["output"] = {"mode": a.mode, "data_dir": str(data_dir) if a.mode == "parquet" else None}
    (out / "ground_truth.json").write_text(json.dumps(gt, indent=2, sort_keys=True) + "\n")
    reg = registry(res.cfg, res.snapshot)
    (out / "experiments.json").write_text(json.dumps(reg, indent=2) + "\n")
    if a.arrived_before or a.arrived_from:
        res = slice_arrivals(res, _us(a.arrived_from), _us(a.arrived_before))

    t1 = time.monotonic()
    if a.mode == "tsv":
        with open(out / "events.tsv", "w") as f:
            write_events(res, f)
        summary = {"mode": "tsv"}
    else:
        summary = emit(a.mode, res, a, data_dir)
    if cfg.faults.schema_drift_date and a.mode == "parquet":
        from simulator.drift import write_drift_file

        drift_day = dt.date.fromisoformat(cfg.faults.schema_drift_date)
        summary["schema_drift_file"] = str(write_drift_file(res, data_dir, drift_day))
    summary["simulate_seconds"] = round(t_sim, 3)
    summary["output_seconds"] = round(time.monotonic() - t1, 3)
    (out / "emit_summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    d = gt["delivery"]
    print(
        f"simulated {cfg.users} users, seed {cfg.seed}: "
        f"{d['exposures.v1']['events']} exposures, {d['metrics.v1']['events']} metric events "
        f"({t_sim:.1f}s); output {a.mode} in {summary['output_seconds']:.1f}s; "
        f"ground truth: {out / 'ground_truth.json'}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
