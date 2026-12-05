"""Validation suite CLI (``make validate``).

    uv run python -m validation run --out docs/results/validation [--scale 1.0] [--workers N]
    uv run python -m validation e2e --run data/runs/validation-e2e --out docs/results/validation
    uv run python -m validation plots --out docs/results/validation
    uv run python -m validation summary --out docs/results/validation

``run`` executes §1–§5 of docs/VALIDATION.md in memory (fixed seeds) and
writes, per check, ``<check>.json`` (summary), ``<check>.csv`` (summary
table), ``runs_<check>.csv.gz`` (one row per run and metric) and PNG charts.
``e2e`` compares the Spark path with the fast path on one run that went through
Kafka (§6). ``plots`` rebuilds the charts from the saved files and ``summary``
writes ``summary.md`` from the JSON files.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import sys
import time
from pathlib import Path

from validation import suite

CHECKS = ("aa", "power", "n80", "peeking", "srm")
RUN_OUTPUTS = (
    *(f"{c}.json" for c in CHECKS),
    *(f"{c}.csv" for c in CHECKS),
    *(f"runs_{c}.csv.gz" for c in CHECKS),
    "*.png",
    "run_meta.json",
    "summary.md",
)


def _log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


def _write_runs(path: Path, recs: list[dict]) -> None:
    cols: list[str] = []
    for r in recs:
        cols += [k for k in r if k not in cols]

    def fmt(v):
        if isinstance(v, float):
            return repr(v)
        return "" if v is None else v

    with gzip.open(path, "wt", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for r in recs:
            w.writerow([fmt(r.get(c)) for c in cols])


def _flatten(d: dict, prefix: str = "") -> dict:
    out = {}
    for k, v in d.items():
        key = f"{prefix}{k}"
        if isinstance(v, dict):
            out.update(_flatten(v, key + "."))
        else:
            out[key] = v
    return out


def _write_table(path: Path, rows: list[dict]) -> None:
    flat = [_flatten(r) for r in rows]
    cols: list[str] = []
    for r in flat:
        cols += [k for k in r if k not in cols]
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, cols)
        w.writeheader()
        w.writerows(flat)


def _table_rows(name: str, summary: dict) -> list[dict]:
    """The rows of a check's summary CSV."""
    if name == "aa":
        return [
            {"metric": m, "method": k, **v}
            for m, e in summary["metrics"].items()
            for k, v in e.items()
        ]
    if name in ("power", "srm"):
        return summary["table"]
    if name == "n80":
        return [{"metric": m, **v} for m, v in summary["sizes"].items()] + [
            {
                "metric": "sessions (simulated check)",
                "users_raw": summary["users_raw"],
                "users_cuped": summary["users_cuped"],
                "power_raw_at_users_raw": summary["power_raw_at_users_raw"],
                "power_cuped_at_users_cuped": summary["power_cuped_at_users_cuped"],
                "power_raw_at_users_cuped": summary["power_raw_at_users_cuped"],
            }
        ]
    if name == "peeking":
        return [{"metric": m, "case": "aa", **v} for m, v in summary["aa"].items()] + [
            {"metric": m, "case": "effect", **v} for m, v in summary["effect"].items()
        ]
    return [summary]


def cmd_run(a) -> int:
    from validation import plots

    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    # Start from scratch: remove what a previous `run` wrote (never e2e.* or other files).
    for name in RUN_OUTPUTS:
        for f in out.glob(name):
            f.unlink()
    plan = suite.Plan(scale=a.scale)
    t_all = time.monotonic()
    timings: dict[str, float] = {}

    def run(cells):
        return suite.run_cells(cells, a.workers, log=_log)

    def save(name, summary, recs, charts):
        summary["charts"] = charts
        summary["seconds"] = timings[name]
        (out / f"{name}.json").write_text(json.dumps(summary, indent=2, default=str) + "\n")
        _write_table(out / f"{name}.csv", _table_rows(name, summary))
        _write_runs(out / f"runs_{name}.csv.gz", recs)

    def timed(name, fn, *args):
        _log(f"[{name}]")
        t = time.monotonic()
        res = fn(*args)
        timings[name] = round(time.monotonic() - t, 1)
        _log(f"[{name}] {timings[name]} s")
        return res

    s_aa, r_aa = timed("aa", suite.check_aa, plan, run)
    save("aa", s_aa, r_aa, plots.aa(r_aa, out))
    s_pw, r_pw = timed("power", suite.check_power, plan, run)
    save("power", s_pw, r_pw, plots.power(s_pw, out) + plots.ratio(s_pw, out))
    s_n80, r_n80 = timed("n80", suite.check_n80, plan, run, r_pw)
    save("n80", s_n80, r_n80, [])
    s_pk, r_pk = timed("peeking", suite.check_peeking, plan, run)
    save("peeking", s_pk, r_pk, plots.peeking(r_pk, s_pk, out))
    no_fault = r_aa + r_pw + r_n80 + r_pk
    s_srm, r_srm = timed("srm", suite.check_srm, plan, run, no_fault)
    save("srm", s_srm, r_srm, plots.srm(s_srm, out))

    meta = {
        "command": f"python -m validation run --out {a.out} --scale {a.scale}",
        "scale": a.scale,
        "seconds_total": round(time.monotonic() - t_all, 1),
        "seconds": timings,
        "plan": {k: v for k, v in plan.__dict__.items()},
    }
    (out / "run_meta.json").write_text(json.dumps(meta, indent=2, default=str) + "\n")
    _log(f"validation run: {meta['seconds_total']} s -> {out}")
    from validation import report

    (out / "summary.md").write_text(report.summary_md(out))
    return 0


def cmd_e2e(a) -> int:
    from validation import e2e

    return e2e.main(a)


def read_runs(path: Path) -> list[dict]:
    """Per-run records back from ``runs_<check>.csv.gz`` (numbers parsed, '' -> None)."""

    def conv(v: str):
        if v == "":
            return None
        for t in (int, float):
            try:
                return t(v)
            except ValueError:
                pass
        return v

    with gzip.open(path, "rt", newline="") as f:
        return [{k: conv(v) for k, v in r.items()} for r in csv.DictReader(f)]


def cmd_plots(a) -> int:
    """Rebuild every chart from the saved files, without re-running simulations."""
    from validation import plots

    out = Path(a.out)

    def load(name):
        return json.loads((out / f"{name}.json").read_text()), read_runs(
            out / f"runs_{name}.csv.gz"
        )

    s, r = load("aa")
    plots.aa(r, out)
    s, r = load("power")
    plots.power(s, out)
    plots.ratio(s, out)
    s, r = load("peeking")
    plots.peeking(r, s, out)
    s, r = load("srm")
    plots.srm(s, out)
    return 0


def cmd_summary(a) -> int:
    from validation import report

    out = Path(a.out)
    (out / "summary.md").write_text(report.summary_md(out))
    print((out / "summary.md").read_text())
    return 0


def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="python -m validation", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="§1–§5: simulated runs in memory")
    r.add_argument("--out", default="docs/results/validation")
    r.add_argument("--scale", type=float, default=1.0, help="multiply run counts (smoke tests)")
    r.add_argument("--workers", type=int, help="max processes (default: cores − 2)")
    r.set_defaults(fn=cmd_run)
    e = sub.add_parser("e2e", help="§6: Spark path vs fast path on one Kafka run")
    e.add_argument("--run", required=True, help="run dir of simulate-e2e (ground_truth.json ...)")
    e.add_argument("--data", required=True, help="Parquet root the sink wrote")
    e.add_argument("--config", required=True, help="the simulator config of that run")
    e.add_argument("--out", default="docs/results/validation")
    e.set_defaults(fn=cmd_e2e)
    pl = sub.add_parser("plots", help="rebuild the charts from the saved CSV/JSON files")
    pl.add_argument("--out", default="docs/results/validation")
    pl.set_defaults(fn=cmd_plots)
    s = sub.add_parser("summary", help="write summary.md from the JSON files")
    s.add_argument("--out", default="docs/results/validation")
    s.set_defaults(fn=cmd_summary)
    return p.parse_args(argv)


def main(argv=None) -> int:
    a = parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
