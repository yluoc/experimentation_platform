"""Compare the pipeline's results with the pandas reference.

    python -m datasets check --name hillstrom --results data/runs/datasets/hillstrom/results

Reads the final snapshot's ``results.parquet`` (the as-of day of the
experiment's last event) and ``docs/results/datasets/reference_<name>.json``
and prints one line per (arm, metric, quantity) with both values and the
difference. Exits 1 if any difference exceeds its tolerance:

- counts must be equal;
- means, differences and CIs agree to 1e-9 relative (both sides are float64
  sums of the same numbers; only summation order differs);
- p-values agree to 1e-6 relative, or both are below 1e-12 (Student-t tail
  areas that small are computed with different floating-point paths).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sys
from pathlib import Path

from datasets.catalog import REPO
from datasets.experiments import EXPERIMENTS

RESULTS = REPO / "docs" / "results" / "datasets"

PAIRS = [  # (pipeline column, reference key, kind)
    ("n", "n_t", "count"),
    ("control_n", "n_c", "count"),
    ("mean", "mean_t", "value"),
    ("control_mean", "mean_c", "value"),
    ("abs_effect", "diff", "value"),
    ("abs_ci_low", "ci_low", "value"),
    ("abs_ci_high", "ci_high", "value"),
    ("p_value", "p_value", "p"),
    ("rel_effect", "rel", "value"),
    ("rel_ci_low", "rel_ci_low", "value"),
    ("rel_ci_high", "rel_ci_high", "value"),
]


def final_date(key: str) -> dt.date:
    return (EXPERIMENTS[key].stopped_at - dt.timedelta(microseconds=1)).date()


def read_results(path: Path) -> list[dict]:
    """results.parquet rows, from either engine's output directory (read with
    DuckDB: pyarrow is not in the stack, and this needs no JVM)."""
    import duckdb

    cur = duckdb.connect().execute(
        "SELECT * FROM read_parquet($p)", {"p": str(Path(path) / "*.parquet")}
    )
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


def compare(rows: list[dict], ref: dict) -> tuple[list[str], int]:
    by = {(r["variant"], r["metric"]): r for r in rows}
    lines, bad = [], 0
    for x in ref["reference"]:
        r = by.get((x["variant"], x["metric"]))
        if r is None:
            lines.append(f"MISSING {x['variant']} {x['metric']}")
            bad += 1
            continue
        for col, key, kind in PAIRS:
            a, b = r[col], x[key]
            if kind == "count":
                ok = int(a) == int(b)
                d = abs(int(a) - int(b))
            elif kind == "p":
                d = abs(a - b) / max(abs(b), 1e-300)
                ok = d <= 1e-6 or (a < 1e-12 and b < 1e-12)
            else:
                d = abs(a - b) / max(abs(b), 1e-12)
                ok = d <= 1e-9 or (math.isfinite(a) and abs(a - b) < 1e-15)
            bad += not ok
            lines.append(
                f"{'ok ' if ok else 'BAD'} {x['variant']:13s} {x['metric']:21s} {col:13s} "
                f"pipeline {a:<24.17g} reference {b:<24.17g} rel.diff {d:.2e}"
            )
    return lines, bad


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m datasets check")
    p.add_argument(
        "--name", required=True, help="adapted run name, e.g. hillstrom or criteo_uplift-s0.05"
    )
    p.add_argument("--results", required=True, type=Path, help="the analysis --out root")
    p.add_argument("--out", type=Path, help="also write the report here")
    a = p.parse_args(argv)
    key = a.name.split("-s")[0]
    date = final_date(key)
    rows = read_results(a.results / f"date={date.isoformat()}" / "results.parquet")
    rows = [r for r in rows if r["as_of_date"] == date and not r["is_control"]]
    ref = json.loads((RESULTS / f"reference_{a.name}.json").read_text())
    lines, bad = compare(rows, ref)
    head = (
        f"# pipeline (results.parquet, as of {date}) vs pandas reference "
        f"(reference_{a.name}.json): {len(lines) - bad}/{len(lines)} within tolerance"
    )
    text = "\n".join([head, *lines]) + "\n"
    print(text, end="")
    if a.out:
        a.out.write_text(text)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
