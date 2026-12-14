"""Compare two analysis outputs of the same dataset (Kafka mode vs direct mode).

    python -m datasets compare --a RESULTS_A --b RESULTS_B --date 2026-11-16 [--out FILE]

Reads ``<root>/date=<D>/results.parquet`` from both (every as-of snapshot in
it) and compares every column of every (as_of_date, variant, metric) row.
Integers, strings and booleans must be equal; floats must be bit-identical or,
if not, are reported with their largest relative difference (the engine sums in
file order, and the two modes cut Parquet files differently, so the last bits
of a float sum may differ). Exits 1 on any row-set or non-float difference or
a float difference above 1e-12 relative.
"""

from __future__ import annotations

import argparse
import math
import sys
from pathlib import Path

from datasets.check import read_results

KEY = ("as_of_date", "variant", "metric")
FLOAT_TOL = 1e-12


def compare(a: list[dict], b: list[dict]) -> tuple[list[str], bool]:
    ia = {tuple(r[k] for k in KEY): r for r in a}
    ib = {tuple(r[k] for k in KEY): r for r in b}
    lines: list[str] = []
    ok = True
    if ia.keys() != ib.keys():
        lines.append(
            f"row sets differ: only in A {sorted(ia.keys() - ib.keys())[:5]}, "
            f"only in B {sorted(ib.keys() - ia.keys())[:5]}"
        )
        return lines, False
    exact = floats = 0
    worst = (0.0, "")
    for k, ra in ia.items():
        rb = ib[k]
        for col, va in ra.items():
            vb = rb[col]
            if isinstance(va, float) and isinstance(vb, float):
                floats += 1
                if va == vb or (math.isnan(va) and math.isnan(vb)):
                    exact += 1
                    continue
                d = abs(va - vb) / max(abs(va), abs(vb), 1e-300)
                if d > worst[0]:
                    worst = (d, f"{k} {col}: {va!r} vs {vb!r}")
                ok &= d <= FLOAT_TOL
            elif va != vb:
                ok = False
                lines.append(f"DIFF {k} {col}: {va!r} vs {vb!r}")
    lines.insert(
        0,
        f"{len(ia)} rows x {len(next(iter(ia.values())))} columns; "
        f"{exact}/{floats} float values bit-identical; "
        f"largest relative float difference {worst[0]:.2e}"
        + (f" ({worst[1]})" if worst[1] else ""),
    )
    return lines, ok


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m datasets compare")
    p.add_argument("--a", required=True, type=Path, help="analysis --out root (e.g. Kafka mode)")
    p.add_argument("--b", required=True, type=Path, help="analysis --out root (e.g. direct mode)")
    p.add_argument("--date", required=True)
    p.add_argument("--out", type=Path)
    a = p.parse_args(argv)
    rel = Path(f"date={a.date}") / "results.parquet"
    lines, ok = compare(read_results(a.a / rel), read_results(a.b / rel))
    text = (
        f"# {a.a} vs {a.b} (as of {a.date}): {'MATCH' if ok else 'DIFFERENT'}\n"
        + "\n".join(lines)
        + "\n"
    )
    print(text, end="")
    if a.out:
        a.out.write_text(text)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
