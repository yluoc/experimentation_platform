"""Row-by-row comparison of two sets of suffstats or results rows."""

from __future__ import annotations

import math
from dataclasses import dataclass, field

KEY = ("experiment_id", "variant", "metric", "as_of_date")


@dataclass
class RowDiff:
    rows: int = 0
    missing: list = field(default_factory=list)  # keys present on one side only
    count_mismatches: list = field(default_factory=list)  # (key, column, a, b) for ints/str/bool
    max_rel_diff: float = 0.0  # over float columns: |a − b| / max(|a|, |b|)
    max_abs_diff: float = 0.0
    worst: tuple | None = None  # (key, column, a, b) with the largest relative difference
    floats_compared: int = 0


def compare_rows(a: list[dict], b: list[dict]) -> RowDiff:
    """Compare rows matched on (experiment, variant, metric, as_of_date).

    Integers, strings, booleans and None must be equal; floats are compared by
    relative difference (reported, not asserted)."""
    ka = {tuple(r[k] for k in KEY): r for r in a}
    kb = {tuple(r[k] for k in KEY): r for r in b}
    d = RowDiff(rows=len(ka))
    d.missing = sorted(set(ka) ^ set(kb), key=str)
    for key in sorted(set(ka) & set(kb), key=str):
        ra, rb = ka[key], kb[key]
        for col in ra:
            x, y = ra[col], rb.get(col)
            if isinstance(x, float) and isinstance(y, float):
                d.floats_compared += 1
                if math.isnan(x) and math.isnan(y):
                    continue
                diff = abs(x - y)
                scale = max(abs(x), abs(y))
                rel = diff / scale if scale > 0 else 0.0
                d.max_abs_diff = max(d.max_abs_diff, diff)
                if rel > d.max_rel_diff:
                    d.max_rel_diff, d.worst = rel, (key, col, x, y)
            elif x != y:
                d.count_mismatches.append((key, col, x, y))
    return d
