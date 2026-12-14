"""SQL engine vs a reference row set: field-by-field comparison with tiered tolerances.

The reference is the golden v1 output (analysis/tests/test_sql_golden.py) or the
numpy fast path (validation/tests/test_fastpath.py).

Tiers (DECISIONS.md D74):

- integers, booleans, strings, dates: equal;
- sufficient statistics and means (``sum_*``, ``mean``, ``control_mean``,
  ``cuped_mean``, ``cuped_control_mean``): within 1e-9 relative;
- every other float (effects, CIs, p-values, SRM, CUPED, mSPRT, BH, ...):
  within 1e-7 relative, or 1e-12 absolute near zero;
- NULL on one side must be NULL on the other.

``compare`` also returns the largest observed difference per column, so a
report shows the actual margin, not just "passed".
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

TIGHT = 1e-9
LOOSE = 1e-7
ABS_FLOOR = 1e-12
TIGHT_COLUMNS = frozenset(
    {
        "sum_y",
        "sum_y2",
        "sum_x",
        "sum_x2",
        "sum_xy",
        "sum_d",
        "sum_d2",
        "sum_yd",
        "mean",
        "control_mean",
        "cuped_mean",
        "cuped_control_mean",
    }
)
RESULT_KEY = ("experiment_id", "variant", "metric", "as_of_date")


@dataclass
class Diff:
    rows: int = 0
    missing: list = field(default_factory=list)  # keys only in the reference
    extra: list = field(default_factory=list)  # keys only in the SQL output
    bad: list = field(default_factory=list)  # (key, column, reference, sql, why)
    max_rel: dict = field(default_factory=dict)  # column -> largest relative difference
    exact: dict = field(default_factory=dict)  # column -> number of bit-identical floats
    floats: dict = field(default_factory=dict)  # column -> number of non-null floats

    @property
    def ok(self) -> bool:
        return not (self.missing or self.extra or self.bad)


def rel_diff(a: float, b: float) -> float:
    if a == b:
        return 0.0
    return abs(a - b) / max(abs(a), abs(b))


def within(col: str, a: float, b: float) -> bool:
    if math.isnan(a) or math.isnan(b):
        return math.isnan(a) and math.isnan(b)
    tol = TIGHT if col in TIGHT_COLUMNS else LOOSE
    if rel_diff(a, b) <= tol:
        return True
    return col not in TIGHT_COLUMNS and abs(a - b) <= ABS_FLOOR


def compare(ref: list[dict], sql: list[dict], key=RESULT_KEY, only_sql_keys=False) -> Diff:
    """Compare two row sets matched on ``key``.

    ``only_sql_keys``: rows the SQL engine does not produce are not counted as
    missing (suffstats: the SQL engine emits only the metrics an experiment
    needs, D76).
    """
    A = {tuple(r[k] for k in key): r for r in ref}
    B = {tuple(r[k] for k in key): r for r in sql}
    d = Diff(rows=len(B))
    if not only_sql_keys:
        d.missing = sorted(set(A) - set(B), key=str)
    d.extra = sorted(set(B) - set(A), key=str)
    for k in sorted(set(A) & set(B), key=str):
        a, b = A[k], B[k]
        for col in a:
            x, y = a[col], b.get(col)
            if x is None or y is None:
                if (x is None) != (y is None):
                    d.bad.append((k, col, x, y, "null"))
                continue
            if isinstance(x, float) and not isinstance(x, bool):
                d.floats[col] = d.floats.get(col, 0) + 1
                r = rel_diff(x, y) if math.isfinite(x) and math.isfinite(y) else 0.0
                d.max_rel[col] = max(d.max_rel.get(col, 0.0), r)
                d.exact[col] = d.exact.get(col, 0) + (x == y)
                if not within(col, x, y):
                    d.bad.append((k, col, x, y, f"rel {r:.2e}"))
            elif x != y:
                d.bad.append((k, col, x, y, "not equal"))
    return d


def report_lines(name: str, table: str, d: Diff) -> list[str]:
    status = "ok " if d.ok else "BAD"
    total = sum(d.floats.values())
    exact = sum(d.exact.values())
    worst = max(d.max_rel.values(), default=0.0)
    out = [
        f"{status} {name:28s} {table:9s} rows {d.rows:6d}  floats {total:7d}  "
        f"bit-identical {exact:7d}  max rel.diff {worst:.2e}"
        + (f"  missing {len(d.missing)}" if d.missing else "")
        + (f"  extra {len(d.extra)}" if d.extra else "")
        + (f"  out of tolerance {len(d.bad)}" if d.bad else "")
    ]
    for col in sorted(d.max_rel):
        if d.max_rel[col] > 0:
            tier = "1e-9" if col in TIGHT_COLUMNS else "1e-7"
            out.append(f"      {col:22s} max rel.diff {d.max_rel[col]:.2e}  (tolerance {tier})")
    for k, col, x, y, why in d.bad[:10]:
        out.append(f"      BAD {k} {col}: reference {x!r} sql {y!r} ({why})")
    return out
