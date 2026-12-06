"""The pipeline's results per dataset, as docs/DATASET_RESULTS.md quotes them.

    python -m datasets summary [--root data/runs/datasets/direct] [--names ...]

Reads the final snapshot of each run's ``results.parquet`` (from
``make datasets-check``) and prints, per treatment arm and metric: control
and treatment means, relative lift with its 95% CI and p (raw), the CUPED
lift, CI and p with the variance reduction where CUPED applies, and the SRM
p-value against the intended split. Writes docs/results/datasets/summary.txt.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from datasets.catalog import REPO
from datasets.check import RESULTS, final_date, read_results

DEFAULT_NAMES = ["hillstrom", "cookie_cats", "criteo_uplift-s0.05", "criteo_uplift"]


def pct(x) -> str:
    return "–" if x is None else f"{100 * x:+.2f}%"


def ci(lo, hi) -> str:
    return f"[{pct(lo)}, {pct(hi)}]"


def na_reason(r: dict) -> str:
    return "ratio" if r["metric_kind"] == "ratio" else "no pre-period"


def g(x, spec=".4g") -> str:
    return "–" if x is None else format(x, spec)


def lines_for(name: str, rows: list[dict]) -> list[str]:
    date = final_date(name.split("-s")[0])
    rows = sorted(
        (r for r in rows if r["as_of_date"] == date and not r["is_control"]),
        key=lambda r: (r["variant"], r["metric_role"] != "primary", r["metric"]),
    )
    out = [
        f"## {name} (as of {date}; SRM p = {g(rows[0]['srm_p_value'])} against the intended split)",
        f"{'arm':13s} {'metric':21s} {'n_t':>9s} {'n_c':>9s} {'mean_c':>10s} {'mean_t':>10s} "
        f"{'lift':>9s} {'95% CI':>21s} {'p':>9s} | "
        f"{'CUPED lift':>10s} {'CUPED CI':>21s} {'CUPED p':>9s} {'VR':>6s}",
    ]
    for r in rows:
        cu = r["cuped_rel_effect"] is not None
        out.append(
            f"{r['variant']:13s} {r['metric']:21s} {r['n']:9d} {r['control_n']:9d} "
            f"{g(r['control_mean']):>10s} {g(r['mean']):>10s} {pct(r['rel_effect']):>9s} "
            f"{ci(r['rel_ci_low'], r['rel_ci_high']):>21s} {g(r['p_value'], '.3g'):>9s} | "
            + (
                f"{pct(r['cuped_rel_effect']):>10s} "
                f"{ci(r['cuped_rel_ci_low'], r['cuped_rel_ci_high']):>21s} "
                f"{g(r['cuped_p_value'], '.3g'):>9s} {100 * r['variance_reduction']:5.2f}%"
                if cu
                else f"{'n/a':>10s} {na_reason(r):>21s}"
            )
        )
    return out


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m datasets summary")
    p.add_argument("--root", type=Path, default=REPO / "data" / "runs" / "datasets" / "direct")
    p.add_argument("--names", nargs="*", default=DEFAULT_NAMES)
    a = p.parse_args(argv)
    text = [
        "# produced by: python -m datasets summary (results.parquet of make datasets-check)",
        "# lift = relative effect (treatment / control - 1), delta-method CI;",
        "# p = Welch (means) / z (ratios);",
        "# VR = CUPED variance reduction of the treatment-minus-control estimate",
        "",
    ]
    for name in a.names:
        date = final_date(name.split("-s")[0])
        path = a.root / name / "results" / f"date={date}" / "results.parquet"
        if not path.exists():
            text += [f"## {name}: {path} missing (make datasets-check)", ""]
            continue
        text += [*lines_for(name, read_results(path)), ""]
    out = "\n".join(text)
    print(out)
    (RESULTS / "summary.txt").write_text(out + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
