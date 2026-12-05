"""§6: the real pipeline and the fast path agree on the same seed.

Real path (``make validate-kafka``): simulator → Protobuf → Redpanda → sink →
hourly Parquet (``deploy/simulate-e2e.sh``), then the analysis CLI's own
``run()`` (Spark suffstats → stats → Parquet). Fast path: the same config and
seed simulated in memory (``simulator.simulate.simulate``), the sink's late
rule and dedupe applied in numpy (:func:`validation.fastpath.events_from_sim`),
:func:`validation.fastpath.suffstats`, then the same ``analysis.results``
code. The thousands of runs in §1–§5 use the fast path, so this is what ties
them to the production pipeline.

Pass criterion: identical row keys and integer/string/boolean columns, and
every float within 1e-9 relative (only the summation order differs).
"""

from __future__ import annotations

import datetime as dt
import json
import tempfile
import time
from pathlib import Path

from analysis import __main__ as analysis_cli
from analysis import spec as spec_mod
from analysis.results import analyze_all
from simulator import config as config_mod
from simulator.simulate import simulate
from validation import fastpath
from validation.compare import compare_rows

TOLERANCE = 1e-9


def _diff_dict(d) -> dict:
    return {
        "rows": d.rows,
        "missing_keys": len(d.missing),
        "exact_column_mismatches": len(d.count_mismatches),
        "floats_compared": d.floats_compared,
        "max_rel_diff": d.max_rel_diff,
        "max_abs_diff": d.max_abs_diff,
        "worst": [str(x) for x in d.worst] if d.worst else None,
        "first_mismatches": [str(x) for x in d.count_mismatches[:5]],
    }


def main(a) -> int:
    t0 = time.monotonic()
    run_dir, data, out = Path(a.run), Path(a.data), Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    cfg = config_mod.load(a.config)
    gt_kafka = json.loads((run_dir / "ground_truth.json").read_text())
    specs = spec_mod.load(run_dir / "experiments.json")
    date = max(s.as_of_dates(dt.date.max)[-1] for s in specs)

    # Real path: the analysis CLI, Parquet only.
    res_dir = run_dir / "results"
    args = analysis_cli.parse_args(
        [
            "--data", str(data),
            "--registry", str(run_dir / "experiments.json"),
            "--date", date.isoformat(),
            "--out", str(res_dir),
            "--no-postgres",
        ]
    )  # fmt: skip
    summary = analysis_cli.run(args)
    from analysis.jobs.spark import session

    spark = session()
    d = res_dir / f"date={date.isoformat()}"
    spark_ss = [r.asDict() for r in spark.read.parquet(str(d / "suffstats.parquet")).collect()]
    spark_res = [r.asDict() for r in spark.read.parquet(str(d / "results.parquet")).collect()]
    t_real = time.monotonic() - t0

    # Fast path on the same config and seed.
    t1 = time.monotonic()
    with tempfile.TemporaryDirectory() as tmp:
        sim = simulate(cfg, Path(tmp))
    gt_fast = json.loads(json.dumps(sim.ground_truth, default=float))
    same_truth = {k: v for k, v in gt_kafka.items() if k != "output"} == gt_fast
    ex, met = fastpath.events_from_sim(sim)
    fast_ss = fastpath.suffstats(specs, ex, met, date)
    fast_res = analyze_all(specs, fast_ss)
    t_fast = time.monotonic() - t1

    ds, dr = compare_rows(spark_ss, fast_ss), compare_rows(spark_res, fast_res)
    ok = (
        same_truth
        and len(spark_ss) == len(fast_ss)
        and len(spark_res) == len(fast_res)
        and not ds.missing
        and not ds.count_mismatches
        and not dr.missing
        and not dr.count_mismatches
        and ds.max_rel_diff <= TOLERANCE
        and dr.max_rel_diff <= TOLERANCE
    )
    report = {
        "ok": ok,
        "command": "make validate-kafka",
        "config": str(a.config),
        "seed": cfg.seed,
        "as_of_date": date.isoformat(),
        "same_ground_truth_as_kafka_run": same_truth,
        "kafka_delivery": gt_kafka["delivery"],
        "spark_summary": {k: summary[k] for k in ("exposures", "metrics", "spark_seconds")},
        "suffstats": _diff_dict(ds),
        "results": _diff_dict(dr),
        "tolerance": TOLERANCE,
        "seconds_real_path_analysis": round(t_real, 1),
        "seconds_fast_path": round(t_fast, 1),
        "seconds": round(time.monotonic() - t0, 1),
    }
    (out / "e2e.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
    (out / "e2e.txt").write_text(_table(spark_res, fast_res, date))
    print(_table(spark_res, fast_res, date))
    print(json.dumps({k: report[k] for k in ("ok", "suffstats", "results")}, indent=2, default=str))
    return 0 if ok else 1


def _table(spark_res, fast_res, date) -> str:
    """Last-day treatment rows side by side, the numbers a scorecard shows."""
    key = ("experiment_key", "variant", "metric")
    fast = {tuple(r[k] for k in key): r for r in fast_res if r["as_of_date"] == date}
    lines = [
        f"as of {date}: Spark path (Kafka -> sink -> Parquet -> Spark) vs fast path (numpy)",
        f"{'metric':<20} {'n (spark/fast)':>16} {'rel lift spark':>15} {'rel lift fast':>15} "
        f"{'p spark':>10} {'p fast':>10} {'CUPED spark':>12} {'CUPED fast':>12}",
    ]

    def f(x, pct=True):
        if x is None:
            return "—"
        return f"{100 * x:+.4f}%" if pct else f"{x:.6f}"

    for r in sorted(spark_res, key=lambda r: r["metric"]):
        if r["as_of_date"] != date or r["is_control"]:
            continue
        g = fast[tuple(r[k] for k in key)]
        lines.append(
            f"{r['metric']:<20} {str(r['n']) + '/' + str(g['n']):>16} "
            f"{f(r['rel_effect']):>15} {f(g['rel_effect']):>15} "
            f"{f(r['p_value'], False):>10} {f(g['p_value'], False):>10} "
            f"{f(r['cuped_rel_effect']):>12} {f(g['cuped_rel_effect']):>12}"
        )
    return "\n".join(lines) + "\n"
