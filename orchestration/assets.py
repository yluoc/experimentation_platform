"""The daily pipeline as software-defined assets (DESIGN.md §13).

    raw_exposures ─► exposure_table ─► unit_metrics ─► suffstats ─► experiment_results
    raw_metrics ──────────────────────┘                                  ├─► srm_checks
                                                                         └─► guardrail_checks

Every asset is partitioned by run date D (UTC days). The run for D recomputes
every daily snapshot of every experiment from its start up to D, exactly as
``python -m analysis --date D`` does: the stages are the same functions
(analysis/jobs/suffstats.py), but each asset stores its result as Parquet in
``<results_root>/date=D/`` so a step can be inspected and retried on its own.
Every output is written to a temporary path and swapped in, so re-running a
partition overwrites it as a whole.

Data-quality checks run inside the asset that first reads a topic, after it
wrote its output: ``exposure_table`` checks the exposures topic,
``unit_metrics`` the metrics topic. Schema and freshness are **blocking**: a
failure fails the step and nothing downstream runs, so no result is computed
from a malformed or incomplete day. Volume and duplicates **warn**: the run
goes on, the check shows as failed in Dagster and an alert is sent. The SRM
and guardrail checks warn as well; an SRM failure marks the results untrusted.

Metrics: each materialization records its duration and row counts as Dagster
metadata, which the UI plots per partition (DECISIONS.md D35).
"""

from __future__ import annotations

import datetime as dt
import time
from pathlib import Path

import dagster as dg

from analysis import store
from analysis.__main__ import experiment_summary
from analysis.jobs import spark as spark_mod
from analysis.jobs.suffstats import (
    SUFFSTATS_SCHEMA,
    active_specs,
    stage_exposure_table,
    stage_suffstats,
    stage_unit_metrics,
)
from analysis.metrics import METRICS
from analysis.results import Options, analyze_all
from analysis.store import RESULTS_SCHEMA
from orchestration import alerts, fingerprint, quality, registry, trust

# Which data-quality checks stop the pipeline (see the module docstring).
BLOCKING = {"freshness": True, "schema": True, "volume": False, "duplicates": False}
RAW_CHECKS = tuple(BLOCKING)
CHECK_DESCRIPTIONS = {
    "freshness": "Newest hour partition of the topic is at most N hours before the end of the "
    "day (blocking).",
    "schema": "Required columns present and key columns non-null in the day's partition "
    "(blocking).",
    "volume": "Rows within ±Y% of the trailing 7-day median (warning).",
    "duplicates": "Share of rows repeating an event_id below the threshold (warning).",
    "srm": "No experiment has a sample-ratio mismatch on its latest day; a failure marks its "
    "results untrusted (warning).",
    "guardrails": "No guardrail metric FAILs on an experiment's latest day (warning).",
}


class Pipeline(dg.ConfigurableResource):
    """Paths, thresholds and endpoints of the daily pipeline."""

    data_root: str  # sink output: exposures/, metrics/
    results_root: str  # date=D/ directories
    registry: str  # experiments.json path, or "postgres"
    database_url: str = ""  # "" = do not load results into Postgres
    alert_webhook: str = ""  # "" = no alerts
    freshness_max_lag_hours: float = 3.0
    volume_tolerance: float = 0.5
    volume_history_days: int = 7
    duplicate_rate_max: float = 0.02
    settle_seconds: int = 300  # late-data sensor: wait until files stop changing
    shuffle_partitions: int = 8
    driver_memory: str = "4g"
    alpha: float = 0.05
    mde: float = 0.02

    def specs(self):
        return registry.load(self.registry, self.database_url)

    def spark(self):
        return spark_mod.session(self.shuffle_partitions, self.driver_memory)

    def run_dir(self, date: dt.date) -> Path:
        d = store.run_dir(Path(self.results_root), date)
        d.mkdir(parents=True, exist_ok=True)
        return d

    def alert(self, level: str, title: str, details: dict) -> bool:
        return alerts.send(self.alert_webhook, level, title, details)


def partitions(start: str, end: str | None = None) -> dg.DailyPartitionsDefinition:
    """Daily UTC partitions. Without ``end``, the last one is yesterday (a day is analysed
    once it has closed)."""
    return dg.DailyPartitionsDefinition(start_date=start, end_date=end, timezone="UTC")


def _date(context) -> dt.date:
    return dt.date.fromisoformat(context.partition_key)


def _check_specs(asset: str, names) -> list[dg.AssetCheckSpec]:
    return [
        dg.AssetCheckSpec(
            n, asset=asset, blocking=BLOCKING.get(n, False), description=CHECK_DESCRIPTIONS[n]
        )
        for n in names
    ]


def _jsonable(x):
    if isinstance(x, dict):
        return {str(k): _jsonable(v) for k, v in x.items()}
    if isinstance(x, list | tuple):
        return [_jsonable(v) for v in x]
    if isinstance(x, dt.date):
        return x.isoformat()
    return x


def _check_results(context, pl: Pipeline, topic: str, outcomes: dict[str, quality.Outcome]):
    for name, o in outcomes.items():
        blocking = BLOCKING.get(name, False)
        if not o.passed:
            pl.alert(
                "error" if blocking else "warn",
                f"{topic} {name} check failed for {context.partition_key}"
                + (" (blocking: downstream assets skipped)" if blocking else ""),
                {
                    "partition": context.partition_key,
                    "check": name,
                    "description": o.description,
                    **_jsonable(o.metadata),
                },  # fmt: skip
            )
        yield dg.AssetCheckResult(
            check_name=name,
            passed=o.passed,
            severity=dg.AssetCheckSeverity.ERROR if blocking else dg.AssetCheckSeverity.WARN,
            description=o.description,
            metadata=_jsonable(o.metadata),
        )


def _raw_checks(pl: Pipeline, spark, topic: str, day: dt.date) -> dict[str, quality.Outcome]:
    root = Path(pl.data_root)
    return {
        "freshness": quality.freshness(root, topic, day, pl.freshness_max_lag_hours),
        "schema": quality.schema(spark, root, topic, day),
        "volume": quality.volume(
            spark, root, topic, day, pl.volume_tolerance, pl.volume_history_days
        ),
        "duplicates": quality.duplicates(spark, root, topic, day, pl.duplicate_rate_max),
    }


def _read_rows(spark, path: Path) -> list[dict]:
    return [r.asDict() for r in spark.read.parquet(str(path)).collect()]


_METRIC_ORDER = {m: i for i, m in enumerate(METRICS)}


def _suffstats_order(r: dict):
    """The order analysis.jobs.suffstats.to_rows produces, so both paths match row for row."""
    return (r["experiment_id"], r["variant"], r["as_of_date"], _METRIC_ORDER[r["metric"]])


def build_assets(parts: dg.DailyPartitionsDefinition) -> list:
    """All assets of the pipeline over the given partitions."""

    def observe(topic):
        def fn(context) -> dg.DataVersionsByPartition:
            pl: Pipeline = context.resources.pipeline
            versions = {}
            for key in parts.get_partition_keys():
                files = fingerprint.partition_files(
                    Path(pl.data_root), topic, dt.date.fromisoformat(key)
                )
                versions[key] = dg.DataVersion(
                    f"{len(files)}f-{sum(s for _, s, _ in files)}b-"
                    f"{max((m for _, _, m in files), default=0)}"
                )
            return dg.DataVersionsByPartition(versions)

        fn.__name__ = f"raw_{topic}"  # the asset key comes from the function name
        return fn

    raw_exposures = dg.observable_source_asset(
        observe("exposures"),
        partitions_def=parts,
        group_name="raw",
        required_resource_keys={"pipeline"},
        description="Exposure events the sink wrote: "
        "<data_root>/exposures/date=D/hour=H/*.parquet. Observing records a data version "
        "per date (file count, bytes, newest mtime).",
    )
    raw_metrics = dg.observable_source_asset(
        observe("metrics"),
        partitions_def=parts,
        group_name="raw",
        required_resource_keys={"pipeline"},
        description="Metric events the sink wrote: <data_root>/metrics/date=D/hour=H/*.parquet.",
    )

    @dg.asset(
        partitions_def=parts,
        deps=[raw_exposures],
        group_name="analysis",
        kinds={"spark", "parquet"},
        check_specs=_check_specs("exposure_table", RAW_CHECKS),
        required_resource_keys={"pipeline"},
    )
    def exposure_table(context):
        """Per (experiment, unit): first exposure, its variant, first exposure in another
        variant. Deduped by event_id. Records the input fingerprint (inputs.json)."""
        pl: Pipeline = context.resources.pipeline
        t0 = time.monotonic()
        day = _date(context)
        d = pl.run_dir(day)
        specs = pl.specs()
        inp = fingerprint.inputs(Path(pl.data_root), specs, day)
        fingerprint.save(
            d / fingerprint.INPUTS_FILE, inp
        )  # before reading: never newer than the data
        spark = pl.spark()
        meta = {"input_files": inp.files, "input_bytes": inp.bytes, "fingerprint": inp.fingerprint}
        active = active_specs(specs, day)
        if active:
            units, summary = stage_exposure_table(spark, Path(pl.data_root), active, day)
            store.write_df(units, d / "exposure_table.parquet")
            spark.catalog.clearCache()
            n = spark.read.parquet(str(d / "exposure_table.parquet")).count()
            summary["units"] = n
            meta |= {
                "units": n,
                "exposure_rows_read": summary["exposures"]["rows_read"],
                "duplicates_removed": summary["exposures"]["duplicates_removed"],
            }
        else:
            summary = {"experiments": 0}
        store.write_json(summary, d / "exposure_table.json")
        meta |= {"experiments": len(active), "path": str(d / "exposure_table.parquet")}
        checks = _raw_checks(pl, spark, "exposures", day)
        meta["seconds"] = round(time.monotonic() - t0, 2)
        yield dg.MaterializeResult(metadata=meta)
        yield from _check_results(context, pl, "exposures", checks)

    @dg.asset(
        partitions_def=parts,
        deps=[exposure_table, raw_metrics],
        group_name="analysis",
        kinds={"spark", "parquet"},
        check_specs=_check_specs("unit_metrics", RAW_CHECKS),
        required_resource_keys={"pipeline"},
    )
    def unit_metrics(context):
        """Per (experiment, unit, as-of day): cumulative metric sums from first exposure,
        pre-period covariates, multi-variant exclusion."""
        pl: Pipeline = context.resources.pipeline
        t0 = time.monotonic()
        day = _date(context)
        d = pl.run_dir(day)
        spark = pl.spark()
        active = active_specs(pl.specs(), day)
        meta = {}
        if active:
            units = spark.read.parquet(str(d / "exposure_table.parquet"))
            snap, summary = stage_unit_metrics(spark, Path(pl.data_root), active, day, units)
            store.write_df(snap, d / "unit_metrics.parquet")
            spark.catalog.clearCache()
            n = spark.read.parquet(str(d / "unit_metrics.parquet")).count()
            meta |= {
                "unit_day_rows": n,
                "metric_rows_read": summary["metrics"]["rows_read"],
                "duplicates_removed": summary["metrics"]["duplicates_removed"],
            }
        else:
            summary = {"experiments": 0}
        store.write_json(summary, d / "unit_metrics.json")
        checks = _raw_checks(pl, spark, "metrics", day)
        meta["seconds"] = round(time.monotonic() - t0, 2)
        yield dg.MaterializeResult(metadata=meta)
        yield from _check_results(context, pl, "metrics", checks)

    @dg.asset(
        partitions_def=parts,
        deps=[unit_metrics],
        group_name="analysis",
        kinds={"spark", "parquet"},
        required_resource_keys={"pipeline"},
    )
    def suffstats(context):
        """Per (experiment, variant, metric, as-of day): n and the sums the statistics need."""
        pl: Pipeline = context.resources.pipeline
        t0 = time.monotonic()
        day = _date(context)
        d = pl.run_dir(day)
        spark = pl.spark()
        rows = []
        if active_specs(pl.specs(), day):
            rows = stage_suffstats(spark.read.parquet(str(d / "unit_metrics.parquet")))
        store.write_parquet(spark, rows, SUFFSTATS_SCHEMA, d / "suffstats.parquet")
        return dg.MaterializeResult(
            metadata={"rows": len(rows), "seconds": round(time.monotonic() - t0, 2)}
        )

    @dg.asset(
        partitions_def=parts,
        deps=[suffstats],
        group_name="analysis",
        kinds={"parquet", "postgres"},
        required_resource_keys={"pipeline"},
    )
    def experiment_results(context):
        """Results rows (Welch, delta method, CUPED, SRM, mSPRT, guardrails) for every as-of
        day; results.parquet, summary.json and the Postgres results table."""
        pl: Pipeline = context.resources.pipeline
        t0 = time.monotonic()
        day = _date(context)
        d = pl.run_dir(day)
        spark = pl.spark()
        specs = pl.specs()
        ss = sorted(_read_rows(spark, d / "suffstats.parquet"), key=_suffstats_order)
        results = analyze_all(specs, ss, Options(alpha=pl.alpha, mde_rel=pl.mde))
        store.write_parquet(spark, results, RESULTS_SCHEMA, d / "results.parquet")
        summary = {"run_date": day.isoformat()}
        for part in ("exposure_table", "unit_metrics"):
            summary |= store_json(d / f"{part}.json")
        summary.pop("units", None)
        summary |= {
            "suffstats_rows": len(ss),
            "results_rows": len(results),
            "experiments": {
                s.key: experiment_summary(s, results, day) for s in specs if s.as_of_dates(day)
            },
        }
        store.write_json(summary, d / "summary.json")
        loaded = store.write_postgres(results, pl.database_url) if pl.database_url else 0
        return dg.MaterializeResult(
            metadata={
                "rows": len(results),
                "postgres_rows": loaded,
                "experiments": len(summary["experiments"]),
                "seconds": round(time.monotonic() - t0, 2),
            }
        )

    @dg.asset(
        partitions_def=parts,
        deps=[experiment_results],
        group_name="checks",
        check_specs=_check_specs("srm_checks", ["srm"]),
        required_resource_keys={"pipeline"},
    )
    def srm_checks(context):
        """SRM verdict per experiment and as-of day; sets results.trust_status."""
        pl: Pipeline = context.resources.pipeline
        day = _date(context)
        d = pl.run_dir(day)
        rows = _read_rows(pl.spark(), d / "results.parquet")
        verdicts = trust.srm_verdicts(rows)
        updated = trust.write_postgres(verdicts, pl.database_url) if pl.database_url else 0
        store.write_json(_jsonable(verdicts), d / "srm_checks.json")
        last = trust.latest(verdicts)
        bad = [v for v in last if v["untrusted"]]
        mv = [
            v["experiment_key"] for v in last if v["multi_variant_rate"] > trust.MULTI_VARIANT_WARN
        ]
        yield dg.MaterializeResult(
            metadata={
                "untrusted_experiments": [v["experiment_key"] for v in bad],
                "multi_variant_above_0.1pct": mv,
                "postgres_rows_updated": updated,
            }
        )
        desc = (
            "SRM on "
            + ", ".join(
                f"{v['experiment_key']} (p={v['srm_p_value']:.2g}, {v['units']})" for v in bad
            )
            + ": results marked untrusted"
            if bad
            else f"no SRM on the latest day of {len(last)} experiments"
        )
        if bad:
            pl.alert("warn", f"SRM for {context.partition_key}: results untrusted",
                     {"partition": context.partition_key, "description": desc})  # fmt: skip
        yield dg.AssetCheckResult(
            check_name="srm",
            passed=not bad,
            severity=dg.AssetCheckSeverity.WARN,
            description=desc,
            metadata={"latest": _jsonable(last)},
        )

    @dg.asset(
        partitions_def=parts,
        deps=[experiment_results],
        group_name="checks",
        check_specs=_check_specs("guardrail_checks", ["guardrails"]),
        required_resource_keys={"pipeline"},
    )
    def guardrail_checks(context):
        """Guardrail status of every treatment variant on each experiment's latest day."""
        pl: Pipeline = context.resources.pipeline
        day = _date(context)
        d = pl.run_dir(day)
        g = trust.guardrails(_read_rows(pl.spark(), d / "results.parquet"))
        store.write_json(_jsonable(g), d / "guardrail_checks.json")
        failing = [x for x in g if x["status"] == "FAIL"]
        counts = {s: sum(x["status"] == s for x in g) for s in ("PASS", "FAIL", "INCONCLUSIVE")}
        yield dg.MaterializeResult(metadata=counts)
        desc = (
            "guardrail FAIL: "
            + ", ".join(f"{x['experiment_key']}/{x['variant']} {x['metric']}" for x in failing)
            if failing
            else f"{counts}"
        )
        if failing:
            pl.alert(
                "warn",
                f"guardrail failed for {context.partition_key}",
                {"partition": context.partition_key, "failing": _jsonable(failing)},
            )
        yield dg.AssetCheckResult(
            check_name="guardrails",
            passed=not failing,
            severity=dg.AssetCheckSeverity.WARN,
            description=desc,
            metadata={"guardrails": _jsonable(g)},
        )

    return [
        raw_exposures,
        raw_metrics,
        exposure_table,
        unit_metrics,
        suffstats,
        experiment_results,
        srm_checks,
        guardrail_checks,
    ]


def store_json(path: Path) -> dict:
    import json

    return json.loads(Path(path).read_text())


ANALYSIS_ASSETS = (
    "exposure_table",
    "unit_metrics",
    "suffstats",
    "experiment_results",
    "srm_checks",
    "guardrail_checks",
)
