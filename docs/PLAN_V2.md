# abplatform v2 plan (phases 12–18)

Written 2026-12-13 at HEAD `67bd937` (end of phase 11 plus the D68/D69 cleanup). Decisions behind it: [DECISIONS.md](DECISIONS.md) D70–D75. Working rules are unchanged ([CLAUDE.md](../CLAUDE.md)): one phase at a time, tests with the code, no number without a saved raw output, stop and report at the end of each phase.

## Goal

Make the analysis path smaller, easier to read and easier to run, without losing the correctness evidence v1 built:

- **SQL replaces PySpark:** the row-level analysis runs as plain `.sql` files in DuckDB over the sink's Parquet.
- **Airflow replaces Dagster**, with the same behaviour.
- **PySpark, the JRE and Dagster leave the stack.** Before that happens, the "before" numbers are recorded.
- The platform gains what an outside service needs to use it: a public Go module path, a pricing integration kit, and monitoring on k3d.

## What v2 changes

1. **Analysis moves from PySpark to SQL.** DuckDB reads the sink's hourly Parquet (`data/exposures`, `data/metrics`; never `data/late`). All row-level work runs in plain `.sql` files:
   - dedupe by `event_id`;
   - the exposure table;
   - per-unit metrics;
   - per-variant sufficient statistics;
   - the scorecard: Welch effects for mean metrics, delta method for ratio metrics, standard errors, Welch degrees of freedom, CIs, and the SRM χ² statistic.

   Python handles only what SQL can't:
   - distribution functions: t/normal quantiles and CDFs, and the χ² survival function;
   - CUPED, mSPRT and Benjamini–Hochberg, which the existing numpy library in `analysis/stats` computes from the SQL sums.
2. **`analysis/stats` becomes the reference implementation.** It stops being the production path for the core scorecard, and the SQL results are tested against it.
3. **Orchestration moves from Dagster to Apache Airflow 3.x**, with the same behaviour:
   - daily UTC runs, with a full recompute per date;
   - idempotent backfills;
   - a late-data re-run when input files change;
   - blocking checks (freshness, schema);
   - warning-only checks (volume, duplicates, SRM, guardrail);
   - webhook alerts.
4. **PySpark, the JRE and Dagster leave the stack entirely** (phase 14).
5. **CUPED and mSPRT stay as "advanced" columns**, off the critical path. The headline scorecard is per-variant metrics, CIs and the SRM gate (D73).
6. **Unchanged:**
   - the Go assignment service and SDK, Kafka (Redpanda), the Parquet sink, the Go guardrails job and the Go results API;
   - the React dashboard (phase 15 changes its layout, not its stack);
   - the simulator and validation suite, and the real datasets.
7. **New later in v2:**
   - a pricing integration kit, so a separate Go fare service (another repo) can A/B test two surge-pricing rules with the SDK;
   - monitoring on k3d with Prometheus and Grafana;
   - a fix for the Go module path, so `go get github.com/yluoc/experimentation_platform/sdk/go` works.

## Measure before you remove

The rule: nothing is deleted until its "before" number is in `docs/results/`, from a command actually run. The numbers below are the ones the v2 write-up will compare.

Measured at HEAD `67bd937` on 2026-12-14 (UTC), with only docs changed in the working tree. Raw files: [`results/v2/before/`](results/v2/before/).

| Number | Before (v1, Spark + Dagster) | Raw file | Notes |
|---|---|---|---|
| `pipeline` image size | **2.1 GB** (`docker image ls`); 660,711,696 B content size (`docker image inspect`) | [v2/before/images.txt](results/v2/before/images.txt) | Phase 7 measured 1.96 GB ([phase7-demo.txt](results/phase7-demo.txt)); phases 10–11 added to the image. The Go images are 27.3–39.7 MB. |
| Trivy, `pipeline` image libraries | **83 (HIGH 79, CRITICAL 4)**, all in jars bundled in the PySpark wheel | [v2/before/trivy.txt](results/v2/before/trivy.txt) | Phase 7: 82. Trivy 0.77.0; the count drifts with the vulnerability DB, so phase 14 scans "after" with the same DB day if possible. |
| Trivy, `pipeline` image OS packages (gating) | **11 HIGH**, so `make scan` exits 2 | [v2/before/trivy.txt](results/v2/before/trivy.txt) | Debian 12 fixes published after the cached `apt-get upgrade` layer (image built 2026-12-06): util-linux family, libc, libdbus. Not Spark-related. A `--no-cache` rebuild should clear them. Phase 14 must build both "before" and "after" from scratch on the same day to compare fairly. |
| Go images, Trivy | 0 findings (assignment, sink, resultsapi) | [v2/before/trivy.txt](results/v2/before/trivy.txt) | |
| `make demo` wall time (images built) | **217 s** (script), 218 s (wall): replay 26 s, sink drain 81 s, register + Dagster job 95 s | [v2/before/demo.txt](results/v2/before/demo.txt) | Supersedes [datasets/demo.txt](results/datasets/demo.txt) (231 s at `8e8a898`) as the "before". |
| `make test` wall time | **213 s**; Python 169 passed / 9 skipped (174 s of it), Vitest 40 passed | [v2/before/make-test.txt](results/v2/before/make-test.txt) | Unit tests only (no `ABP_TEST_*` env). |
| Analysis runtime, full Criteo (14.68M events), Spark | **155.4 s** median of 3 (8 GB driver, 64 shuffle partitions), peak RSS 10.47 GiB; SQL 6.7 s, 7.69 GiB (19.1 s, 2.25 GiB with a 2 GB DuckDB limit) | [v2/analysis-bench.txt](results/v2/analysis-bench.txt), [v2/analysis-bench-memlimit.txt](results/v2/analysis-bench-memlimit.txt) | Measured in phase 12. The 214 s in PROGRESS phase 11 had no raw file and is superseded. |
| Analysis runtime, demo data, Spark | Hillstrom 18.5 s, Cookie Cats 20.9 s, Criteo 5% 24.9 s; SQL 1.9 / 2.8 / 2.3 s | [v2/analysis-bench.txt](results/v2/analysis-bench.txt) | Per dataset, a fresh process each, start-up included. |
| CI job durations | `ci.yml` 14 min 12 s (`lint-test` 849 s), `images.yml` 10 min 59 s (last v1 runs, fetched in phase 14) | [v2/before/ci.txt](results/v2/before/ci.txt) | The "after" run needs a push. |
| SQL vs Spark parity | n/a (new) | [v2/parity.txt](results/v2/parity.txt) | Phase 12: 8 cases, largest difference 1.7e-12 relative. |
| Real data vs pandas reference | 187/187 fields (Spark) | [datasets/check_*.txt](results/datasets/) | SQL engine: 187/187 too ([v2/datasets/check_*.txt](results/v2/datasets/)). |

## Phases

Each phase ends as usual: `docs/PROGRESS.md` updated, `make test` passes, then stop and report.

### Phase 12: SQL analysis engine (DuckDB) and parity with the reference

Build `analysis/sql/` (one `.sql` file per stage: events, exposure table, unit metrics, suffstats, scorecard) and `analysis/sqlengine.py`, which:
- runs the stages;
- writes the same per-stage Parquet outputs, with the same atomic swap (`analysis/store.py`);
- calls Python only for distribution functions and the advanced columns.

PySpark and Dagster stay, so the two engines can be compared. The CLI gets `--engine sql|spark` (default `spark` for now). DuckDB is pinned in the main dependencies.

**Definition of done:**
- **Parity tests:** both engines produce every `RESULT_COLUMNS` field on the same Parquet. The tolerances are tiered (D74):
  - integers match exactly;
  - sufficient statistics and means within 1e-9 relative;
  - every other float within 1e-7 relative, or 1e-12 absolute near zero;
  - the report gives the largest observed difference per column, so the margin is visible. They cover the simulator fixtures and the three dataset fixtures, plus:
  - duplicate `event_id`s;
  - multi-variant units;
  - an ignored `late/` file;
  - an empty day;
  - an experiment without a pre-period.
- Per-stage SQL unit tests on hand-written Parquet with hand-computed answers.
- `make datasets-check` passes with the SQL engine. Output goes to `docs/results/v2/`; the Spark files stay as they are.
- `make bench-analysis`: Spark vs SQL on full Criteo and on the demo data, 3 runs each, plus peak RSS, saved to `docs/results/v2/analysis-bench.txt` with the machine header.

**Measure before removal:** the Spark side of the benchmark above is the "before" analysis runtime. Results must keep the `as_of_date` grain: one row per (experiment, variant, metric, as_of_date), since each run recomputes every daily snapshot and mSPRT needs every look.

### Phase 13: Airflow replaces Dagster

The pipeline logic moves into a plain `pipeline/` package with no Airflow imports. Airflow runs from its own image, built `FROM` the official `apache/airflow` image for the pinned version (D75). It reuses (moves, not copies) `quality.py`, `trust.py`, `fingerprint.py`, `registry.py` and `alerts.py`. `airflow/dags/` holds thin DAGs over it:
- a daily DAG;
- a late-data DAG that runs every 30 minutes.

Fingerprints move to Postgres (migration `0006_pipeline_runs.sql`). Compose gets an `airflow` service on :8080; Redpanda Console moves off :8080. The phase 5 demo comes back as a minimal simulator config (`simulator/configs/pipeline.toml`) and a `make pipeline-demo` target, which runs the 14-day simulated run with late data through Airflow.

**Definition of done:**
- **Unit tests:** `pipeline/` is tested without Airflow.
- **DAG import test:** DagBag loads with no import errors and the expected task ids and dependencies.
- **Integration test** (needs `make up`): two dates run with `dag.test()`, then a late file in the first date. The late-data DAG re-runs both dates, and results change only where expected.
- **Backfill:** `make backfill START= END=` uses the real Airflow 3 CLI. A re-run is byte-identical apart from `computed_at`.
- **Demo:** `deploy/demo.sh` runs the DAG.
- **Write-up:** a mapping table, Dagster feature → Airflow equivalent → covering test.

**Measure before removal:** the Airflow run of the demo dates, saved in the shape of `docs/results/phase5-pipeline/` under `docs/results/v2/airflow-pipeline/`. See the open question on `pipeline-demo` below.

### Phase 14: remove PySpark and Dagster; images, compose, Helm, CI; measure

**Status: done** (2026-12-14). Results: [results/v2/before-after.md](results/v2/before-after.md); PROGRESS phase 14; D79.

**First:** the "before" numbers are already in `docs/results/v2/before/` (measured 2026-12-14). Rebuild the v1 image with `--no-cache` on the same day as the "after" build, so the OS-package findings compare fairly (see the table above).

**Then remove:**
- the `--engine` switch, `analysis/jobs/`, and the Spark parts of `analysis/store.py`;
- `orchestration/` and `deploy/dagster.yaml`;
- the `pyspark`, `dagster` and `dagster-webserver` dependencies;
- the JRE in `pipeline.Dockerfile`.

Keep the parity fixtures and their expected outputs as golden files. Update everything else that used the removed code:
- `validation/`: §6, and `validation/tests/test_fastpath.py`, which today asserts the numpy fast path equals Spark and must assert it equals the SQL engine instead;
- `datasets/`, `deploy/*.sh`, the Makefile, `conftest.py` and `.dockerignore`;
- Helm: Airflow replaces `templates/dagster.yaml`;
- CI: no JDK or Spark steps, and a DAG import test.

**Definition of done:**
- `rg -i 'spark|dagster|jre|jdk'` hits only history: DECISIONS, PROGRESS, earlier results files, and PLAN_V2's own history.
- `make chart-check` and `make k3d-up` pass (`docs/results/v2/k3d.txt`).
- The `pipeline` image is gated on libraries too; any finding that remains is listed, with D51 updated.
- `docs/results/v2/before-after.md` links every number to its raw file.

### Phase 15: results schema, API and dashboard for v2

**Status: done** (2026-12-14). PROGRESS phase 15; D80.

**Changes:**
- **Metric direction:** `direction` (`higher_is_better | lower_is_better | neutral`) in `analysis/metrics.py`, replacing `harmful`, so there is one field. A metric catalogue table in Postgres (migration `0007_metric_catalog.sql`) is loaded from that one source.
- **Results API:** adds direction, engine/version provenance and the input fingerprint. Fields are added, never renamed.
- **Dashboard scorecard:** leads with control mean, treatment mean, relative lift with a CI bar, p-value, and a direction-aware colour.
- **Advanced section:** CUPED and always-valid p move into a collapsed section, which still says "CUPED not applicable" (D62). The SRM banner still blocks.
- **"How this was computed" panel:** run date, window, engine, fingerprint, last run status, and links to the SQL files.

**Definition of done:**
- API tests for every new field.
- Vitest for direction colouring and the Advanced section.
- Playwright reads both the page and the results table, and compares every number shown for the three real datasets.
- New screenshots under `docs/screenshots/`.

### Phase 16: observability on k3d

**Status: done** (2026-12-14). Results: [results/v2/alerts/](results/v2/alerts/), [results/v2/grafana/](results/v2/grafana/), [results/v2/monitoring/](results/v2/monitoring/); PROGRESS phase 16; D81.

**Changes:**
- **Monitoring stack:** `deploy/monitoring/` installs kube-prometheus-stack (pinned) in the `monitoring` namespace, with laptop-sized limits. It stays separate from the abplatform chart so it can move to its own repo.
- **Scraping:** ServiceMonitors or PodMonitors behind `metrics.serviceMonitor.enabled`. The existing scrape annotations keep working when monitoring is off.
- **Staleness gauge:** `abp_results_latest_run_timestamp_seconds`, from `pipeline_runs`. The results API also exposes the last pipeline run's status from `pipeline_runs`, which drives the "pipeline run failed" alert.
- **Alerts:** PrometheusRules with one runbook per alert in `docs/runbooks/`, using the real metric names. They are tested with `promtool test rules`, which also runs in CI. Only alerts with a metric that is actually scraped in the cluster are kept: sink consumer lag growing, sink dead-letter rate > 0, results stale > 26 h, and a pipeline run failed. Dropped, because nothing in the cluster measures them: SDK dropped exposures (the SDK's counter lives in app processes, and no pod in the chart runs the SDK), assignment config push errors (the gRPC stream has no metrics, D50), and guardrail job not checkpointing (the guardrails job is not in the Helm chart).
- **Grafana:** a dashboard in a sidecar-provisioned ConfigMap. Every panel must return data during a demo.
- **SLOs:** a section in DESIGN.md.

**Definition of done:**
- the demo runs on k3d, with Grafana screenshots;
- one alert is triggered on purpose, and its payload and timing are saved to `docs/results/v2/alerts/`;
- `docs/runbooks/README.md` exists.

### Phase 17: module path fix and the pricing integration kit

**Status: done** (2026-12-14). Results: [results/v2/pricing/](results/v2/pricing/), [results/v2/module-path/](results/v2/module-path/); PROGRESS phase 17; D82.

**Part A: module path (D10).**
- Every Go module becomes `github.com/yluoc/experimentation_platform/<dir>`. That covers the module declarations, imports, `go.work`, `buf.gen.yaml` `go_package`, the Dockerfiles, the Makefile and the golangci config.
- An outside-module test builds a throwaway module with a `replace` to `sdk/go` and calls `GetVariant`.
- `sdk/go/README.md` gives the import line and explains `sdk/go/vX.Y.Z` tags.

**Part B: pricing kit.**
- `docs/INTEGRATION_PRICING.md`: the contract for unit type `rider` and experiment `surge_rule_v1`. It covers the payload schema, when to call `GetVariant`, the metric events, the metrics to analyse, and the no-config fallback.
- The pricing metrics go into `analysis/metrics.py` with a direction, plus SQL tests.
- `examples/pricing-sim/` (Go): uses the real SDK, with a seeded demand model and a known true effect.
- `make pricing-demo`.

**Definition of done:**
- `make proto-check lint test bench` pass, and the bench is unchanged against [phase1-bench.txt](results/phase1-bench.txt).
- In the pricing demo, the CIs contain the true effects and SRM passes.
- An A/A run over 200 seeds reports its false-positive rate with a CI.
- Everything is saved under `docs/results/v2/pricing/`.

### Phase 18: docs refresh

**Status: done** (2026-12-14). `make docs-check` passes on the README; PROGRESS phase 18.

- **README:** the summary, the mermaid diagram, the results table with the v2 numbers, quick start, design highlights and known limitations.
- **`make docs-check`:** every number in the README results tables must appear in its linked raw file.
- **DESIGN.md:** §9 and §13 rewritten for SQL and Airflow, with the v1 reasoning kept as history.
- **Other docs:** a phase 12–18 entry in AI_USAGE, RESUME_BULLETS rewritten from measured numbers, and PROGRESS updated.

**Definition of done:** `make docs-check` passes, and every phase 12–18 entry in PROGRESS says how to run it.

### Later (outside this repo's phases): the real pricing A/B test

Once the fare service (Project 1) and the NYC TLC trip replay (Project 2) exist, the pricing-sim is replaced with real traffic on the same k3d cluster and Kafka. Results go to `docs/results/v2/pricing-real/`.

## Open questions: decided 2026-12-13

These were found while writing the plan, where the current code contradicted the v2 prompts. The decisions are folded into the phases above.

1. **The phase 13 demo.** `make pipeline-demo`, `deploy/pipeline-demo.sh` and `simulator/configs/` were removed in D69, so the repo can no longer generate `docs/results/phase5-pipeline/`. **Decided:** restore a minimal simulator config for the Airflow demo (phase 13), so `docs/results/v2/airflow-pipeline/` has the same shape as the phase 5 output.
2. **Scorecard grain.** **Decided:** the SQL keeps one row per (experiment, variant, metric, **as_of_date**), as v1 does (D27). mSPRT needs every look.
3. **Parity tolerance.** v1 measured up to 5.4e-10 relative on p-values from summation order alone (D33). **Decided:** relax it with tiers (D74). Sums and means stay at 1e-9 relative; every other float gets 1e-7 relative or 1e-12 absolute. The phase 12 report gives the observed maximum per column. Variances in SQL still follow `analysis/stats/moments.py` and its precision guard.
4. **`validation/tests/test_fastpath.py`.** **Decided:** phase 14 ports it to compare the fast path with the SQL engine, in place of Spark.
5. **Alerts with nothing to measure.** **Decided:** drop them (phase 16). They are SDK dropped exposures, assignment config push errors, and guardrail job not checkpointing. Phase 16 keeps the alerts whose metrics are scraped in the cluster.
6. **"A pipeline run failed".** **Decided:** this comes from `pipeline_runs`, exposed by the results API next to the staleness gauge.
7. **Airflow's dependencies.** **Decided:** Airflow uses its own image, built `FROM` the official `apache/airflow` image for the pinned version, with no uv dependency group in the main `pyproject.toml` (D75).
8. **SDK module path.** The module is `sdk/go` today but declared as `abplatform/sdk`. The new path is `github.com/yluoc/experimentation_platform/sdk/go`, with tags `sdk/go/vX.Y.Z` (phase 17). This one needed no decision.
