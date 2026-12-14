# Project brief: `abplatform`, an experimentation platform (feature flags + A/B analysis)

You are a senior engineer building a portfolio-grade experimentation platform, modeled on the internal platforms at companies like Uber and Pinterest. It will be read by hiring managers and interviewers, so **correctness, measured numbers, and clear trade-off writing matter more than feature count.**

## What the system does
v2 re-scope (phases 12–18): see [`docs/PLAN_V2.md`](docs/PLAN_V2.md). Until a phase lands, the code still runs the v1 path it replaces. Phase 14 removed PySpark and Dagster; DuckDB SQL and Airflow are the only analysis engine and orchestrator.

1. **Assignment service + Go SDK:** deterministic hash-based bucketing, layers (mutually exclusive within a layer, independent across layers), targeting rules, holdouts. Configs live in Postgres and are pushed to SDKs, which evaluate flags **locally** (no network call per check).
2. **Event pipeline:** SDKs and apps emit exposure and metric events (Protobuf) → Kafka → Parquet files partitioned by date/hour.
3. **Analysis engine (SQL):** DuckDB runs plain `.sql` files over the sink's Parquet (`data/exposures`, `data/metrics`; never `data/late`) and does all row-level work and closed-form arithmetic: dedupe by `event_id`, the exposure table, per-unit metrics, per-variant sufficient statistics, and the scorecard (Welch effects for mean metrics, delta method for ratio metrics, SEs, Welch df, test statistics, SRM χ² statistic). Python does only what SQL can't: distribution functions (t/normal quantiles and CDFs, χ² survival function), plus CUPED, mSPRT and Benjamini–Hochberg, computed by the numpy stats library from the SQL sums. The headline scorecard is per-variant metrics, CIs and the SRM gate; CUPED and always-valid p are "advanced" columns, off the critical path.
4. **Reference stats library:** `analysis/stats` (pure numpy/scipy) is the test oracle the SQL engine is checked against, and computes the advanced columns.
5. **Orchestration:** an Apache Airflow DAG with daily UTC runs, full recompute per date, idempotent backfills, a late-data re-run when input files change, blocking checks (freshness, schema), warning-only checks (volume, duplicates, SRM, guardrail), and webhook alerts.
6. **Real-time guardrails:** a Go streaming job that stops clearly harmful experiments (auto-kill with safety rails).
7. **Results API + React dashboard:** scorecards with CIs, guardrails, SRM banner, experiment admin and safe ramping.
8. **Validation suite:** a simulator with known ground truth proves the statistics are correct (A/A false-positive rate ≈ α, injected effects recovered, CUPED variance reduction measured, peeking inflation shown, SRM bugs caught). Three real public datasets (Hillstrom, Cookie Cats, Criteo) are replayed end to end and checked against an independent pandas/scipy analysis.
9. **Later in v2:** a pricing integration kit (an external Go fare service A/B tests two surge-pricing rules with the SDK), Prometheus/Grafana monitoring on k3d, and a public Go module path so `go get github.com/yluoc/experimentation_platform/sdk/go` works.

## Tech stack (don't substitute without asking)
- **Go 1.22+** (modules declare 1.26, D10): assignment service, SDK, Kafka→Parquet sink, guardrails job, replay, results API. gRPC + Protobuf (`buf` for codegen). `pgx` for Postgres. `franz-go` for Kafka. `parquet-go` for Parquet.
- **Python 3.11+**: simulator, analysis (**DuckDB** via the `duckdb` Python package, pinned to an exact version; numpy, scipy), datasets, validation. Use `uv` for env management. `pytest` for tests.
- **Apache Airflow 3.x** for orchestration: pinned to an exact version, run from its own image built `FROM` the official `apache/airflow` image for that version (which ships with Airflow's constraints applied), plus this repo's `pipeline/` and `analysis/` packages. Airflow is **not** in the main uv environment (D75). LocalExecutor; Airflow metadata in its own Postgres database (`airflow`).
- **Postgres 16**, **Redpanda** (Kafka-compatible, single node) locally, via `docker compose`; k3d + Helm for Kubernetes; Prometheus + Grafana (kube-prometheus-stack) for monitoring (phase 16).
- **React + TypeScript + Vite** for the dashboard; a charting library such as Recharts.
- Hash: **xxHash64** (`github.com/cespare/xxhash/v2` in Go, `xxhash` in Python).
- **Removed in v2 (phase 14):** PySpark 3.5, the JRE and Dagster, after the SQL engine and Airflow were compared against them (golden files in `testdata/golden/analysis/`; `docs/results/v2/before-after.md`).

## Repo layout
```
abplatform/
  proto/              # .proto files, buf.yaml
  assignment/         # Go: config store, admin API, gRPC config stream, migrations/
  sdk/go/             # Go SDK: local evaluation, exposure logging, Track
  sink/               # Go: Kafka -> Parquet
  guardrails/         # Go: real-time guardrail job and auto-kill
  replay/             # Go: replays adapted datasets into Kafka or Parquet
  resultsapi/         # Go: serves analysis results to dashboard
  simulator/          # Python: synthetic traffic with ground truth
  analysis/           # Python: SQL engine runner + stats library
    sql/              #   DuckDB stages, one .sql file per stage (phase 12)
    stats/            #   pure numpy/scipy reference library
  pipeline/           # Python: orchestration steps with no Airflow imports (phase 13)
  airflow/dags/       # Python: thin Airflow DAGs over pipeline/ (phase 13)
  datasets/           # Python: real-dataset download, adapters, reference checks
  validation/         # Python: validation suite
  dashboard/          # React + TS
  examples/           # e.g. pricing-sim (phase 17)
  deploy/             # docker-compose.yml, docker/, helm/, monitoring/ (phase 16), k3d config
  testdata/           # golden vectors shared across languages
  docs/               # DESIGN.md, PLAN_V2.md, PROGRESS.md, DECISIONS.md, AI_USAGE.md, runbooks/, results/
  Makefile
```

## Working rules
1. **Work only on the current phase.** Don't build ahead. If you notice something a later phase needs, write it in `docs/PROGRESS.md` under "Notes for later".
2. **Tests come with the code.** Every package gets unit tests. Statistical code is checked against a reference implementation (scipy/statsmodels) or a closed-form example.
3. **Never invent numbers.** Every benchmark, latency, variance-reduction or error-rate figure in the docs must come from a command you actually ran. Save raw output under `docs/results/` and quote it with the command that produced it.
4. **Make every step reproducible.** One `make` target per phase (e.g. `make test`, `make bench`, `make validate`). Seed all randomness.
5. **Record decisions.** Any non-obvious choice (drop vs. block on backpressure, hash function, how to treat users seen in two variants) goes in `docs/DECISIONS.md` as: context → options → decision → consequence.
6. **Log AI usage honestly.** In `docs/AI_USAGE.md`, note what was generated with AI help and how it was verified (tests, reference implementations, A/A runs).
7. **Keep it small and readable.** Prefer the standard library. Ask before adding a dependency not in the stack above.
8. **At the end of each phase:** update `docs/PROGRESS.md` (what's done, how to run it, what's left, known issues), make sure `make test` passes, then **stop and report** with a short summary and the commands I should run to check it. Don't start the next phase.

## Definition of done for the whole project
- `make up && make demo` brings up the stack locally, runs simulated traffic, runs the analysis DAG, and opens a dashboard showing a real experiment result.
- `make validate` reproduces the validation report.
- `README.md` explains architecture, trade-offs and measured results, with numbers backed by files in `docs/results/`.
