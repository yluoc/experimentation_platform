# abplatform

An experimentation platform: feature flags with deterministic, layered bucketing evaluated locally in a Go SDK; a Protobuf → Kafka → Parquet event pipeline; a PySpark + numpy analysis engine (Welch t-test, delta method, CUPED, SRM, mSPRT); Dagster orchestration; and a results dashboard.

**Status:** phases 0–6 done (design, assignment service + Go SDK, event pipeline + simulator, analysis engine, validation suite, Dagster orchestration, results API + dashboard). See [docs/PROGRESS.md](docs/PROGRESS.md).

- Design: [docs/DESIGN.md](docs/DESIGN.md)
- Decisions: [docs/DECISIONS.md](docs/DECISIONS.md)
- AI usage: [docs/AI_USAGE.md](docs/AI_USAGE.md)
- Validation of the statistics: [docs/VALIDATION.md](docs/VALIDATION.md) (summary table at the top)

## Quick start

Requires Go 1.26+, [uv](https://docs.astral.sh/uv/), a JDK for PySpark (tested with OpenJDK 21), Node.js 22+ for the dashboard (tested with 26; the Makefile looks in `~/.local/opt/node/bin`, override with `NODE_BIN`), Docker with Compose, psql, and make.

```bash
make tools && uv sync   # pinned buf / protoc plugins / golangci-lint, Python env
make up && make migrate # Postgres 16 + Redpanda, apply schema
make lint test
make topics && make simulate-e2e   # ~4M simulated events through Kafka into hourly Parquet, checked against ground truth
make analyze-report                # simulate, run Spark + stats, write the Postgres results table, compare with ground truth
make validate                      # ~20,000 simulated experiments + one Kafka end-to-end check -> docs/results/validation (~25 min)
make pipeline-demo                 # 14-day simulated run through the Dagster pipeline, with late data -> docs/results/phase5-pipeline
make webhook & make dagster        # alert stub on :8765 and the Dagster UI on :3000 over that run
make backfill START=2026-11-25 END=2026-11-25   # re-run a day and every later materialized day
make dashboard-install && make dashboard-data   # simulated run + an SRM-faulted experiment -> Postgres results
make run-assignment & make run-resultsapi &     # admin API :8090, results API :8091
make dashboard                                  # http://localhost:5173
make dashboard-e2e                 # Playwright smoke test + screenshots -> docs/screenshots/
```

Results and measured numbers will be added here as phases complete. Every number will link to its raw output in `docs/results/`.
