# Project brief: `abplatform`, an experimentation platform (feature flags + A/B analysis)

You are a senior engineer building a portfolio-grade experimentation platform, modeled on the internal platforms at companies like Uber and Pinterest. It will be read by hiring managers and interviewers, so **correctness, measured numbers, and clear trade-off writing matter more than feature count.**

## What the system does
1. **Assignment service + Go SDK:** deterministic hash-based bucketing, layers (mutually exclusive within a layer, independent across layers), targeting rules, holdouts. Configs live in Postgres and are pushed to SDKs, which evaluate flags **locally** (no network call per check).
2. **Event pipeline:** SDKs and apps emit exposure and metric events (Protobuf) → Kafka → Parquet files partitioned by date/hour.
3. **Analysis engine:** PySpark computes per-unit and per-variant sufficient statistics; a pure-Python stats library computes results: Welch t-test, delta method for ratio metrics, CUPED, sample-ratio-mismatch (SRM) checks, and always-valid sequential p-values (mSPRT).
4. **Orchestration:** a Dagster DAG with daily partitions, idempotent backfills, freshness and data-quality checks.
5. **Results API + React dashboard:** scorecards with CIs, guardrails, SRM banner, experiment admin and safe ramping.
6. **Validation suite:** a simulator with known ground truth proves the statistics are correct (A/A false-positive rate ≈ α, injected effects recovered, CUPED variance reduction measured, peeking inflation shown, SRM bugs caught).

## Tech stack (don't substitute without asking)
- **Go 1.22+**: assignment service, SDK, Kafka→Parquet sink, results API. gRPC + Protobuf (`buf` for codegen). `pgx` for Postgres. `franz-go` for Kafka. `parquet-go` for Parquet.
- **Python 3.11+**: simulator, analysis (PySpark 3.5, numpy, scipy), Dagster. Use `uv` for env management. `pytest` for tests.
- **Postgres 16**, **Redpanda** (Kafka-compatible, single node) locally, via `docker compose`.
- **React + TypeScript + Vite** for the dashboard; a charting library such as Recharts.
- Hash: **xxHash64** (`github.com/cespare/xxhash/v2` in Go, `xxhash` in Python).

## Repo layout
```
abplatform/
  proto/              # .proto files, buf.yaml
  assignment/         # Go: config store, admin API, gRPC config stream
  sdk/go/             # Go SDK: local evaluation, exposure logging
  sink/               # Go: Kafka -> Parquet
  resultsapi/         # Go: serves analysis results to dashboard
  simulator/          # Python: synthetic traffic with ground truth
  analysis/           # Python: PySpark jobs + stats library (stats/ is pure numpy)
  orchestration/      # Python: Dagster definitions
  dashboard/          # React + TS
  deploy/             # docker-compose.yml, helm/, k3d config
  testdata/           # golden vectors shared across languages
  docs/               # DESIGN.md, PROGRESS.md, DECISIONS.md, AI_USAGE.md, results/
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
