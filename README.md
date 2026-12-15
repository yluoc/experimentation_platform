# abplatform: an experimentation platform (feature flags + A/B analysis)

abplatform assigns users to experiments and measures the result, end to end:

- **Assignment.** A Go SDK evaluates feature flags locally, from a config snapshot pushed over gRPC: deterministic xxHash64 bucketing, mutually exclusive layers, targeting and holdouts, no network call per check. Install it with `go get github.com/yluoc/experimentation_platform/sdk/go`.
- **Events.** Exposures and metric events go as Protobuf through Kafka (Redpanda) into hourly Parquet.
- **Analysis.** Plain DuckDB SQL files reduce the events to per-variant sufficient statistics and the scorecard: Welch, delta method, SRM. A small numpy library adds CUPED, always-valid mSPRT p-values and Benjamini–Hochberg. Apache Airflow runs it daily, with backfills, late-data re-runs and data-quality checks.
- **Results.** A Go API and a React dashboard show scorecards with CIs, guardrails and an SRM banner. The admin UI refuses unsafe ramps.
- **Safety and operations.** A streaming guardrail job stops clearly harmful experiments. The stack runs on k3d with Helm, monitored by Prometheus and Grafana, with alerts and runbooks.
- **Proof.** A simulator with known true effects checks the statistics. Three public A/B datasets are replayed end to end, and an example pricing service A/B tests two surge rules through the real SDK.

```mermaid
flowchart LR
  op([operator]) -- admin HTTP --> AS[assignment service<br/>Go]
  AS <--> PG[(Postgres<br/>configs, results)]
  AS -- "gRPC config push" --> SDK[Go SDK in the app<br/>local evaluation]
  SDK -- exposures --> K[[Redpanda / Kafka]]
  APP([app / fare service / simulator]) -- metric events --> K
  K --> SINK[sink<br/>Kafka → Parquet]
  SINK --> PQ[(hourly Parquet)]
  PQ --> DAG[Airflow DAG<br/>DuckDB SQL → numpy stats]
  DAG --> PG
  PG --> RAPI[results API<br/>Go] --> UI[React dashboard]
  K --> GR[guardrail job<br/>auto-kill] --> AS
  PROM[Prometheus + Grafana] -. scrape, alert .-> AS & SINK & RAPI
```

## Results

Each number links to the raw output it was copied from, and `make docs-check` verifies that it appears there. More results, with their methods, are in [docs/RESULTS.md](docs/RESULTS.md). Measured on an AMD Ryzen 9 7845HX (12 cores), 15 GB RAM, WSL2.

| What | Measured | Source |
|---|---|---|
| SDK evaluation (`GetVariant`, 100 running experiments) | **54.1 ns/op**, 0 allocations; **20.3M evals/s on one core** | [phase1-bench.txt](docs/results/phase1-bench.txt) |
| Config propagation (admin change → installed in a connected SDK) | **p50 14.0 ms, p99 15.8 ms** | [phase1-bench.txt](docs/results/phase1-bench.txt) |
| Sink throughput (Kafka → Parquet, commit after fsync) | **779k–789k events/s** | [phase2-pipeline.txt](docs/results/phase2-pipeline.txt) |
| Analysis, full Criteo (14.68M events): PySpark vs DuckDB SQL | **155.4 s → 6.7 s** | [analysis-bench.txt](docs/results/v2/analysis-bench.txt) |
| SQL engine vs an independent pandas analysis of the raw data | Hillstrom **88/88**, Cookie Cats **33/33**, Criteo **33/33** fields match; max relative difference 1.68e-13 | [v2/datasets/check_*.txt](docs/results/v2/datasets/) |
| A/A false-positive rate at α = 0.05 (2,000 simulated tests) | sessions **0.041 [0.032, 0.050]**; revenue 0.053; CTR 0.051 | [aa.json](docs/results/validation/aa.json) |
| CUPED (sessions, 14-day pre-period) | variance **−43.8%**; users for 80% power **149,848 → 84,177** | [n80.json](docs/results/validation/n80.json), [power.json](docs/results/validation/power.json) |
| Daily peeking, A/A, 28 looks | naive **0.173** vs always-valid mSPRT **0.004** | [peeking.json](docs/results/validation/peeking.json) |
| Guardrail auto-kill (errors 1% → 5%) | stopped in **p50 3,981 ms, p95 6,031 ms**; false kills 0.001 per experiment-day | [ttk.txt](docs/results/guardrails/ttk.txt), [offline.txt](docs/results/guardrails/offline.txt) |
| `pipeline` image after removing PySpark and the JRE | **2.1 GB → 997 MB**; fixable HIGH/CRITICAL findings **83 → 0** | [before/images.txt](docs/results/v2/before/images.txt), [after/images.txt](docs/results/v2/after/images.txt), [before/trivy.txt](docs/results/v2/before/trivy.txt), [after/trivy.txt](docs/results/v2/after/trivy.txt) |
| `make demo` (3 real datasets, 1.81M events through Kafka and Airflow) | v1 **218 s** → v2 **147 s** | [before/demo.txt](docs/results/v2/before/demo.txt), [after/demo.txt](docs/results/v2/after/demo.txt) |
| Alert drill on k3d (`PipelineRunFailed`) | firing **+25 s** after the failure, at the webhook **+41 s** | [timeline.txt](docs/results/v2/alerts/timeline.txt) |

### Pricing kit: true vs measured

`make pricing-demo` runs 40,000 simulated riders, each priced by the real SDK, through Kafka, the sink and Airflow. The treatment surge rule raises fares 8% and lowers booking probability by 2 pp. Every CI contains the true effect, and SRM passes.

| Metric | True effect | Measured | 95% CI | Source |
|---|---|---|---|---|
| `booking_conversion` | −2.00 pp | **−2.15 pp** | [−2.72, −1.57] pp | [pricing/demo.txt](docs/results/v2/pricing/demo.txt) |
| `fare_per_trip` | +8.00% | **+8.43%** | [+7.07%, +9.78%] | [pricing/demo.txt](docs/results/v2/pricing/demo.txt) |
| `revenue_per_rider` (primary) | +0.80% | +0.48% | [−2.18%, +3.14%] | [pricing/demo.txt](docs/results/v2/pricing/demo.txt) |
| `cancellation_rate` (guardrail) | 0 | −0.28 pp | [−0.90, +0.34] pp | [pricing/demo.txt](docs/results/v2/pricing/demo.txt) |

40,000 riders are too few to detect the +0.8% revenue effect; the CI contains it.

## Quick start

Needs Docker with Compose v2, `make`, Go 1.26+, [uv](https://docs.astral.sh/uv/) and Node 22+.

```bash
git clone https://github.com/yluoc/experimentation_platform.git && cd experimentation_platform
make up                 # Postgres + Redpanda
make pricing-demo       # pricing kit end to end (~90 s), no download needed
make datasets && make demo   # the 3 real datasets (needs a Kaggle token in .env), ~150 s
make lint test          # unit tests: Go, Python, TypeScript, Airflow DAGs
make help               # every target
```

The dashboard is at http://localhost:8091/ and Airflow at http://localhost:8080/. On Kubernetes, run `make k3d-up && make monitoring-up && make k3d-demo`; the dashboard is then at http://localhost:8088/ and Grafana is port-forwarded.

## Repo layout

| Path | What |
|---|---|
| `sdk/go/` | Go SDK: local evaluation, exposure logging, `Track` ([README](sdk/go/README.md)) |
| `assignment/` | config store, admin API, gRPC config stream, migrations |
| `sink/`, `replay/` | Kafka → Parquet sink; dataset replay |
| `analysis/` | `sql/` (the six DuckDB stages), `stats/` (numpy reference library) |
| `pipeline/`, `airflow/dags/` | orchestration steps (no Airflow imports) and the thin DAGs |
| `guardrails/` | streaming guardrail job and auto-kill |
| `resultsapi/`, `dashboard/` | Go results API, React dashboard |
| `simulator/`, `validation/`, `datasets/` | synthetic traffic, validation suite, real-dataset adapters |
| `examples/pricing-sim/` | example fare service using the SDK |
| `deploy/` | compose, Dockerfiles, Helm chart, monitoring, demo scripts |

## Design highlights

The full design is in [docs/DESIGN.md](docs/DESIGN.md), and each non-obvious choice is in [docs/DECISIONS.md](docs/DECISIONS.md).

- **Local evaluation.** The SDK holds an immutable snapshot, so the assignment service is never on the request path. If it goes down, SDKs keep their last good config.
- **Safe ramping.** While an experiment runs, the only allowed change is adding buckets. Anything that would move a user between variants is refused with a 409.
- **Idempotent sink.** Offsets are committed only after the Parquet file is fsynced and renamed, so a crash replays to identical files. Duplicates are removed by `event_id` in the analysis.
- **SQL for rows, Python for distributions.** Row work and closed-form arithmetic live in readable `.sql` files. Python adds only distribution functions, CUPED, mSPRT and BH, which are tested against scipy/statsmodels.
- **SRM blocks the scorecard.** Losing exposures unevenly can fake a win (+1.18 pp in an A/A test), so an SRM flag hides the result behind a banner.
- **Metric direction.** Each metric says whether higher, lower or neither is better, so the dashboard and guardrails know a bad move from a good one.

## Known limitations

- **Single node.** Postgres and Redpanda are single replicas, and the sink can't write to object storage yet.
- **mSPRT power.** It is safe under peeking but weak at the default τ (0.17 vs 0.74 power at +5%; D32).
- **SRM sensitivity.** At ~95k units per arm, a 1% exposure loss is caught only 16% of the time.
- **Freshness.** Freshness is judged from the newest hour partition, and there is no sink watermark. The 06:00 UTC results SLO has no direct alert, because Airflow isn't scraped.
- **The SQL engine's memory.** Full Criteo peaks at 7.69 GiB without a DuckDB memory limit.
- **No auth** on the admin or results APIs. No SDK release tag has been pushed yet.
- **The pricing demand model is synthetic.** It proves known effects are recovered, not anything about real riders.

## Docs

| Doc | For |
|---|---|
| [DESIGN.md](docs/DESIGN.md) | architecture, bucketing spec, analysis formulas, orchestration, monitoring |
| [DECISIONS.md](docs/DECISIONS.md) | the trade-offs, one entry per decision (D1–D82) |
| [RESULTS.md](docs/RESULTS.md) | validation, real datasets, pricing calibration |
| [INTEGRATION_PRICING.md](docs/INTEGRATION_PRICING.md) | how an external service uses the SDK |
| [runbooks/](docs/runbooks/README.md) | what to do when each alert fires |
| [AI_USAGE.md](docs/AI_USAGE.md) | what was AI-generated and how it was verified |
