# abplatform: an experimentation platform (feature flags + A/B analysis)

abplatform assigns users to experiments and measures the result, end to end.

- **Assignment.** A Go SDK evaluates feature flags **locally**, from a config snapshot pushed over gRPC. Bucketing is deterministic xxHash64, with mutually exclusive layers, targeting rules and holdouts, and no network call per check. Any Go service can import it: `go get github.com/yluoc/experimentation_platform/sdk/go`.
- **Events.** Exposure and metric events go as Protobuf through Kafka (Redpanda) into hourly Parquet.
- **Analysis.** Plain DuckDB SQL files reduce the events to per-variant sufficient statistics and the closed-form scorecard: Welch effects, delta-method ratio metrics, SRM χ². A small numpy/scipy library adds the distribution functions, CUPED, always-valid mSPRT p-values and Benjamini–Hochberg. Every metric declares its direction, so the scorecard says "better" or "worse", not only "significant".
- **Orchestration.** Apache Airflow runs this daily, with backfills, late-data re-runs and data-quality checks.
- **Results.** A Go results API and a React dashboard show scorecards with CIs, guardrails, an SRM banner and a "how this was computed" panel, plus an admin UI that refuses unsafe ramps.
- **Operations.** It runs on k3d with Helm, monitored by Prometheus and Grafana. Alerts go to a webhook, and each has a runbook.
- **Correctness.** A simulator with exact ground truth checks the statistics. Three public A/B tests (Hillstrom, Cookie Cats, Criteo uplift) replay through the whole pipeline and match an independent pandas analysis of the raw files.
- **Pricing kit.** An example fare service A/B tests two surge-pricing rules through the real SDK, and the platform recovers the effects that were put in.

```mermaid
flowchart LR
  op([operator]) -- admin HTTP --> AS[assignment service<br/>Go]
  AS <--> PG[(Postgres 16<br/>configs, results, pipeline_runs)]
  AS -- "gRPC WatchConfig<br/>(snapshot push)" --> SDK[Go SDK in the app<br/>local evaluation]
  SDK -- exposures --> K[[Redpanda / Kafka<br/>exposures.v1, metrics.v1]]
  APP([app, fare service, simulator]) -- metric events --> K
  K --> SINK[sink<br/>Go, Kafka → Parquet]
  SINK --> PQ[(hourly Parquet<br/>date=/hour=)]
  PQ --> DAG[Airflow daily DAG<br/>DuckDB SQL stages → numpy stats]
  DAG -- results, run status --> PG
  PG --> RAPI[results API<br/>Go]
  RAPI --> UI[React dashboard]
  UI -- "admin (proxied)" --> RAPI
  RAPI -. /api/admin .-> AS
  PROM[Prometheus] -. scrape .-> AS & SINK & RAPI & K
  PROM --> GRAF[Grafana]
  PROM -- alerts --> AM[Alertmanager] --> WH([webhook])
```

## Results

Every number links to the raw output it was copied from, and `make docs-check` verifies that each number in these tables appears in its linked file. Machine: AMD Ryzen 9 7845HX (12 cores / 24 threads), 15 GB RAM, Linux 6.6 on WSL2, Go 1.27.4; Postgres and Redpanda in Docker.

### Platform (v2)

| What | Measured | Source |
|---|---|---|
| SDK evaluation (`GetVariant`, 100 running experiments) | **54.1 ns/op** (median of 5 runs), 0 allocations; **20.3M evals/s on one core** | [phase1-bench.txt](docs/results/phase1-bench.txt) |
| SDK after the public module rename (same benchmarks, one core) | 54.5 / 50.7 / 55.8 ns at 1 / 10 / 100 experiments | [benchcmp.txt](docs/results/v2/module-path/benchcmp.txt) |
| Config propagation (admin POST → snapshot installed in a connected SDK, 100 publishes) | **p50 14.0 ms, p99 15.8 ms** | [phase1-bench.txt](docs/results/phase1-bench.txt) |
| Analysis runtime, full Criteo (14.68M events): v1 PySpark vs v2 DuckDB SQL | Spark **155.4 s**, peak RSS 10.47 GiB → SQL **6.7 s**, 7.69 GiB | [analysis-bench.txt](docs/results/v2/analysis-bench.txt) |
| SQL engine vs an independent pandas/scipy analysis of the raw CSVs | Hillstrom **88/88**, Cookie Cats **33/33**, Criteo **33/33** (and 33/33 on the 5% sample) fields within tolerance; largest relative difference 1.68e-13 | [v2/datasets/check_*.txt](docs/results/v2/datasets/) |
| SQL engine vs golden files frozen from v1 Spark | all cases pass, largest relative difference 1.71e-12 | [parity-golden.txt](docs/results/v2/parity-golden.txt) |
| Kafka path vs direct-to-Parquet path, real datasets | 2085/2085, 705/705 and 954/954 floats bit-identical | [kafka_vs_direct_*.txt](docs/results/v2/datasets/) |
| `pipeline` image before/after removing PySpark and the JRE | **2.1 GB → 997 MB**; fixable HIGH/CRITICAL library findings **83 → 0** | [before/images.txt](docs/results/v2/before/images.txt), [after/images.txt](docs/results/v2/after/images.txt), [before/trivy.txt](docs/results/v2/before/trivy.txt), [after/trivy.txt](docs/results/v2/after/trivy.txt) |
| `make demo` (3 real datasets, 1,806,757 rows through Kafka, sink, Airflow; images built) | v1 Spark + Dagster **218 s** → v2 SQL + Airflow **147 s** | [before/demo.txt](docs/results/v2/before/demo.txt), [after/demo.txt](docs/results/v2/after/demo.txt) |
| Alert drill on k3d (`PipelineRunFailed`, time after the run failed) | metric 0 at **+10 s**, alert firing **+25 s**, payload at the webhook **+41 s**, resolved at +220 s | [timeline.txt](docs/results/v2/alerts/timeline.txt) |
| Sink throughput (Kafka → zstd Parquet, fsync, commit after rename; 2M events, 3 runs) | **779k–789k events/s** | [phase2-pipeline.txt](docs/results/phase2-pipeline.txt) |

### Pricing kit: true vs measured effects

`make pricing-demo`: 40,000 simulated riders, each priced by the real SDK. They are split 50/50 into `surge_rule_v1`, plus an A/A experiment in a second layer. Events go through Kafka, the sink and an Airflow run. The treatment rule raises fares 8% and lowers booking probability by 2 pp. SRM p = 0.347, and every CI contains the true effect.

| Metric (role, direction) | True effect | Measured | 95% CI | Source |
|---|---|---|---|---|
| `booking_conversion` (secondary, higher is better) | −2.00 pp | **−2.15 pp** | [−2.72, −1.57] pp | [pricing/demo.txt](docs/results/v2/pricing/demo.txt) |
| `fare_per_trip` (secondary, neutral) | +8.00% | **+8.43%** | [+7.07%, +9.78%] | [pricing/demo.txt](docs/results/v2/pricing/demo.txt) |
| `revenue_per_rider` (primary, higher is better) | +0.80% | +0.48% (p = 0.72) | [−2.18%, +3.14%] | [pricing/demo.txt](docs/results/v2/pricing/demo.txt) |
| `cancellation_rate` (guardrail, lower is better) | 0 | −0.28 pp | [−0.90, +0.34] pp | [pricing/demo.txt](docs/results/v2/pricing/demo.txt) |
| A/A experiment, all four metrics | 0 | every CI contains 0; SRM p = 0.726 | | [pricing/demo.txt](docs/results/v2/pricing/demo.txt) |

Calibration offline (sim → `replay -mode parquet` → SQL engine, 10,000 riders per run): 200 seeds as the phase asked, then 400 fresh seeds to check the one result that missed.

| Check | Measured | Source |
|---|---|---|
| A/A false-positive rate at α = 0.05 (exact 95% CI) | revenue 0.060 [0.031, 0.102]; conversion 0.070 [0.039, 0.115]; fare 0.060 [0.031, 0.102]; cancellation 0.055 [0.028, 0.096] | [aa_fpr.txt](docs/results/v2/pricing/aa_fpr.txt) |
| A/B 95% CI coverage of the true effect | revenue 0.945, conversion **0.910 [0.861, 0.946]**, fare 0.950, cancellation 0.945 | [aa_fpr.txt](docs/results/v2/pricing/aa_fpr.txt) |
| A/A false-positive rate, 400 fresh seeds (201–600) | revenue 0.062 [0.041, 0.091]; conversion 0.058 [0.037, 0.085]; fare 0.035 [0.019, 0.058]; cancellation 0.048 [0.029, 0.073] | [seeds-201-600/aa_fpr.txt](docs/results/v2/pricing/seeds-201-600/aa_fpr.txt) |
| A/B coverage, 400 fresh seeds (201–600) | revenue 0.940, conversion **0.948 [0.921, 0.967]**, fare 0.960, cancellation 0.953 | [seeds-201-600/aa_fpr.txt](docs/results/v2/pricing/seeds-201-600/aa_fpr.txt) |
| Delta method on the same demand model in plain numpy (3,000 replications) | conversion coverage 0.944 [0.936, 0.952], SD/SE 1.016; cancellation 0.956, SD/SE 0.980 | [delta-check.txt](docs/results/v2/pricing/delta-check.txt) |

On seeds 1–200, booking conversion's coverage CI excluded 0.95, which could have meant a biased SE. The 400 fresh seeds put it at 0.948, and an independent numpy simulation of the delta method on the same model at 0.944. So it was chance: with eight calibration CIs reported, one missing is not rare. Every other CI contains its target.

### Statistics validation (simulator, v1 suite re-run on the SQL engine)

| What | Measured | Source |
|---|---|---|
| A/A false-positive rate at α = 0.05 (2,000 simulated A/A experiments) | sessions **0.041 [0.032, 0.050]**; revenue 0.053 [0.044, 0.064]; CTR 0.051 [0.042, 0.062] | [validation/summary.md](docs/results/validation/summary.md), [aa.json](docs/results/validation/aa.json) |
| CUPED variance reduction and sample size (sessions, 14-day pre-period) | variance **−43.8%**; users for 80% power: **149,848 raw → 84,177 with CUPED** | [n80.json](docs/results/validation/n80.json), [power.json](docs/results/validation/power.json) |
| Peeking: A/A, 28 daily looks, stop at the first p < 0.05 (sessions) | naive **0.173 [0.157, 0.191]** vs mSPRT always-valid **0.004 [0.002, 0.009]** | [peeking.json](docs/results/validation/peeking.json) |
| SRM detection at 1% exposure loss (≈189k units, χ² at α = 0.001) | **0.157 [0.117, 0.203]** (theory 0.133); at 2% loss 0.840; false alarms 0.0007 | [srm.json](docs/results/validation/srm.json) |
| Kafka → sink → SQL engine vs the in-memory path (§6) | suffstats 8.3e-15, results 2.9e-11 max relative difference | [v2/validation/e2e.json](docs/results/v2/validation/e2e.json) |

What these numbers mean:
- **Per-core throughput** drops as more goroutines run in parallel. The cause hasn't been profiled (likely turbo clocks and SMT); see [PROGRESS.md](docs/PROGRESS.md#phase-1-assignment-service-and-go-sdk-done). The parallel benchmarks also moved by up to 44% between two runs of the same code ([benchcmp.txt](docs/results/v2/module-path/benchcmp.txt)), so only the one-core numbers are quoted as stable.
- **The SQL engine is faster but not leaner.** On full Criteo it uses 7.69 GiB at peak, against 10.47 GiB for Spark. A 2 GB DuckDB memory limit brings it to 2.25 GiB in 19.1 s ([analysis-bench-memlimit.txt](docs/results/v2/analysis-bench-memlimit.txt)).
- **Images:** the `pipeline` image shrank, but Airflow needs its own 1.85 GB image. Together the Python images hold about as many bytes as v1's ([before-after.md](docs/results/v2/before-after.md#what-got-worse)).
- **Revenue per rider** is the pricing experiment's primary metric, but 40,000 riders can't detect its +0.8% true effect (p = 0.72). The CI contains the truth, and a real test would size for it.
- **mSPRT costs power** in exchange for safe peeking: at +5% sessions it detects 0.17 vs 0.74 for a fixed-horizon test ([D32](docs/DECISIONS.md)).

## Quick start

Needs Docker with Compose v2, `make`, `bash` and `curl`; Go, Python and Node run inside the images. The demo runs on three real public A/B datasets, which `make datasets` downloads first; that step also needs [uv](https://docs.astral.sh/uv/) and a Kaggle API token.

```bash
git clone https://github.com/yluoc/experimentation_platform.git && cd experimentation_platform
echo 'KAGGLE_API_TOKEN=...' > .env    # or ~/.kaggle/kaggle.json; .env is gitignored
make datasets                          # ~3.3 GB into data/raw/, SHA-256 checked
make up && make demo                   # the real datasets through Kafka and Airflow
make pricing-demo                      # the pricing kit (no download; needs Go and uv)
```

Without credentials, `make datasets` prints where to download each file by hand and continues with what is present ([datasets/README.md](datasets/README.md)).

`make demo` ([deploy/demo.sh](deploy/demo.sh)) does the following:
1. Builds the images and starts Postgres and Redpanda.
2. Creates topics and a fresh `abp_demo` database, and starts the assignment service, sink, results API and Airflow.
3. Adapts Hillstrom, Cookie Cats and a 5% sample of Criteo into events and replays them into Kafka: 1.81M events.
4. Waits until the sink has committed everything to Parquet.
5. Registers the experiments, runs the Airflow DAG for the last day (`airflow backfill create`) and prints the results.

It takes **147 s** with the images built ([after/demo.txt](docs/results/v2/after/demo.txt)). The dashboard then shows the three imported experiments described in [Real datasets](#real-datasets).

Then open **http://localhost:8091/** for the dashboard and http://localhost:8080/ for the Airflow UI (Redpanda Console moved to :8081). Stop the app containers with `make demo-down`, and Postgres and Redpanda with `make down`.

`make pricing-demo` ([deploy/pricing-demo.sh](deploy/pricing-demo.sh)) creates the pricing experiments through the admin API, runs [examples/pricing-sim](examples/pricing-sim) against the real SDK and Kafka, triggers the DAG and checks the scorecard against the true effects (87 s, [demo.txt](docs/results/v2/pricing/demo.txt)). `make pricing-aa` reruns the 200-seed calibration (about 6 minutes). The integration contract is [docs/INTEGRATION_PRICING.md](docs/INTEGRATION_PRICING.md).

### Using the SDK from another module

```bash
go get github.com/yluoc/experimentation_platform/sdk/go
```

See [sdk/go/README.md](sdk/go/README.md) for the client, `GetVariant` and `Track`, and the `sdk/go/vX.Y.Z` tag scheme. `TestOutsideModuleImport` builds a throwaway module against the SDK the way a consumer would.

### Kubernetes (k3d) and monitoring

```bash
make k3d-up                    # k3d cluster, images imported, Helm chart; dashboard on http://localhost:8088/
make monitoring-up             # kube-prometheus-stack; chart PodMonitors, alert rules and Grafana dashboard on
make k3d-demo                  # Hillstrom + Cookie Cats replayed into the cluster, then the DAG
make alert-drill               # fire PipelineRunFailed on purpose and resolve it -> docs/results/v2/alerts/
make k3d-down
```

[deploy/helm/abplatform](deploy/helm/abplatform) is a single chart. It runs:
- the assignment service, sink, results API (with the dashboard, behind a Traefik ingress), and Airflow (scheduler, API server, DAG processor; LocalExecutor);
- single-node Postgres and Redpanda;
- a setup Job (topics, migrations, the Airflow database).

Every pod has probes, requests and limits, and runs as non-root. With monitoring on, PodMonitors scrape the assignment service, sink, results API and Redpanda. A PrometheusRule holds four alerts (sink lag growing, dead letters, results stale, pipeline run failed), each with a [runbook](docs/runbooks/README.md). Grafana gets a 10-panel dashboard. Monitoring and the SLOs are described in [DESIGN.md §18](docs/DESIGN.md#18-monitoring-and-slos-phase-16). Measured runs: [v2/k3d.txt](docs/results/v2/k3d.txt), [k3d-demo.txt](docs/results/v2/monitoring/k3d-demo.txt), [panels.txt](docs/results/v2/grafana/panels.txt) (14/14 dashboard queries return data).

| Grafana after `make k3d-demo` | The drill's alert firing |
|---|---|
| ![grafana](docs/screenshots/15-grafana-abplatform.png) | ![alert](docs/screenshots/16-grafana-alert-firing.png) |

### Development

Developing needs Go 1.26+, [uv](https://docs.astral.sh/uv/), Node 22+ and psql; Docker for the Airflow image (`make test-airflow`).

```bash
make tools && uv sync && make dashboard-install
make up && make migrate
make lint test                # Go, Python, TypeScript unit tests; Airflow DAG tests in Docker
make test-integration         # + Postgres/Redpanda integration tests
make validate                 # the validation suite -> docs/results/validation (~25 min)
make docs-check               # every number in the README results tables is in its linked file
make help                     # every target
```

## Design highlights and trade-offs

Full design: [docs/DESIGN.md](docs/DESIGN.md). Every non-obvious choice is recorded as context → options → decision → consequence in [docs/DECISIONS.md](docs/DECISIONS.md) (D1–D82).

- **Local evaluation.** SDKs hold an immutable snapshot behind an `atomic.Pointer` and evaluate in about 54 ns with zero allocations. The assignment service is never on the request path; if it goes down, SDKs keep their last-known-good snapshot. On a cold start with no snapshot they serve defaults and log no exposures. The pricing kit's fare service falls back to its current rule in that case ([INTEGRATION_PRICING.md](docs/INTEGRATION_PRICING.md)).
- **Bucketing and layers.** `xxHash64(salt:unit)` → one of 10,000 buckets. Experiments in one layer own disjoint bucket ranges, so they are mutually exclusive; layers hash with different salts, so they are independent (χ² tests in phase 1). Golden vectors from an independent Python implementation pin the Go code. See [DESIGN.md §4](docs/DESIGN.md#4-bucketing-spec).
- **Safe ramping.** While an experiment runs, the only allowed change is adding buckets. A ramp-down, a split change or a salt change would move users between variants, so the API returns 409 with the reason. A property test over 200 random sequences checks that no unit ever changes variant. Released buckets cool down before reuse. The metric list, primary metric and guardrails are frozen at start (pre-registration).
- **Exposure semantics.** An exposure is logged when the app asks for a variant, not when the user is assigned. The SDK deduplicates per (unit, experiment, variant), batches, and drops with a counter when the queue is full instead of blocking the app ([D1](docs/DECISIONS.md), [D8](docs/DECISIONS.md)).
- **Idempotent sink.** Offsets are committed only after the Parquet file is fsynced and renamed into place. After a crash, the sink replays to the same cut, so files are rewritten identically instead of duplicated. Late events go to `late/`. Duplicates from at-least-once delivery are removed in the analysis by event id ([D20](docs/DECISIONS.md), [D24](docs/DECISIONS.md)).
- **SQL for rows, Python for distributions.** Plain DuckDB `.sql` stages do all the row-level work: dedupe, the exposure table, per-unit metrics, per-variant sums (n, Σy, Σy², Σx, Σxy, ...) and the closed-form scorecard. Python adds only what SQL can't: t/normal/χ² distribution functions, CUPED, mSPRT and Benjamini–Hochberg, in a numpy library tested against scipy/statsmodels. Replacing PySpark this way took full Criteo from 155.4 s to 6.7 s and removed the JRE. Golden files frozen from v1 Spark pin the output ([D74](docs/DECISIONS.md), [D79](docs/DECISIONS.md), [DESIGN.md §9](docs/DESIGN.md#9-analysis-method)).
- **Metric direction.** Every metric declares higher-is-better, lower-is-better or neutral, so the dashboard colours a lift as good or bad by it, a significant cancellation-rate increase counts as a guardrail breach, and a neutral metric such as fare per trip gets no good/bad colour ([D80](docs/DECISIONS.md)).
- **Delta method.** Ratio metrics such as CTR or booking conversion are ratios of two per-unit sums. A naive per-event test covers the truth 58% of the time; the delta-method CI covers it 95.2% of the time ([validation §3](docs/VALIDATION.md#3-ratio-metric-naive-per-impression-test-vs-delta-method)).
- **CUPED.** Uses a 14-day pre-period covariate with a pooled within-variant θ ([D25](docs/DECISIONS.md)). It cut variance by 43.8% on sessions and 0.9% on revenue (revenue is a rare, heavy-tailed outcome).
- **mSPRT.** Always-valid p-values allow daily peeking: the A/A false-positive rate is 0.4% with peeking, vs 17% for naive repeated t-tests. The cost is power, and the default mixing variance τ is a recorded weakness ([D32](docs/DECISIONS.md)).
- **SRM as a gate.** A χ² test on unit counts at α = 0.001 flags the experiment and the dashboard blocks its scorecard behind a red banner. Validation shows why this matters: losing 2% of light users' exposures biases an A/A test by +1.18 pp.
- **Orchestration.** An Airflow DAG runs each closed UTC day as a full recompute over thin wrappers of plain `pipeline/` functions (no Airflow imports there). Input fingerprints in `pipeline_runs` let a late-data DAG re-run exactly the affected days. Freshness and schema checks block a run; volume, duplicate, SRM and guardrail checks only warn. See [DESIGN.md §13](docs/DESIGN.md#13-orchestration).
- **Alerts on what's measured.** Only alerts whose metric is scraped in the cluster exist, and each was tested with promtool and, for `PipelineRunFailed`, fired on purpose ([D81](docs/DECISIONS.md)).

## Real-time guardrails

Next to the daily analysis, a streaming job watches every running experiment minute by minute and **stops it automatically** when the treatment is clearly harmful ([DESIGN.md §16](docs/DESIGN.md#16-real-time-guardrails-and-auto-kill-phase-10)). The batch pipeline still decides whether an experiment *won*; this path only decides whether it is *safe to keep running*.

- **Events:** the SDK's `client.Track(ctx, unit, "error", 1)` tags request, error, latency and crash events with the unit's variants from local evaluation, without logging an exposure. Untagged events are joined to exposures on `unit_id` with bounded state (24 h TTL, 2M units, ~170 B per unit).
- **Job:** a Go consumer ([D52](docs/DECISIONS.md)) with event-time 1-minute windows, a 2-minute watermark and cumulative state. State and Kafka offsets are checkpointed together in Postgres, so a restart never double-counts (tested by crashing it at random points).
- **Detection without peeking bias:** mSPRT always-valid p-values for error and crash rates, an anytime-valid Dirichlet-multinomial SRM test, a p99 latency ratio that must persist for 3 windows, a 5% absolute error cap, and a platform-incident guard: if control degrades too, it alerts and never kills.
- **Safety rails, each tested:** one kill per experiment (enforced by a unique index), a circuit breaker (more than 3 experiments in 10 minutes means a human is needed), cooldowns, `dry_run`, auto-kill off by default, and a bot that can only *stop*.

| What | Measured | Source |
|---|---|---|
| Time to kill, end to end (treatment errors 1% → 5%, 1,000 req/s, real SDK, Kafka, job and assignment service; 20 trials) | **p50 3.98 s, p95 6.03 s** from fault start to the first request served control. Stages p50/p95: detection 3,965/6,011 ms; stop API 14/15 ms; config publish → SDK 11/12 ms; SDK → first control request 6/9 ms. 20/20 killed; 0 requests served treatment after the SDK dropped the experiment | [ttk.txt](docs/results/guardrails/ttk.txt), [ttk_trials.csv](docs/results/guardrails/ttk_trials.csv) |
| False kills, A/A (1,000 experiments × 24 h, checked every minute) | sequential: **0.001 per experiment-day [0.000, 0.006]** (1 of 1,000). Naive tests on the same traffic: cumulative z-test 0.318, per-minute window z-test 1.000, χ² SRM 0.544 | [offline.txt](docs/results/guardrails/offline.txt), [false_kill.json](docs/results/guardrails/false_kill.json) |
| Detection power (3,000 req/min per arm, 1% baseline) | +0.5 pp: median 21 min; +1 pp: 9 min; +2 pp: 4 min (200/200 detected each) | [power.json](docs/results/guardrails/power.json) |
| Incident guard (control error rate 8% on 3 experiments) | 0 kills, 3 kills suppressed, **1** incident alert | [incident.txt](docs/results/guardrails/incident.txt) |

| False kills: sequential vs naive | Time to kill by stage |
|---|---|
| ![False kills](docs/results/guardrails/false_kills.png) | ![Time to kill](docs/results/guardrails/time_to_kill.png) |

`make guardrail-demo` runs the loop live: a treatment starts failing, `guardrail-bot` stops it, and the experiment's **Live health** tab shows the error rate falling back and the kill on the timeline. `make guardrail-bench` reproduces the numbers above.

## Real datasets

Three public A/B tests run through the whole platform as **imported experiments**:

- adapter → events → Kafka (or Parquet directly) → sink → SQL engine → stats → dashboard;
- `make demo` uses them by default.

Details:
- Results and method: [docs/DATASET_RESULTS.md](docs/DATASET_RESULTS.md).
- Schemas and the raw-CSV reference analysis: [docs/datasets/](docs/datasets/).
- Sources, licenses and citations: [datasets/README.md](datasets/README.md).

| Experiment | What it tested | Headline (relative lift, 95% CI) |
|---|---|---|
| `hillstrom` (MineThatData, 64,000 customers) | a men's or women's e-mail vs no e-mail | spend per customer **+118% [+54%, +181%]** (men's), **+65% [+15%, +115%]** (women's); visits +72% / +43% |
| `cookie_cats` (90,189 players) | the first gate at level 40 instead of 30 | day-7 retention **−4.3% [−6.9%, −1.7%]**, p = 0.0016; day-1 −1.3% (n.s.) |
| `criteo_uplift` v2.1 (13,979,592 users) | eligible for ads vs a 15% holdout (intent to treat) | visits **+27.1% [+26.2%, +28.0%]**, conversions +59% [+54%, +65%] |

What the real data showed ([DATASET_RESULTS.md](docs/DATASET_RESULTS.md)):

- **The pipeline equals an independent pandas/scipy analysis of the raw CSV.** Every count, mean, difference, CI and p-value on every dataset and metric is within tolerance. The v2 SQL engine matches on all 187 fields, including all 14M Criteo rows, with a largest relative difference of 1.68e-13 ([v2/datasets/check_*.txt](docs/results/v2/datasets/)). v1 Spark matched too ([datasets/check_*.txt](docs/results/datasets/)).
- **Kafka mode and direct-to-Parquet mode give bit-identical results:** 3,744/3,744 floats over three runs with the SQL engine ([v2/datasets/kafka_vs_direct_*.txt](docs/results/v2/datasets/)).
- **SRM against the intended split:**
  - Hillstrom p = 0.896.
  - Criteo p = 0.999 (control is exactly 15.000%).
  - **Cookie Cats p = 0.0086** (44,700 vs 45,489). That's a real property of the published data, not an adapter artefact. It's suspicious at 0.05 but above the platform's SRM threshold of 0.001, so the result stays trusted. The doc explains why the threshold is that strict.
- **CUPED on Hillstrom spend:** past-year spend (`history`) is the pre-period covariate, but it predicts two-week spend at only r = 0.022. Variance falls by just **0.04%**. Cookie Cats and Criteo have no pre-period, and the scorecard says "CUPED not applicable" instead of showing 0% (D62).
- **Placebo A/A (control split in two, 1,000×, α = 0.05):**
  - Proportions and ratios sit at 4.2–6.8%.
  - Hillstrom spend is 3.5% [2.4, 4.8].
  - Cookie Cats game rounds is **0.4% [0.1, 1.0]**: one player with 49,854 rounds makes Welch very conservative there.
- **Semi-synthetic +5% on Hillstrom spend (1,000 splits):** the CI covers the truth in **93.6% [91.9, 95.0]** of splits. The mean estimate is +9.6% (median +6.4%): a ratio-of-means bias from spend being non-zero for 0.57% of customers (D66).
- **Delta method vs bootstrap** for conversions per visit: CI widths agree within 3% (ratio 1.002–1.026).
- **Replay throughput** (full Criteo, 14.68M events; [replay.txt](docs/results/datasets/replay.txt)):
  - direct mode 516k events/s;
  - Kafka producer 785k events/s;
  - sink 294k rows/s;
  - a paced replay of 21.7 days at 30,000× took 62.4 s, as computed.

**What is synthesized:** the datasets have arms and outcomes but no timestamps.
- Every event time is drawn from a seeded generator inside the dataset's own window (e-mail send over 6 hours and outcomes within 14 days; installs over 7 days with day-1/day-7 retention; Criteo entry over 7 days).
- Hillstrom's `history` is placed as a pre-period `spend` event at day −7.
- All three start on the synthetic date 2026-11-02, so the daily time series is illustrative. The final results are exactly the dataset's.

Each adapter documents its rule ([datasets/adapters/](datasets/adapters/), D60). The simulator remains the source for `make validate` and the guardrail benches, because only data with a known true effect can show the statistics are calibrated (D59).

| Imported experiments after `make demo` | Cookie Cats: CUPED not applicable, said so |
|---|---|
| ![datasets list](docs/screenshots/09-datasets-list.png) | ![cookie cats](docs/screenshots/11-cookie-cats-cuped-na.png) |

![hillstrom scorecard](docs/screenshots/10-hillstrom-scorecard.png)

## Validation

[docs/VALIDATION.md](docs/VALIDATION.md) has the full report, regenerated by `make validate` with fixed seeds (1,486 s here). The headline checks:
- A/A false-positive rates contain 0.05 for every metric, raw and with CUPED.
- 95% CI coverage over 27 effect/size cells pools to 0.9497.
- Simulated power at the computed sample sizes is 0.797 (target 0.80).
- SRM detection rates match noncentral-χ² theory.
- The Kafka → sink → SQL engine path equals the in-memory path to 2.9e-11 ([v2/validation/e2e.json](docs/results/v2/validation/e2e.json); v1 Spark: 3.5e-11).

A nightly CI job re-runs the A/A suite and fails if any false-positive-rate CI stops containing 0.05.

| A/A p-values are uniform | Peeking inflates naive false positives; mSPRT doesn't |
|---|---|
| ![A/A p-value histogram](docs/results/validation/aa_pvalue_hist.png) | ![Peeking false-positive rate](docs/results/validation/peeking_fpr.png) |
| **CI coverage stays at 95% across sizes and effects** | **SRM detection vs exposure loss** |
| ![Coverage](docs/results/validation/power_coverage.png) | ![SRM detection](docs/results/validation/srm.png) |


## CI/CD

| Workflow | When | What |
|---|---|---|
| [ci.yml](.github/workflows/ci.yml) | every push and PR | lint + unit tests (Go, Python, TypeScript, Airflow DAGs), generated code and golden vectors up to date, Helm chart lint, promtool tests of the alert rules, `make docs-check`, integration tests on Postgres + Redpanda; on PRs `buf breaking` against the base branch |
| [images.yml](.github/workflows/images.yml) | push to main | build 5 images, Trivy scan of OS packages and libraries (fails on fixable HIGH/CRITICAL), push to GHCR, k3d smoke test: chart, dashboard and API through the ingress, and a triggered Airflow DAG run |
| [nightly.yml](.github/workflows/nightly.yml) | daily | A/A validation (2,000 runs); fails if a false-positive-rate CI misses 0.05 |

## Known limitations and what I'd do next

- **Single node only.** The Helm chart runs Postgres and Redpanda as single replicas, and the sink and Airflow share one ReadWriteOnce volume. Production would need managed Postgres, a 3-broker Kafka, and the sink writing to object storage (S3/MinIO), which it can't do yet.
- **mSPRT power.** At the default τ the mixture test is conservative on 28-day tests: 0.17 power vs 0.74 at a fixed horizon for +5% sessions. Next steps are horizon-scaled τ, or a group-sequential design with a fixed number of looks ([D32](docs/DECISIONS.md)).
- **SRM sensitivity.** At about 95k units per arm the χ² test catches a 1% exposure loss only 16% of the time. That is inherent at α = 0.001. A per-day or per-segment SRM check would catch more logging bugs.
- **Freshness.** Freshness is judged from the newest hour partition. The sink doesn't publish a watermark ("hour H is complete"), so a partly written last hour looks fresh.
- **The 06:00 UTC results SLO has no direct alert.** Airflow 3.4 isn't scraped. A run that never starts (scheduler down, DAG paused) shows up only through `ResultsStale`, 26 h later. Airflow's OpenTelemetry metrics would close that gap ([DESIGN.md §18](docs/DESIGN.md#18-monitoring-and-slos-phase-16)).
- **The SQL engine's memory.** Full Criteo peaks at 7.69 GiB without a DuckDB memory limit. The 2 GB limit works but nearly triples the runtime (19.1 s). The Helm chart doesn't set one per pod size yet.
- **Images.** The `airflow` image is still 1.85 GB (the official slim image plus duckdb, numpy and scipy). The two Python images together are no smaller than v1's single one. One HIGH finding is accepted and listed: CVE-2025-47273, setuptools in pip's vendor list, whose vulnerable module is not in the image ([D51](docs/DECISIONS.md), [scan](docs/results/v2/after/trivy.txt)).
- **SDK releases.** The module path is public, but no `sdk/go/vX.Y.Z` tag has been pushed yet, so `go get` resolves a pseudo-version from the default branch.
- **The pricing kit's demand model is synthetic.** The conversion effect is a fixed −2 pp, independent of the fare, so the true effects have a closed form. It shows the platform recovers known effects. It says nothing about real riders' price elasticity. The Kafka demo runs on today's date, because the SDK's Kafka records carry the wall clock and past timestamps would count as late data.
- **Calibration runs are small.** 200 seeds bound a false-positive rate only to within about ±4 pp, and the first run's 0.910 coverage needed 400 more seeds to tell chance from bias. The pricing calibration isn't in the nightly job.
- **Imported experiments have no enrollment end date.** The dataset demo relaxes the freshness check to 360 hours ([D67](docs/DECISIONS.md)). Their always-valid p is missing where there is no pre-period, because the mSPRT prior scale comes from the pre-period mean.
- **No auth** on the admin or results APIs, and no per-team access control. The audit log records an actor string supplied by the caller.
- **The results API reads Postgres directly**, with no caching. That is fine for a dashboard and too slow for programmatic polling at scale.

## How AI tools were used

The code, tests and docs were written with an AI coding assistant (Claude Code), phase by phase, from a written brief. [docs/AI_USAGE.md](docs/AI_USAGE.md) lists, per phase, what was generated and how it was checked. In short:
- The statistics were checked against scipy/statsmodels and closed-form examples, then by the simulation suite with known ground truth.
- The SQL engine was checked against golden files frozen from the v1 Spark engine, and against an independent pandas analysis of the raw dataset CSVs.
- Bucketing was checked against golden vectors from an independent Python implementation.
- The pipeline was checked by comparing a Kafka run with an in-memory path, and Kafka mode with direct mode (bit-identical).
- The dashboard was checked by Playwright tests that compare what it shows with the `results` table.
- Calibration runs caught mistakes the unit tests didn't. In the pricing kit, the first 200-seed calibration seeded each rider with `rand.NewPCG(seed, i)`, which made consecutive seeds correlated and the CIs look over-covered. An independent numpy check exposed it; the corrected run is the one quoted, and the first is kept, marked superseded.

Every number in this README comes from a command that was actually run; its output is in [docs/results/](docs/results/).

## Screenshots

The Playwright suite regenerates the dashboard screenshots on the `make demo` database (`make dashboard-e2e`). The real-dataset scorecards are in [Real datasets](#real-datasets), and the Grafana ones in [Kubernetes and monitoring](#kubernetes-k3d-and-monitoring).

The admin page refuses an unsafe change to a running experiment and shows the API's reason:

![ramp](docs/screenshots/07-admin-unsafe-ramp.png)

The live health tab (phase 10) shows an experiment that `guardrail-bot` stopped during `make guardrail-demo`. The error_rate check triggered at always-valid p 0.0018, and the kill history lists the bot's stop with the numbers it acted on:

![live health](docs/screenshots/08-live-health-autokill.png)
