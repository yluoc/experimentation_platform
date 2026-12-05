# abplatform: an experimentation platform (feature flags + A/B analysis)

abplatform assigns users to experiments and measures the result, end to end. A Go SDK evaluates feature flags **locally** from a config snapshot pushed over gRPC: deterministic xxHash64 bucketing, mutually exclusive layers, targeting rules and holdouts, with no network call per check. Exposure and metric events go as Protobuf through Kafka (Redpanda) into hourly Parquet. PySpark reduces them to per-variant sufficient statistics, and a small numpy/scipy library turns those into results: Welch t-tests, the delta method for ratio metrics, CUPED, sample-ratio-mismatch checks and always-valid mSPRT p-values. Dagster runs this daily with backfills and data-quality checks. A Go results API and a React dashboard show scorecards with CIs, guardrails and an SRM banner, plus an admin UI that refuses unsafe ramps. A simulator with exact ground truth checks the statistics with about 20,000 simulated experiments.

```mermaid
flowchart LR
  op([operator]) -- admin HTTP --> AS[assignment service<br/>Go]
  AS <--> PG[(Postgres 16<br/>configs, results)]
  AS -- "gRPC WatchConfig<br/>(snapshot push)" --> SDK[Go SDK in the app<br/>local evaluation]
  SDK -- exposures --> K[[Redpanda / Kafka<br/>exposures.v1, metrics.v1]]
  APP([app / simulator]) -- metric events --> K
  K --> SINK[sink<br/>Go, Kafka → Parquet]
  SINK --> PQ[(hourly Parquet<br/>date=/hour=)]
  PQ --> DAG[Dagster daily partitions<br/>PySpark sufficient stats → stats library]
  DAG -- results, trust status --> PG
  PG --> RAPI[results API<br/>Go]
  RAPI --> UI[React dashboard]
  UI -- "admin (proxied)" --> RAPI
  RAPI -. /api/admin .-> AS
```

## Results

Every number links to the raw output it was copied from. Machine: AMD Ryzen 9 7845HX (12 cores / 24 threads), 15 GB RAM, Linux 6.6 on WSL2, Go 1.27.4; Postgres and Redpanda in Docker.

| What | Measured | Source |
|---|---|---|
| SDK evaluation (`GetVariant`, 100 running experiments) | **54.1 ns/op** (median of 5 runs), 0 allocations; **20.3M evals/s on one core**; 9.1M evals/s per core with 12 goroutines in parallel | [phase1-bench.txt](docs/results/phase1-bench.txt) |
| Config propagation (admin POST → snapshot installed in a connected SDK, 100 publishes) | **p50 14.0 ms, p99 15.8 ms** | [phase1-bench.txt](docs/results/phase1-bench.txt) |
| Sink throughput (Kafka → zstd Parquet, fsync, commit after rename; 2M events, 3 runs) | **779k–789k events/s**; replaying 4M simulated events into 11.9k hourly files: 31.7k events/s | [phase2-pipeline.txt](docs/results/phase2-pipeline.txt) |
| A/A false-positive rate at α = 0.05 (2,000 simulated A/A experiments) | sessions **0.041 [0.032, 0.050]**; revenue 0.053 [0.044, 0.064]; CTR 0.051 [0.042, 0.062] | [validation/summary.md](docs/results/validation/summary.md), [aa.json](docs/results/validation/aa.json) |
| CUPED variance reduction and sample size (sessions, 14-day pre-period) | variance **−43.8%**; users for 80% power at +2%: **149,848 raw → 84,177 with CUPED (44% fewer)** | [n80.json](docs/results/validation/n80.json), [power.json](docs/results/validation/power.json) |
| Peeking: A/A, 28 daily looks, stop at the first p < 0.05 (sessions) | naive **0.173 [0.157, 0.191]** vs mSPRT always-valid **0.004 [0.002, 0.009]** | [peeking.json](docs/results/validation/peeking.json) |
| SRM detection at 1% exposure loss (≈189k units, χ² at α = 0.001) | **0.157 [0.117, 0.203]** (theory 0.133); at 2% loss 0.840; false alarms 0.0007 over 16,300 fault-free runs | [srm.json](docs/results/validation/srm.json) |
| `make demo` (build images, 3 experiments × 14 days, 4.04M events through Kafka, Dagster, dashboard) | **241 s** with the images built (sink drain 138 s, Dagster job + checks 70 s); first build of the images 92 s | [phase7-demo.txt](docs/results/phase7-demo.txt) |

What these numbers mean:
- **Per-core throughput** drops as more goroutines run in parallel (20.3M → 9.1M per core at 12). The cause hasn't been profiled (likely turbo clocks and SMT); see [PROGRESS.md](docs/PROGRESS.md#phase-1-assignment-service-and-go-sdk-done).
- **The two sink numbers** measure different things. The first is a bulk run with few large files. The second is a 28-day history replay that writes one small file per (hour, partition).
- **mSPRT costs power** in exchange for safe peeking: at +5% sessions it detects 0.17 vs 0.74 for a fixed-horizon test ([D32](docs/DECISIONS.md)).

## Quick start

Needs Docker with Compose v2, `make`, `bash` and `curl`. Nothing else: Go, Python, Spark and Node run inside the images.

```bash
git clone https://github.com/yluoc/experimentation_platform.git && cd experimentation_platform
make demo
```

`make demo` ([deploy/demo.sh](deploy/demo.sh)) does the following:
1. Builds the images and starts Postgres and Redpanda.
2. Creates topics and a fresh `abp_demo` database, and starts the assignment service, sink, results API and Dagster.
3. Simulates 14 days of traffic (90,000 users) for three experiments into Kafka.
4. Waits until the sink has committed everything to Parquet, then checks the Parquet against the simulator's ground truth.
5. Runs the Dagster job and prints the results.

The three experiments are:

| Experiment | Set up as | Dashboard shows |
|---|---|---|
| `home_feed` | +3% sessions per user | a significant win on sessions, guardrail latency passes |
| `checkout_copy` | A/A: treatment identical to control | no significant difference |
| `search_ranking` | +3% clicks, but 5% of the treatment's exposure events are lost | red **SRM** banner, results marked untrusted |

Then open **http://localhost:8091/** for the dashboard and http://localhost:3000/ for the Dagster UI. Stop the app containers with `make demo-down`, and Postgres and Redpanda with `make down`.

### Kubernetes (k3d)

```bash
make k3d-up      # k3d cluster, images imported, Helm chart, seed Job; dashboard on http://localhost:8088/
make k3d-down
```

[deploy/helm/abplatform](deploy/helm/abplatform) is a single chart. It runs:
- the assignment service, sink, results API (with the dashboard, behind a Traefik ingress), and the Dagster webserver and daemon;
- single-node Postgres and Redpanda;
- a setup Job (topics, migrations) and an optional seed Job that runs the same steps as `make demo`.

Every pod has probes, requests and limits, and runs as non-root. Pods that serve metrics carry Prometheus scrape annotations. Needs `k3d`, `helm` and `kubectl`. Measured run: [phase7-k3d.txt](docs/results/phase7-k3d.txt).

### Development

Developing needs Go 1.26+, [uv](https://docs.astral.sh/uv/), a JDK 17+ for PySpark, Node 22+ and psql.

```bash
make tools && uv sync && make dashboard-install
make up && make migrate
make lint test                # Go, Python, TypeScript unit tests
make test-integration         # + Postgres/Redpanda integration tests
make validate                 # the validation suite -> docs/results/validation (~25 min)
make help                     # every target
```

## Design highlights and trade-offs

Full design: [docs/DESIGN.md](docs/DESIGN.md). Every non-obvious choice is recorded as context → options → decision → consequence in [docs/DECISIONS.md](docs/DECISIONS.md) (D1–D50).

- **Local evaluation.** SDKs hold an immutable snapshot behind an `atomic.Pointer` and evaluate in about 54 ns with zero allocations. The assignment service is never on the request path; if it goes down, SDKs keep their last-known-good snapshot. On a cold start with no snapshot they serve defaults and log no exposures.
- **Bucketing and layers.** `xxHash64(salt:unit)` → one of 10,000 buckets. Experiments in one layer own disjoint bucket ranges, so they are mutually exclusive; layers hash with different salts, so they are independent (χ² tests in phase 1). Golden vectors from an independent Python implementation pin the Go code. See [DESIGN.md §4](docs/DESIGN.md#4-bucketing-spec).
- **Safe ramping.** While an experiment runs, the only allowed change is adding buckets. A ramp-down, a split change or a salt change would move users between variants, so the API returns 409 with the reason. A property test over 200 random sequences checks that no unit ever changes variant. Released buckets cool down before reuse.
- **Exposure semantics.** An exposure is logged when the app asks for a variant, not when the user is assigned. The SDK deduplicates per (unit, experiment, variant), batches, and drops with a counter when the queue is full instead of blocking the app ([D1](docs/DECISIONS.md), [D8](docs/DECISIONS.md)).
- **Idempotent sink.** Offsets are committed only after the Parquet file is fsynced and renamed into place. After a crash, the sink replays to the same cut, so files are rewritten identically instead of duplicated. Placement depends only on the record. Late events go to `late/`. Duplicates from at-least-once delivery are removed in the analysis by event id ([D20](docs/DECISIONS.md), [D24](docs/DECISIONS.md)).
- **Sufficient statistics split.** Spark reduces the event rows to per-variant sums (n, Σy, Σy², Σx, Σxy, ...). The statistics run on those few numbers in pure numpy, so they are unit-testable against scipy/statsmodels. A Kafka run and an in-memory fast path agree to 9.3e-15 on the sums and 3.5e-11 on the results.
- **Delta method.** CTR is clicks/impressions per user, a ratio of two per-user sums. A naive per-impression test covers the truth 58% of the time; the delta-method CI covers it 95.2% of the time ([validation §3](docs/VALIDATION.md#3-ratio-metric-naive-per-impression-test-vs-delta-method)).
- **CUPED.** Uses a 14-day pre-period covariate with a pooled within-variant θ ([D25](docs/DECISIONS.md)). It cut variance by 43.8% on sessions and 0.9% on revenue (revenue is a rare, heavy-tailed outcome).
- **mSPRT.** Always-valid p-values allow daily peeking: the A/A false-positive rate is 0.4% with peeking, vs 17% for naive repeated t-tests. The cost is power, and the default mixing variance τ is a recorded weakness ([D32](docs/DECISIONS.md)).
- **SRM as a gate.** A χ² test on unit counts at α = 0.001 flags the experiment and the dashboard blocks its scorecard behind a red banner. Validation shows why this matters: losing 2% of light users' exposures biases an A/A test by +1.18 pp.
- **Orchestration.** Dagster runs daily UTC partitions, each a full recompute. Input fingerprints let a late-data sensor re-run exactly the affected days. Freshness and schema checks block a run; volume, duplicate, SRM and guardrail checks only warn. See [DESIGN.md §13](docs/DESIGN.md#13-orchestration-phase-5).

## Validation

[docs/VALIDATION.md](docs/VALIDATION.md) has the full report, regenerated by `make validate` with fixed seeds (1,486 s here). The headline checks:
- A/A false-positive rates contain 0.05 for every metric, raw and with CUPED.
- 95% CI coverage over 27 effect/size cells pools to 0.9497.
- Simulated power at the computed sample sizes is 0.797 (target 0.80).
- SRM detection rates match noncentral-χ² theory.
- The Kafka → sink → Spark path equals the in-memory path to 3.5e-11.

A nightly CI job re-runs the A/A suite and fails if any false-positive-rate CI stops containing 0.05.

| A/A p-values are uniform | Peeking inflates naive false positives; mSPRT doesn't |
|---|---|
| ![A/A p-value histogram](docs/results/validation/aa_pvalue_hist.png) | ![Peeking false-positive rate](docs/results/validation/peeking_fpr.png) |
| **CI coverage stays at 95% across sizes and effects** | **SRM detection vs exposure loss** |
| ![Coverage](docs/results/validation/power_coverage.png) | ![SRM detection](docs/results/validation/srm.png) |

## CI/CD

| Workflow | When | What |
|---|---|---|
| [ci.yml](.github/workflows/ci.yml) | every push and PR | lint + unit tests (Go, Python, TypeScript), generated code and golden vectors up to date, Helm chart lint, integration tests on Postgres + Redpanda; on PRs `buf breaking` against the base branch |
| [images.yml](.github/workflows/images.yml) | push to main | build 4 images, Trivy scan (fails on fixable HIGH/CRITICAL), push to GHCR, k3d smoke test: chart + seed Job + dashboard through the ingress |
| [nightly.yml](.github/workflows/nightly.yml) | daily | A/A validation (2,000 runs); fails if a false-positive-rate CI misses 0.05 |

## Known limitations and what I'd do next

- **Single node only.** The Helm chart runs Postgres and Redpanda as single replicas, and the sink, Dagster and seed Job share one ReadWriteOnce volume. Production would need managed Postgres, a 3-broker Kafka, and the sink writing to object storage (S3/MinIO), which it can't do yet.
- **mSPRT power.** At the default τ the mixture test is conservative on 28-day tests: 0.17 power vs 0.74 at a fixed horizon for +5% sessions. Next steps are horizon-scaled τ, or a group-sequential design with a fixed number of looks ([D32](docs/DECISIONS.md)).
- **SRM sensitivity.** At about 95k units per arm the χ² test catches a 1% exposure loss only 16% of the time. That is inherent at α = 0.001. A per-day or per-segment SRM check would catch more logging bugs.
- **Freshness** is judged from the newest hour partition. The sink doesn't publish a watermark ("hour H is complete"), so a partly written last hour looks fresh.
- **Metric direction** (higher is better or worse) is not in the data model. The scorecard colours lifts by sign, and guardrails by their verdict.
- **Go module paths** are local (`abplatform/...`), so `go get` of the SDK from outside the repo doesn't work yet. Fixing that is a mechanical rename to the GitHub path ([D10](docs/DECISIONS.md)).
- **The `pipeline` image is 1.96 GB** (PySpark + JRE). The Go images are 27–40 MB and have no HIGH/CRITICAL findings. The PySpark 3.5 wheel bundles jars with 82 fixable HIGH/CRITICAL CVEs (Hadoop client, netty, jackson, ...). They are reported on every build but don't block it, because Spark runs only in local mode inside a batch pod ([D51](docs/DECISIONS.md), [scan](docs/results/phase7-trivy.txt)).
- **No auth** on the admin or results APIs, and no per-team access control. The audit log records an actor string supplied by the caller.
- **The results API reads Postgres directly**, with no caching. That is fine for a dashboard and too slow for programmatic polling at scale.

## How AI tools were used

The code, tests and docs were written with an AI coding assistant (Claude Code), phase by phase, from a written brief. [docs/AI_USAGE.md](docs/AI_USAGE.md) lists, per phase, what was generated and how it was checked. In short:
- The statistics were checked against scipy/statsmodels and closed-form examples, then by the simulation suite with known ground truth.
- Bucketing was checked against golden vectors from an independent Python implementation.
- The pipeline was checked by comparing a Kafka run with an in-memory path (`pqcheck` against the simulator's ground truth).
- The dashboard was checked by comparing what the API serves with the ground truth (35/35 true effects inside the shown CIs) and by Playwright tests that assert page content.

Every number in this README comes from a command that was actually run; its output is in [docs/results/](docs/results/).

## Screenshots

From the phase 6 data set (`make dashboard-data`, [simulator/configs/dashboard.toml](simulator/configs/dashboard.toml)). It has four experiments, among them a three-arm `home_feed` whose `large` variant fails the latency guardrail, and the same SRM-faulted `search_ranking`. The Playwright suite regenerates the screenshots (`make dashboard-e2e`).

| Experiment list | Scorecard with CUPED and guardrails |
|---|---|
| ![list](docs/screenshots/01-experiment-list.png) | ![scorecard](docs/screenshots/02-scorecard-home_feed.png) |
| **SRM banner** | **Cumulative lift: naive vs always-valid p** |
| ![srm](docs/screenshots/03-srm-banner-search_ranking.png) | ![timeseries](docs/screenshots/05-timeseries-home_feed.png) |
| **Exposure health** | **Unsafe ramp rejected** |
| ![health](docs/screenshots/06-health-search_ranking.png) | ![ramp](docs/screenshots/07-admin-unsafe-ramp.png) |
