# Decisions

The non-obvious design choices behind `abplatform`, numbered D1–D82 in the order they were made; code and other docs cite them by number.
Each entry is one paragraph: the problem, what was chosen (and the main alternative rejected), and the consequence. Superseded entries keep their number and point to the decision that replaced them.

## D1. Exposure backpressure: drop with a counter

When Kafka is slow or down, the SDK's bounded exposure queue fills. The SDK drops the event and increments `exposures_dropped` (with an alert on drop rate) instead of blocking the caller or spilling to local disk, which would add disk management and replay ordering. A Kafka outage can't hurt product latency. Drops are variant-independent, so they cost power, not bias, and if they ever correlate with variant the SRM check catches it.

## D2. Hash function and bucket count

Bucketing must be deterministic, fast and identical across languages. We use xxHash64, seed 0, over `salt + ":" + unit_id`, modulo 10,000; MD5/SHA-1 are needlessly slow and MurmurHash3 variants differ between libraries. Golden vectors in `testdata/` pin the behaviour. Granularity is 0.01% and the modulo bias (~3·10⁻¹⁶) is negligible.

## D3. Two-level ranges: layer allocations and experiment splits

Assignment uses two hashes: the layer bucket decides which experiment a unit is in, and a separate experiment bucket decides its variant. So `allocations` holds experiment ranges in the layer space and `variants.split` holds variant ranges in the experiment space, rather than one set of per-variant ranges. Ramping just adds layer buckets while every unit's variant stays fixed. Splits are frozen once running, and `allocations` is per experiment, not per variant (DESIGN.md §3).

## D4. Gap-free config versions via a table lock, not a sequence

SDKs ask for snapshots newer than `since_version`, so watchers must never skip a version. A new version is `max(version)+1` under `LOCK TABLE config_versions IN EXCLUSIVE MODE`; with a sequence, version 6 could commit before version 5 and a watcher would skip 5. Publishes are serialized, which is fine at admin-change rates.

## D5. Full snapshots, not deltas, on the config stream

SDKs receive complete immutable snapshots (a few KB per running experiment) instead of deltas. Every message is self-contained and idempotent, so there are no ordering or replay bugs and reconnecting is trivial. Revisit only if snapshots grow past a few MB.

## D6. Targeting is frozen while running

Narrowing targeting removes units mid-experiment, and deciding whether a new rule is a superset of the old one is hard in general. So the API rejects any targeting change on a running experiment; a change means a new experiment. This is simple and provably safe, at the cost of a restart to widen an audience.

## D7. Holdout and targeting misses do not fall through

A unit whose layer bucket belongs to experiment E but which fails E's targeting (or is held out) gets the layer default; it is not offered to another experiment in the layer. One experiment's eligible population then never depends on another's config. Some layer traffic goes unused.

## D8. Exposure dedupe key includes the variant

Exposures are deduped on (unit, experiment, variant), not just (unit, experiment). In normal operation this is identical, but if a bug ever puts a unit in a second variant, that exposure is still emitted, so analysis can count and exclude cross-variant units instead of silently missing them.

## D9. CUPED pre-period: a fixed window before the experiment start

The CUPED covariate uses a fixed window of N days (default 14) before the experiment start, not before each unit's first exposure. That makes it pre-treatment for every unit by construction; a per-unit window would depend on exposure time, which treatment can influence. The validation suite confirms it: variance reduction on the effect estimate is 43.8% for sessions but only 0.9% for revenue, which rare lognormal purchases dominate ([power.json](results/validation/power.json)).

## D10. Go workspace; generated code committed

Go modules are tied together by `go.work`, and generated Go code is committed under `proto/gen/go` so neither CI nor consumers need codegen tools; `make proto-check` fails CI if `make proto` produces a diff. All modules declare `go 1.26`, which grpc v1.85 requires. The original local module paths (`abplatform/...`) were replaced by a public path in D82.

## D11. One uv project for the Python packages

The Python packages share the event schema and stats code, so they live in one root `pyproject.toml` (hatchling) with one lockfile and one venv, instead of a uv workspace of separate projects. Runtime dependencies are added in the phase that first needs them. Airflow is the exception: it runs from its own image and is not in this environment (D75).

## D12. Targeting on a missing attribute is false for every operator

A condition on an attribute the unit doesn't have is false for every operator, including `NEQ` and `NOT_IN`, rather than treating "missing" as "not equal". Missing data can therefore never widen an audience; a rule that should include such units must say so with an OR group. Tested in `sdk/go/eval/targeting_test.go` and mirrored in the Python reference evaluator.

## D13. One unit type per layer

If one experiment in a layer hashed `user_id` and another `device_id`, the same person could land in both and break mutual exclusion. All non-stopped experiments in a layer must share a `unit_type`; the admin API (400) and `eval.Compile` reject violations. User-level and device-level experiments need separate layers.

## D14. Payload, key, layer and primary-metric changes are unsafe while running

Besides allocation, split, targeting and variants, changing a variant's payload (a different treatment), the experiment key (SDK lookups), the layer or the primary metric (pre-registration) is rejected with 409 while running. Owner, description and hypothesis stay editable. Results always describe one fixed treatment and one pre-registered primary metric.

## D15. Prometheus client library added

SDK counters must be exposed via Prometheus, but `prometheus/client_golang` was not in the stack; it was approved by the project owner on 2026-12-04 over hand-written exposition. Counters are `CounterFunc`s over atomics, registered on a caller-supplied `prometheus.Registerer`. The SDK never registers on the global registry by itself.

## D16. Chi-square p-values from a small in-repo helper

The SDK's uniformity and independence tests need chi-square p-values in Go, and gonum would be a new dependency. A ~60-line regularized incomplete gamma (Numerical Recipes §6.2) in `sdk/go/internal/stattest` is checked against `scipy.stats.chi2.sf` values in `testdata/chi2_sf_reference.json` (relative error < 1e-7). It lives in test support code only.

## D17. Drafts reserve their layer buckets

Allocation rows are inserted when a draft is created, so the database's exclusion constraint applies immediately rather than at start. Conflicts surface while editing, not at launch. Abandoned drafts hold buckets until deleted.

## D18. A holdout may be deactivated while covered experiments run

Deactivating a holdout only moves units *into* experiments, never out of one or between variants, which is the same as a ramp-up, so it is allowed and publishes a new config. Adding a holdout to a running experiment stays unsafe, because units would leave. A long-running holdout can end without stopping the experiments it covered.

## D19. Golden vectors from an independent Python implementation

`testdata/gen_vectors.py` implements bucketing and full evaluation directly from DESIGN.md §4, not by translating the Go code. It writes 1,000 bucketing cases (empty strings, Unicode, IDs past the 256-byte stack buffer) and 400 full-evaluation cases, and `make vectors-check` fails CI if regeneration changes the file. A bug would have to be made identically in both languages to slip through.

## D20. Sink: commit after rename, placement from the record only, replay to the same cut

The sink must not lose or duplicate rows across crashes, and a crash between rename and commit must rewrite the *same* file. Placement is a pure function of the record: lateness (`ingest_ts − ts > 48h`) and skew (`ts − ingest_ts > 1h`) are judged against the record's own Kafka `CreateTime`, not a consumer watermark; every flush writes all buckets before committing, and on restart the sink replays exactly to the end of the largest uncommitted file, regenerating byte-identical files (`TestRewriteIsIdentical`). Kafka transactions were rejected as too heavy. The result is at-least-once delivery with idempotent files, tested under SIGKILL and failpoints; the costs are trusting producer clocks, needing `retention.ms=-1` for replayed history, and a file scan per partition on recovery.

## D21. The simulator assigns through the real Go evaluator

The simulator pipes unit IDs through `sdk/go/cmd/assign` (`eval.Compile` + `Snapshot.Evaluate`) instead of keeping a Python port of the evaluator. Simulated assignments *are* SDK assignments, with no second implementation to keep in sync. The cost is about 1 s per 100k units and a Go toolchain or prebuilt `bin/assign`.

## D22. Simulator output goes through a Go helper that reuses the sink's writer

The simulator streams tab-separated events to `sink/cmd/emit`, which encodes the real Protobuf messages and either produces them to Kafka or writes Parquet through the sink's own code. The alternative needed a Python Kafka client, protobuf runtime and pyarrow plus a second Parquet schema. Schema, placement and file naming are identical in both modes by construction, and numpy stays the only runtime dependency. Direct mode skips fsync because its output is regenerable: 16.6 s vs 130.0 s for the same 11,549 files (`docs/results/phase2-pipeline.txt`).

## D23. Simulator effects: multiplicative per component, exact ground truth

Effects are configured as multiplicative factors on components (session rate, impressions per session, CTR, revenue per session, latency per session), applied from first exposure, and every metric's true effect is computed from closed-form expectations rather than back-solved. Exposure happens at a "visit", not a session, so it doesn't add an untreated session that dilutes the effect. Truth is exact, not Monte Carlo, effects compose (+10% sessions and +20% revenue per session give +32% revenue per unit), and a test checks the generator against the closed form within 5 standard errors.

## D24. Duplicate events are removed in analysis, not in the sink

Producer retries create duplicates with distinct offsets and the same `event_id`. Analysis dedupes by `event_id` when it reads a date, instead of the sink keeping a persistent index. The sink stays stateless and its files are a faithful log; a duplicate has the same `ts`, so it lands in the same partition as the original, and the duplicate rate stays measurable as a data-quality signal.

## D25. CUPED θ is the pooled within-variant slope; no CUPED for ratio metrics

θ is the within-variant slope (pooled like a pooled variance), not the total covariance across variants, which also contains a between-variant term. The CUPED difference then equals the OLS treatment coefficient exactly, tested against statsmodels to 1e-9. Ratio metrics get no CUPED (it needs covariates for numerator and denominator and four more cross sums) and report raw delta-method results with `decision_basis = 'raw'`.

## D26. mSPRT mixing variance τ² from the pre-period, fixed at the first look

The mSPRT is valid for any τ fixed in advance and most powerful when τ is near the plausible effect. We set `τ = mde_rel × pre-period mean` (default `mde_rel = 0.02`) from pre-treatment data at the first look and hold it fixed, and run the test on the raw estimate, not CUPED. Always-valid p-values are reproducible across runs. τ is too large early in a test, which costs early power, not validity (but see D32).

## D27. Analysis I/O: full recompute per run date, results loaded with psql

A run for date D recomputes every daily snapshot from the experiment start to D and upserts every (experiment, variant, metric, as_of_date) row in one transaction, so late events are picked up by later runs and re-running a date gives the same rows. Results are loaded through `psql` and `COPY ... FROM STDIN` (floats written with `repr`) rather than a Python Postgres driver, and SRM runs on the analyzed unit counts after excluding multi-variant units. Experiments come from `experiments.json` or, with `ABP_REGISTRY=postgres`, from Postgres (D38); analysis never reads `ground_truth.json`. Units whose only exposure arrived more than 48h late are never counted (0.5% of one simulated experiment, symmetric across arms).

## D28. Python dependencies; Spark 3.5 on Java 21

Superseded by D79 (PySpark and the JRE were removed).

## D29. Validation fast path: the simulator's model plus a numpy twin of the analysis

The validation suite needs about 20,000 simulated experiments, far too many to run through Kafka and the analysis engine. The fast path reuses the simulator's own model code, a numpy reimplementation of the sufficient-statistics stage, and the production stats code, instead of a separate simplified generator that would not validate the production path. Assignment is a seeded categorical draw, not the SDK (validated in phase 1). `test_fastpath` checks the fast path against the real engine (the SQL engine since D79), so a semantics bug shows up as a mismatch rather than a passing validation.

## D30. An outcome-dependent SRM fault: `drop_mode = "light_users"`

Dropping treatment exposures uniformly causes SRM but no bias, so it cannot show why SRM must block the scorecard. The `light_users` mode drops each treatment exposure with probability ∝ 1/λ (the user's activity), which biases the remaining arm upward. Validation reports both modes: since the analysis cannot tell which kind of loss it faces, any SRM has to block.

## D31. matplotlib as a dev-only dependency

The validation charts need matplotlib, which wasn't in the stack. It was added to the dev group with the user's approval, imported only by `validation/plots.py` with the Agg backend. Runtime dependencies are unchanged.

## D32. Finding: the mSPRT is valid but costs most of its power at the default τ

Under 28 daily looks the always-valid p-value controls false positives (0.004 for sessions, vs 0.17–0.29 for naive peeking), but power is low: 0.17 for +5% sessions vs 0.74 for the fixed-horizon test at day 28 (`docs/results/validation/peeking.json`). Two causes: τ is scaled to a 14-day pre-period mean, so on a 28-day test it targets effects half the stated MDE, and the mixture test is conservative anyway. τ was left unchanged, because the acceptance criterion (false-positive control) is met and changing it changes production results. The dashboard must not present "not significant by mSPRT" as evidence of no effect.

## D33. Dagster assets mirror the analysis stages

Superseded by D72 and D79 (Dagster removed; the stages now run as Airflow tasks, D78).

## D34. Late data: input fingerprints decide which partitions are stale

A late event in partition d invalidates every run date D ≥ d, because results are cumulative. Each run records a fingerprint (SHA-256 of the registry and the `(path, size, mtime)` of every input file it read); a day is stale when its fingerprint changes, and a re-run cascades to every later analysed day. This was chosen over re-running a fixed "last 3 days" window, which misses some late data and re-runs unchanged days. A late event can cost a re-run of every later day; since D78 the fingerprints live in Postgres `pipeline_runs` and an Airflow DAG does the re-runs.

## D35. Pipeline metrics as Dagster metadata

Superseded by D78 and D81 (`pipeline_runs` is the run record, exported to Prometheus by the results API).

## D36. Which data-quality checks block

Freshness (newest `hour=` partition within 3 h of the end of day D) and schema (key columns non-null) block, because an incomplete or malformed day would produce wrong results silently. Volume (±50% of the trailing 7-day median), duplicates (≤ 2% repeated `event_id`), SRM and guardrails only warn: results stay correct or need to stay visible, and SRM marks results `untrusted` instead of hiding them. Every failure posts a webhook alert; a blocked day keeps its previous outputs and is re-run when the missing data arrives (D34).

## D37. Simulator faults for the pipeline checks

Every data-quality check must be triggerable by a simulator flag. Outage windows (freshness, volume), a legacy-writer file with a renamed unit column (schema), the existing duplicate and drop rates, and two-pass delivery by arrival time cover them. `test_quality.py` shows that each fault fails exactly its own check and the clean run passes all of them.

## D38. Trust status in the results table; registry from Postgres

Migration `0003_orchestration.sql` adds `results.trust_status` (`trusted`, `untrusted`, or NULL for not checked yet) with `untrusted_reasons`, plus `experiments.guardrails`. `ABP_REGISTRY=postgres` builds the registry from `experiments` and `variants`, excluding drafts. A NULL trust should be shown as "checks pending", not "trusted".

## D39. Atomic-enough output swaps

Every output is written to a hidden sibling and renamed into place; a directory output is swapped with two renames (old aside, new in), and crash leftovers are deleted on the next write. A reader never sees a half-written output, only possibly none for an instant, which doesn't matter for the readers here. Two runs must not write the same partition at once; concurrent Postgres writes are guarded by an advisory lock (D78).

## D40. The dashboard talks to one origin; admin calls are proxied

The results API reverse-proxies `/api/admin/*` to the assignment service's admin API, rather than the browser calling both services with CORS. The assignment service stays the only writer of config and keeps its validation, so its 409 messages reach the UI verbatim. There is no CORS anywhere and no auth (a non-goal; `X-Actor` is informational).

## D41. Simulated experiments are registered with the simulator's ids

`python -m simulator.register` writes the simulator's experiments into the config tables with their own ids (`OVERRIDING SYSTEM VALUE`), refuses ids it didn't create, and moves the id sequence past them. This beats rewriting ids in the event data. Simulated and real experiments look the same in the dashboard; experiments that only have results are still listed as `unregistered`.

## D42. What makes results "untrusted" in the UI

From the rows of the newest as-of date: `untrusted` if any row is untrusted or flags SRM, `pending` if any is unchecked, else `trusted`. Results are stale if older than the last full UTC day before `now − 6 h`, capped at the experiment's end. Untrusted or stale shows the red banner; pending gets a yellow note.

## D43. Scorecard semantics

The headline is the primary metric at the newest as-of date, using the analysis's `decision_basis`; the always-valid p-value is shown next to the naive one, and the time-series tab says what daily peeking would have concluded. The v1 CUPED toggle and sign-based colours were replaced in D80 by a raw-estimate table, an Advanced section and direction-aware colours.

## D44. Dashboard dependencies and Node

Node 26 LTS is installed locally (`NODE_BIN`), with `react`, `react-dom` and `recharts` at runtime and Vite, TypeScript, Vitest, Testing Library and Playwright for development, all pinned in `package-lock.json`. There is no router library (three hash routes) and the CI chart is plain SVG. `make test` type-checks and runs Vitest; Playwright needs the stack, so it is a separate target (`make dashboard-e2e`).

## D45. `make demo` runs everything in containers

The demo must work from a clean clone, while the developer targets need Go, uv, Node and psql on the host. `deploy/demo.sh` builds the images and runs every step with compose through the real path (Kafka, sink, Parquet, analysis, Postgres, results API), starting from a fresh `abp_demo` database, topics and data volume each time. The host needs only Docker, bash, curl and make.

## D46. Images: distroless for Go, one Python image for the data steps

The Go services are static binaries on `gcr.io/distroless/static-debian13:nonroot` (27–40 MB); the results API image also carries the built dashboard. The dataset steps, analysis CLI, simulator and migrations share one `pipeline` image, now 997 MB after PySpark and the JRE were removed (D79), and Airflow has its own image (D75). Distroless images have no shell, so health checks poll HTTP endpoints.

## D47. How the demo knows the sink has caught up

The sink has no "done" signal, so the demo polls `rpk group describe` until every partition's committed offset equals its end offset. The sink commits only after the Parquet files are renamed into place (D20), so zero committed lag means everything is on disk; then `pqcheck` must pass once. The Kubernetes seed-Job variant was removed in D68.

## D48. One Helm chart with in-chart Postgres and Redpanda

One chart, `deploy/helm/abplatform`, runs Postgres and Redpanda as simple single-replica StatefulSets instead of the community charts, whose operator-style setup is far more than a laptop needs. A `setup` Job creates topics and applies migrations; services wait for the newest migration, and the pods share one ReadWriteOnce data volume. All pods are non-root with requests, limits and probes. Production should use managed Postgres and Redpanda, and a multi-node cluster would need object storage for the Parquet tree.

## D49. CI split: PR checks, main images, nightly A/A gate

Every push and PR runs lint, tests, codegen and golden-vector checks, `make chart-check` and integration tests (plus `buf breaking` on PRs). Main builds the images, scans them with Trivy, pushes them to GHCR and runs a k3d smoke test. Nightly runs 2,000 A/A experiments and fails if any false-positive-rate CI misses 0.05; seeds are fixed, so it is a regression test of the statistics that a numpy or scipy change would trip first.

## D50. `/metrics` on the assignment service and the results API

Both HTTP servers are wrapped by `WithMetrics`: Go runtime and process collectors plus `abp_http_requests_total` and `abp_http_request_duration_seconds` by code and method, using the already-approved client (D15). There is no per-route label, because admin paths carry ids. The gRPC config stream has no metrics yet.

## D51. Trivy policy

Images are gated on fixable HIGH/CRITICAL findings, with unfixed ones reported but not blocking. While PySpark was in the `pipeline` image, its bundled jars had 82 fixable findings and that image was gated on OS packages only; since D79 all five images gate on both OS packages and libraries. One finding is accepted in the `airflow` image, CVE-2025-47273: Trivy reads it from pip's vendor list, but the vulnerable setuptools module is not in the image. It is listed in [`.trivyignore`](../.trivyignore) and the unsuppressed scan is kept in [after/trivy.txt](results/v2/after/trivy.txt).

## D52. Streaming guardrails: a Go consumer, not Spark Structured Streaming

The guardrail job needs event-time windows, a watermark, a stream–stream join, exactly-once restart and a stop call within seconds. It is a `franz-go` consumer with the state machine in plain Go, instead of Spark Structured Streaming, which needed extra connector jars, micro-batch latency and a JVM in the kill path. The semantics are easier to get right and test deterministically in code we own, and detection to SDK takes tens of milliseconds. We own watermarking and checkpointing (D53), and the rules exist in both Python and Go, kept equal by golden vectors.

## D53. Exactly-once restart: state and offsets in one Postgres row

Consumer-group commits and a separate state store can disagree after a crash. Every 5 s the job writes its whole engine state and the per-partition offsets in one upsert to `guardrail_checkpoints`, and on start seeks to those offsets without a consumer group; outputs are keyed upserts and kills go through an idempotent claim (D56). `TestRestartDoesNotDoubleCount` shows replay never double-counts. The whole-state checkpoint costs 131 MB and 1.5 s at the 2M-unit cap, so larger scale would need incremental checkpoints.

## D54. Detection parameters

Rate checks use an mSPRT normal mixture with τ = 5 × the configured threshold and pooled binomial variance, and trigger only when the always-valid p < α *and* the observed difference exceeds the threshold. SRM uses a Dirichlet-multinomial Bayes factor with concentration 1000, which detected a 5% exposure loss faster than 100. Measured A/A false kills were 0.001 per experiment-day, against 0.32–1.0 for naive per-minute tests.

## D55. Platform-incident guard; SRM is alert-only

When control itself degrades (error rate > 2× and > +1 pp above its own baseline, or above half the experiment's error-rate maximum), every triggered check except SRM becomes an `incident` alert instead of a kill. This stops a platform outage from killing every experiment, at the cost of not killing a real treatment fault until control recovers. SRM defaults to alert, because it means the data is untrustworthy, not that users are harmed.

## D56. Actuator rails: claim before stop, circuit breaker, cooldowns

The bot claims a unique `kill` row in `guardrail_actions` before calling stop, so repeated triggers, two bot instances or a restart produce one stop and one audit entry. More than 3 distinct experiments asking for a kill within 10 minutes opens a circuit breaker that suppresses kills and asks for a human; alerts have a 15-minute cooldown. The `Stopper` interface can only stop, auto-kill is off by default, and every rail has a test.

## D57. Tagged events first, bounded unit join as fallback

`MetricEvent.assignments` lets a service tag events with the unit's variants, and `client.Track` evaluates locally without logging an exposure, so tracking can't inflate exposure or SRM counts. Untagged events are joined to the unit's first exposure with bounded state (24 h TTL, 2M units, 100k waiting events), and over the caps events are dropped, never blocked. A unit seen in two variants stays in the first one.

## D58. How time to kill is measured

`gbench ttk` runs the real SDK, Kafka, assignment service and guardrail job per trial at 1,000 requests/s, raising treatment errors from 1% to 5%, and takes stage timestamps from the three processes on one host clock. "Back to baseline" is the first request served after the SDK dropped the experiment. Each bench run uses a fresh job name so it doesn't replay an old checkpoint, and the circuit breaker is set out of reach for the 20 trials. Detection dominates, bounded by statistics rather than the pipeline.

## D59. Real datasets drive the demo; the simulator stays the source of truth for validation

Three public datasets (Hillstrom, Cookie Cats, Criteo) became the demo's data, but a real dataset has no known true effect and no latency or error events. So the simulator still drives `make validate` and the guardrail benches, while real data gets the checks that need no truth: agreement with an independent pandas/scipy reference, placebo A/A splits and semi-synthetic lifts.

## D60. Imported experiments: assignment from the data, intended split, synthetic calendar

Each dataset keeps its own arm assignment rather than being re-hashed, and is registered with fixed ids 900–902, `source = 'imported'`, status `stopped` and its intended split, against which SRM is tested (Criteo 1500/8500, from v2.1's 0.85 treatment ratio). Timestamps are synthetic, drawn from a seeded stream from day 0, and event ids are content hashes, so output is byte-identical and duplicates are dropped (D24). Final-day results equal the raw-CSV reference, but the daily time series says nothing about the real tests' timing; the admin API refuses changes to imported experiments.

## D61. Replay in Go, sharing the emit format and the sink's Parquet writer

`bin/replay` reuses the line parser and Parquet writer (moved to `sink/eventline`) instead of a Python replayer with a second writer. Kafka mode keys by `unit_id`, paces by rate or speed-up and resumes from checkpoints with at-least-once delivery; direct mode writes the sink's layout and rules. With one writer the modes can't drift: Kafka and direct results were bit-identical on every dataset run (`docs/results/v2/datasets/kafka_vs_direct_*.txt`).

## D62. CUPED "not applicable" when there is no pre-period data

Cookie Cats and Criteo have no pre-period events, so θ would be 0/0. In that case every `cuped_*` column and `variance_reduction` stays null, `decision_basis = 'raw'`, and the dashboard says CUPED is not applicable. A 0% reduction is never shown when CUPED could not run at all.

## D63. Per-experiment metric lists

The datasets' outcomes are added to the metric catalogue (appended, so existing metric codes keep their order), and an experiment may list its `metrics` (migration 0005); otherwise it gets `DEFAULT_METRICS`. This avoids empty rows on every scorecard. The dashboard's labels are generated from the Python catalogue, and an experiment's primary metric and guardrails must be in its list.

## D64. CI fixtures: a real sample only where the license allows

CI must not download gigabytes or redistribute rows it may not. `datasets/fixtures/` holds about 1,000 rows per dataset: a real hash sample for Hillstrom (Apache-2.0), synthetic seeded rows with the real schema for Cookie Cats and Criteo (restrictive licenses). The fixtures exercise every dataset step in `make test`, but their numbers are not results.

## D65. Real-data statistical checks run the stats library on unit sums

Placebo A/A splits, semi-synthetic lifts and bootstrap resamples need thousands of analyses per dataset, so `python -m datasets realchecks` computes per-arm sums from the per-unit table and calls the same `analysis.stats` functions as the pipeline, instead of running the engine per split. `make datasets-check` separately shows the pipeline reproduces the independent reference. The checks test the statistics on real data; the bootstrap uses Poisson(1) weights within each arm.

## D66. Report what the real data say, including the unflattering parts

Cookie Cats' split is off (SRM p = 0.0086), which is real but above the 0.001 threshold, so it is shown as trusted and not re-weighted. CUPED reduces Hillstrom spend variance by only 0.04%, because `history` predicts little. The relative-lift estimate on sparse spend is biased upward in small halves, while the delta-method CI still covers the injected +5% in 93.6% of splits. All three are reported as findings with their reasons rather than hidden.

## D67. Freshness on replayed datasets with closed enrollment

The imported datasets stop enrolling after a week but their outcomes run to day 21, so the blocking freshness check (D36) failed even with the sink fully caught up. The limit became configurable (`ABP_FRESHNESS_MAX_LAG_HOURS`, default 3) and the dataset demo sets 360 hours, relying on its own lag wait and row counts instead. The general fix would be modelling an enrollment end date.

## D68. Demos run only the real datasets; the Kubernetes demo is removed

Several demo paths meant several sets of instructions and made-up experiments next to real ones. `make demo` now runs only the datasets, and the Helm chart's seed Job is gone, because CI has no copy of the datasets and two licenses forbid redistributing them; `make k3d-up` checks the dashboard and API without data. The simulator stays for validation (D59). `make demo` needs `make datasets` first, and end-to-end data flow inside the cluster is no longer tested.

## D69. Remove simulator tooling the real datasets made redundant

Everything built on generated data was sorted into must-stay (simulator, `make validate`, guardrail benches, fault tests, SDK path, CI fixtures) and could-go. The could-go targets (`simulate`, `analyze`, the phase 5 `pipeline-demo`, `delta-bootstrap`, `dashboard-data` and others) and about 1.1 GB of generated runs were removed. Their results files stay as records of their phases, and no test, validation or benchmark lost coverage.

## D70. v2: DuckDB SQL replaces PySpark for the analysis

The analysis reduces Parquet to per-unit sums and per-variant sufficient statistics for a few experiments a day; the largest input ever processed, full Criteo, is 14,677,295 events in 3,083 files ([replay.txt](results/datasets/replay.txt)). Spark ran only in local mode and cost a JRE, a large image and vulnerable bundled jars (D51). DuckDB over the same Parquet, as plain readable `.sql` files, was chosen over PySpark 4 or pandas/polars. A data set that outgrows one machine would need a distributed engine again.

## D71. SQL does row work and closed-form arithmetic; Python does distribution functions

DuckDB has no t, normal or χ² CDF or quantile functions. SQL computes everything up to test statistics, Welch df and the SRM χ², and a small Python step turns them into p-values and CIs with scipy, rather than writing CDF approximations in SQL. CUPED, mSPRT and BH stay in `analysis/stats` on the SQL sums. scipy remains the only source of distribution functions, and `analysis/stats` becomes the test oracle for the core scorecard.

## D72. Airflow replaces Dagster, porting each feature

The target job descriptions name Airflow, and most orchestration logic was already plain Python. Pipeline steps live in `pipeline/` with no Airflow imports and `airflow/dags/` only wires tasks, rather than writing logic into operators. Each Dagster feature was ported: daily schedule, one task per stage, one active run, blocking and warning checks, fingerprint-based late-data re-runs, backfill with cascade and webhook alerts (details in D78). Dagster's per-partition asset UI is lost, and Airflow gets its own image (D75).

## D73. CUPED and mSPRT kept as "advanced" columns

Both were already built and validated, and need only the sums the SQL engine produces: CUPED cut sessions variance by 43.8% ([n80.json](results/validation/n80.json)), and the mSPRT kept the A/A false-positive rate at 0.004 under daily peeking ([peeking.json](results/validation/peeking.json)). They are kept, computed by the numpy code, but moved off the headline scorecard into an Advanced section rather than deleted. The D32 power caveat still applies.

## D74. Tiered tolerances for engine parity

Floating-point sums depend on summation order, and errors grow from sums to p-values. Integers must match exactly, sufficient statistics and means to 1e-9 relative, and everything derived to 1e-7 relative (or 1e-12 absolute near zero), instead of one tolerance or comparing rounded values. A formula error shows up at 1e-3 or worse, so the tiers still catch real bugs; they now govern the comparison against frozen golden files (D79).

## D75. Airflow runs from its own image built on the official image

Airflow must be installed against its constraints, and uv would apply them to the whole analysis environment. So Airflow runs from an image `FROM` the official `apache/airflow` slim image, with this repo's `pipeline/` and `analysis/` packages installed under the same constraints. Those constraints pin the same duckdb, numpy and scipy as `uv.lock` ([airflow-versions.txt](results/v2/airflow-versions.txt)). The slim base also cut Trivy findings ([after/airflow-base.txt](results/v2/after/airflow-base.txt)), but lacks Postgres drivers, so `psycopg2-binary` and `asyncpg` are installed and tested explicitly.

## D76. SQL engine: change-day rows, compensated sums, only the needed metrics

Porting Spark's unit × day grid would mean windows over hundreds of millions of rows. [`03_unit_metrics.sql`](../analysis/sql/03_unit_metrics.sql) and [`04_suffstats.sql`](../analysis/sql/04_suffstats.sql) instead store a unit only on days its cumulative value changes and sum the changes, making the work O(events + units) ([analysis-bench.txt](results/v2/analysis-bench.txt)). Float sums use `fsum` and the SRM χ² adds terms in registry order, so re-runs are byte-identical regardless of thread count, and suffstats cover only the metrics an experiment needs. Results matched Spark within 1.7e-12 relative ([parity.txt](results/v2/parity.txt)); the cost is a delta step that is less obvious than a grid.

## D77. Running the SQL engine: file lists, parameters, threads and memory

The runner ([`analysis/sqlengine.py`](../analysis/sqlengine.py)) lists the Parquet files for the read range and passes them as a bound parameter, skipping statements over an empty list because DuckDB fails on them; SQL is never built with string formatting. Every stage is `CREATE OR REPLACE TABLE` so it accepts parameters, and thread count, memory limit and spill directory are overridable via `ABP_DUCKDB_*`. On full Criteo with a 2 GB limit it spills and finishes in a median 19.1 s at a 2.25 GiB peak ([analysis-bench-memlimit.txt](results/v2/analysis-bench-memlimit.txt)).

## D78. How the Airflow DAGs run the pipeline

The daily DAG fires at 02:00 UTC with no data interval and analyses the previous day; a first attempt with a data interval silently skipped the first configured day. Each `pipeline/steps.py` function is one task passing stage tables as Parquet, so failures are visible and retryable per stage. Warning checks fail their own task (red, alerted) while `finish` keeps the run successful, and a late-data DAG re-runs changed days through uniquely named triggered runs. Because `max_active_runs` doesn't cover backfills, results loads take a Postgres advisory lock; a concurrency test failed 12 of 18 times without it.

## D79. Removing PySpark and Dagster

With parity shown, the v1 path was removed. Before deleting it, Spark's output for seven parity cases was frozen into `testdata/golden/analysis/` and the SQL engine is compared with it under the D74 tiers, rather than keeping a JRE in CI or trusting only code that shares SQL semantics. Helm runs Airflow as three Deployments in this chart instead of the much larger official chart. `uv.lock` went from 101 to 43 packages ([after/deps.txt](results/v2/after/deps.txt)) and the pipeline image from 2.1 GB to 997 MB; an intended change to SQL output now requires deliberately regenerating the golden files.

## D80. Metric direction, run provenance and the v2 scorecard

The v1 scorecard coloured lifts by sign because metrics had no "good" direction. Each metric now has `direction` (`higher_is_better`, `lower_is_better`, `neutral`), replacing the guardrail-only `harmful` field, and the catalogue is upserted into Postgres in the same transaction as results. Each results row is stamped with engine, DuckDB version, SQL hash, run date and input fingerprint. The main table shows raw estimates coloured good/bad, with CUPED under Advanced; it can disagree in colour with the guardrail badge, which follows the decision basis ([v2/dashboard-e2e.txt](results/v2/dashboard-e2e.txt)).

## D81. Monitoring: kube-prometheus-stack beside the chart, alerts only on scraped metrics

kube-prometheus-stack is installed separately (`deploy/monitoring/`), and the app chart ships PodMonitors, rules and a dashboard behind flags that are off by default. Consumer lag comes from the broker, which keeps counting when the sink dies, and pipeline health from `pipeline_runs` exported by the results API, since Airflow 3.4 has no Prometheus endpoint. Only four alerts whose metrics are actually scraped are defined, each tested by `make rules-check`. A run that never starts is only caught 26 h later by `ResultsStale`.

## D82. Public module path, the pricing kit, and `metrics` in the admin API

Every Go module moved to `github.com/yluoc/experimentation_platform/<dir>` so outside code can import the SDK, which changed no runtime code ([v2/module-path/benchcmp.txt](results/v2/module-path/benchcmp.txt)). The pricing example is its own module built with `GOWORK=off`, as a consumer would, and the admin API accepts an experiment's `metrics` list, frozen once it starts. The pricing sim fixes the conversion effect so every true effect has a closed form. A first calibration seeded riders with correlated streams and looked over-covered; rider streams are now seeded through SplitMix64 (`RiderRNG`).
