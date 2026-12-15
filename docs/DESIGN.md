# abplatform design

How the platform works and why. `Dnn` references point to entries in [DECISIONS.md](DECISIONS.md), which records every non-obvious choice.

## 1. Goals and non-goals

**Goals**
- Deterministic, sticky assignment evaluated **locally** in a Go SDK (no network call per check), with layers (mutually exclusive within, independent across), targeting, holdouts and **safe ramping** (a unit never changes variant).
- An event pipeline (Protobuf → Kafka → hourly Parquet) with at-least-once delivery and idempotent output files.
- A statistically correct, *proven* correct analysis (Welch, delta method, CUPED, SRM, mSPRT), run daily by Airflow and shown by a results API and dashboard.
- Reproducibility: every number in the docs comes from a seeded command whose raw output is saved under `docs/results/`.

**Non-goals**
- Multi-tenant auth, RBAC, SSO (the admin API trusts its caller and records an `actor`); SDKs in languages other than Go (the spec and golden vectors in `testdata/` make one possible).
- Real-time *decision* analysis: winning is decided daily. The real-time path (§16) only decides whether an experiment is *safe to keep running*.
- Bayesian analysis, bandits, interference effects, CUPED for ratio metrics, high availability of the local stack.

## 2. Architecture

```
            admin HTTP                      gRPC WatchConfig (server stream)
 operator ─────────────► assignment svc ───────────────────────────────► Go SDK (in app)
                          │  ▲                                             │ local eval
                          ▼  │ LISTEN/NOTIFY                               │ exposures (async)
                        Postgres  ◄─── results ─── analysis (SQL+stats)    ▼
                          ▲                          ▲                   Kafka/Redpanda
                          │                          │ Parquet           (exposures.v1,
                   results API ◄── dashboard        sink ◄──────────────  metrics.v1)
                                                    Airflow schedules analysis daily
```

## 3. Data model (Postgres)

| Table | Purpose | Key constraints |
|---|---|---|
| `layers` | One hash space. `salt` is random and immutable. | `key`, `salt` unique |
| `experiments` | Belongs to one layer; own random `salt`; `unit_type`; status `draft → running → stopped`. | `salt` unique (never reused); `started_at` set iff not draft; `stopped_at` set iff stopped |
| `variants` | Variant key, `is_control`, `split` = range of the **experiment** hash space, JSON `payload`. | splits disjoint per experiment (`EXCLUDE … split WITH &&`); one control per experiment |
| `allocations` | Ranges of the **layer** hash space owned by an experiment. Ramp-up adds rows; `released_at` set on stop. | live ranges disjoint per layer (`EXCLUDE (layer_id WITH =, buckets WITH &&) WHERE released_at IS NULL`) |
| `targeting_rules` | One rule tree per experiment (protojson of `TargetingGroup`). | one per experiment |
| `holdouts`, `holdout_experiments` | A hash slice of units, with its own salt, that gets the default for every covered experiment. | `salt` unique |
| `config_versions` | Immutable published snapshots: `version`, `ConfigSnapshot` bytes, SHA-256. | append-only (trigger); `version` gap-free |
| `audit_log` | actor, action, entity, before/after JSON, resulting `config_version`. | written in the same transaction as the change |

Full DDL: [`assignment/migrations/0001_init.sql`](../assignment/migrations/0001_init.sql). Bucket ranges use the domain `bucket_range`: a half-open `int4range` `[start, end)` inside `[0, 10000)`. A unit's variant is fully determined by `(allocations, variants.split)`. The `results` table (one row per experiment, variant, metric and as-of date; migration `0002_results.sql`) is written by the analysis (§9).

## 4. Bucketing spec

All hashes are **xxHash64, seed 0**, over the UTF-8 bytes of `salt + ":" + unit_id`, reduced as an unsigned 64-bit integer modulo 10,000 (modulo bias ≈ 3·10⁻¹⁶, ignored). `u` is the unit ID of the experiment's `unit_type`; all experiments in a layer must share one `unit_type`, or mutual exclusion breaks (D13). The admin API and the SDK compiler enforce it.
```
layer_bucket(u)      = xxhash64(layer.salt      + ":" + u) % 10000
experiment_bucket(u) = xxhash64(experiment.salt + ":" + u) % 10000
holdout_bucket(u)    = xxhash64(holdout.salt    + ":" + u) % 10000
```

**Evaluating one layer for unit `u`:**
1. `b = layer_bucket(u)`. Find the running experiment `E` whose live allocation contains `b`. None → the unit is in no experiment of this layer.
2. If `u` is in an active holdout covering `E`, return the default (`inExperiment = false`, no exposure).
3. If `E`'s targeting rules evaluate false, return the default. A condition on a missing attribute is false for every operator, including `NEQ` and `NOT_IN` (D12). The unit does **not** fall through to another experiment in the layer.
4. `v = experiment_bucket(u)`. Return the variant whose `split` contains `v`, and log an exposure.

**Why this works** (Tang et al., "Overlapping Experiment Infrastructure", KDD 2010):
- *Within a layer:* a unit has one `layer_bucket`, and live allocations are disjoint (EXCLUDE constraint), so it is eligible for at most one experiment per layer.
- *Across layers:* different random salts make `layer_bucket_A(u)` and `layer_bucket_B(u)` independent and uniform. Each cross-layer pair is a factorial design; interactions average out of each main effect. Tested with a chi-square test on a 2×2 table over 1M IDs.
- *Second hash for the variant:* `experiment_bucket` is independent of `layer_bucket`, so the split is the same in every subset of layer buckets (ramping only adds buckets), and an experiment reusing freed buckets gets a fresh shuffle, limiting carryover.

**Ramping rule** (checked in `assignment/ramp`, property-tested against the real evaluator). While running:
- **Allowed:** adding free layer buckets. Existing units keep both buckets, so their variant cannot change.
- **Rejected (HTTP 409):** removing or shrinking allocations; changing a variant's `split`, key, control flag or **payload**; adding or removing variants; changing targeting, holdouts, `unit_type`, key, layer or primary metric. These need a **new experiment with a new salt**. Owner, description and hypothesis stay editable.
- *Why:* a unit that moves between variants carries treatment effects (learning, novelty, saved state) into control and biases the estimate; shrinking sends units back to the default with the same problem. Residual contamination is made visible: units seen in more than one variant are excluded and counted (§9).
- **Lifecycle:** starting requires splits covering `[0, 10000)` with no gaps, exactly one control and at least one allocation. Stopping sets `released_at`; freed buckets wait a cooldown (default 7 days, `-cooldown`) before reuse. A draft reserves its buckets on creation (D17). Deactivating a holdout while experiments run is allowed: its units can only *enter* experiments, as in a ramp-up (D18).

## 5. Config propagation

- **Publish:** one transaction per admin change: `LOCK TABLE config_versions IN EXCLUSIVE MODE` → apply → build the full `ConfigSnapshot` (running experiments only) → insert `version = max(version) + 1` → write `audit_log` → `NOTIFY config_published, '<version>'` → commit. The lock keeps versions gap-free and visible in order (a sequence could commit 6 before 5).
- **Snapshot:** immutable and complete (no deltas), stored as the exact protobuf bytes sent to SDKs, with SHA-256. It is compiled with the SDK's own evaluator (`eval.Compile`) before writing, so the server never publishes one an SDK would reject. Complete snapshots are idempotent and can't be applied out of order.
- **Stream:** gRPC `ConfigService.WatchConfig(since_version)` ([`config.proto`](../proto/abplatform/v1/config.proto)). The server keeps the latest snapshot in memory, sends it on connect if newer than `since_version`, then pushes each new one. `LISTEN config_published` wakes it; it also reloads after reconnect and every 30 s (`-resync`), so a missed notify only delays. Slow watchers skip to the newest version. If Postgres is down, it keeps serving the in-memory snapshot.
- **SDK:** holds the snapshot in an `atomic.Pointer` with rules precompiled; evaluation never blocks on the network. On disconnect it keeps the **last-known-good** snapshot and reconnects with capped exponential backoff and full jitter (base 100 ms, cap 30 s). On **cold start** `GetVariant` returns `inExperiment = false` and logs **no** exposure. A snapshot that fails to compile is rejected. Metrics: `abp_sdk_config_version`, `_stream_connected`, `_updates_total`, `_rejected_total`.

## 6. Exposure semantics

- **When:** `GetVariant` logs an exposure when it returns `inExperiment = true`, at the point of use. `Evaluate` (bulk, debugging) never logs. Holdout units and targeting misses log nothing.
- **Dedupe:** a per-process LRU (default 100k) keyed by `(unit_id, experiment_id, variant)`. The variant is in the key so a unit appearing in a second variant is still emitted and detectable (§9). Dedupe only saves volume; analysis uses the first exposure per unit and dedupes by `event_id`.
- **Batching:** each exposure gets a random UUIDv4 `event_id` in the SDK and goes into a bounded queue (default 10k) drained by a goroutine to Kafka (franz-go, linger 50 ms or 1000 events), keyed by `unit_id`.
- **Backpressure: drop with a counter, never block.** `GetVariant` is on the request path, so blocking would turn a Kafka outage into a product outage. Drops depend on queue state and time, not variant, so both arms lose units in proportion (less power, no SRM). *Residual risk:* a treatment that emits more events can make drops variant-correlated; SRM (§9) is the backstop, and the drop rate has an alert threshold. A dropped exposure's key leaves the LRU, so the next evaluation retries.
- **Counters** (`abp_sdk`): `exposures_emitted_total`, `exposures_dropped_total` (queue full or closed), `exposures_deduped_total`, `exposures_failed_total` (sink error after franz-go retries).

## 7. Event schemas

Defined in [`proto/abplatform/v1/events.proto`](../proto/abplatform/v1/events.proto). `event_id` is set at creation and reused by retries, so downstream dedupe removes transport duplicates. `ts` (UTC) is **event time** on the producer; the sink stores the Kafka record timestamp as `ingest_ts` (topics use `CreateTime`, so it is the producer's send time, D20). Topics `exposures.v1`, `metrics.v1` are keyed by `unit_id` with 6 partitions; changes follow `buf breaking` (FILE level), and an incompatible change means a new `.v2` topic.
```
ExposureEvent { event_id, ts, unit_id, unit_type, experiment_id, layer_id, variant, config_version }
MetricEvent   { event_id, ts, unit_id, unit_type, metric_name, value }
```

## 8. Storage layout

```
data/exposures/date=YYYY-MM-DD/hour=HH/exposures.v1-<partition>-<startOffset>-<endOffset>.parquet
data/metrics/date=YYYY-MM-DD/hour=HH/metrics.v1-<partition>-<startOffset>-<endOffset>.parquet
data/late/{exposures,metrics}/date=.../hour=.../...parquet

exposures: event_id, ts, unit_id, unit_type, experiment_id, layer_id, variant, config_version, ingest_ts, kafka_partition, kafka_offset
metrics:   event_id, ts, unit_id, unit_type, metric_name, value, ingest_ts, kafka_partition, kafka_offset
```

Parquet is zstd with `TIMESTAMP(MICROS, UTC)` timestamps; the columns above are defined once in [`sink/batch/rows.go`](../sink/batch/rows.go). **Placement** (`batch.Place`) is a pure function of the record, so replaying the same offsets produces the same files (D20). `date`/`hour` come from event time `ts` (UTC). **Late** (`ingest_ts − ts > lateness`, default 48h) → `data/late/...`, counted; analysis never reads `late/`. **Clock skew** (`ts − ingest_ts > 1h`) → placed by `ingest_ts`, counted.

**Flush and commit** ([`sink/consumer`](../sink/consumer/consumer.go)):
- Each partition is buffered by (late, date, hour). At 200k rows, about 32 MiB, or a 30 s-old row, **every** bucket of the partition is written as `*.parquet.tmp`, fsynced, renamed, and the directory fsynced. Only then is offset `last + 1` committed. Readers glob only `*.parquet`.
- **Crash between rename and commit:** on restart, files with `start ≥` the committed offset are uncommitted. The sink replays up to their largest `end` and flushes exactly there, rewriting the **same names with the same contents**; stale uncommitted files and `*.tmp` are removed. Tested with failpoints and by SIGKILLing the binary.
- Undecodable records go synchronously to `deadletter.v1` (with `source_topic`, `source_partition`, `source_offset`, `error` headers) before their offset is committed. Revoked partitions are flushed and committed; lost partitions are dropped without commit.
- **Duplicates:** each Kafka record is written exactly once, but the sink does **not** dedupe by `event_id`; **analysis does** (D24). A duplicate has the same `ts`, so it lands in the same date partition.

## 9. Analysis method

Notation: variants `t` (treatment) and `c` (control), `n_k` units in variant k, unit-level metric `Y_i`.

**Unit-level aggregation from first exposure.** Per (experiment, unit), take the first exposure time `t0_i` and its variant. `Y_i = Σ value` over the unit's metric events with `t0_i ≤ ts < analysis_end`, after dedupe by `event_id`. Pre-exposure events are excluded (they dilute the effect). Exposed units with no events get `Y_i = 0`; dropping them would condition on a post-treatment outcome. **Units seen in more than one variant** are excluded from all metrics and counted per experiment and per variant of first exposure. Above 0.1% of exposed units is flagged as a data-quality issue.

**Welch t-test (mean metrics).** With sample means `Ȳ_k` and sample variances `s_k²`:
```
Δ̂  = Ȳ_t − Ȳ_c
SE = sqrt(s_t²/n_t + s_c²/n_c)
df = (s_t²/n_t + s_c²/n_c)² / [ (s_t²/n_t)²/(n_t−1) + (s_c²/n_c)²/(n_c−1) ]       (Welch–Satterthwaite)
t  = Δ̂ / SE,   p = 2·(1 − F_t(|t|; df)),   CI = Δ̂ ± t_{1−α/2, df} · SE
```

From sufficient statistics: `Ȳ = S1/n`, `s² = (S2 − S1²/n)/(n−1)`, with `S1 = ΣY`, `S2 = ΣY²`, in float64. `analysis/stats/moments.py` raises an error rather than return a variance that lost more than about 6 digits to cancellation.

**Relative lift** `L = Ȳ_t/Ȳ_c − 1`, variance by the delta method (independent arms):
```
Var(L̂) ≈ s_t² / (n_t Ȳ_c²)  +  Ȳ_t² s_c² / (n_c Ȳ_c⁴),      CI = L̂ ± z_{1−α/2} · sqrt(Var(L̂))
```

**Ratio metrics (delta method).** For `R = ΣY/ΣX` per variant (e.g. clicks/impressions), randomized by user, units are the independent observations, not impressions. Per variant, with unit means `μ_x, μ_y`, variances `σ_x², σ_y²` and covariance `σ_xy` (this needs per-variant `n, ΣX, ΣY, ΣX², ΣY², ΣXY`; a naive per-impression t-test treats a user's correlated impressions as independent and under-covers):
```
R̂ = Ȳ / X̄
Var(R̂) ≈ (1 / (n μ_x²)) · [ σ_y² − 2 R σ_xy + R² σ_x² ]
Δ̂_R = R̂_t − R̂_c,   SE = sqrt(Var(R̂_t) + Var(R̂_c)),   z-test and normal CI
```

**CUPED** (Deng, Xu, Kohavi, Walker, WSDM 2013). Covariate `X_i` = the same metric in the `N` days (default 14) before the experiment **start**: one window for every unit, fully pre-treatment. Units with no pre-period data get `X_i = 0` (a new-user rate is reported). θ is **pooled** across variants:
```
θ = Σ_k Σ_{i∈k} (X_i − X̄_k)(Y_i − Ȳ_k) / Σ_k Σ_{i∈k} (X_i − X̄_k)²     (pooled within variants, D25)
Y_i' = Y_i − θ (X_i − X̄)         (X̄ = mean over all units of the experiment)
```

Welch then runs on `Y'`, with `mean(Y'_k) = Ȳ_k − θ(X̄_k − X̄)` and `var(Y'_k) = s²_y − 2θ s_xy + θ² s²_x`. Since `X` is pre-treatment, the estimate stays unbiased. With the within-variant θ the adjusted difference equals the OLS coefficient on the variant dummy in `Y ~ 1 + T + X` (Frisch–Waugh–Lovell; tested against statsmodels to 1e-9). Variance reduction is reported as `1 − SE²(Δ')/SE²(Δ)`, ≈ `ρ²(X, Y)` within variants. Mean metrics only; ratio metrics use the raw delta method (D25).

**Sample-ratio mismatch (SRM).** Chi-square goodness of fit of the **analyzed** unit counts `O_k` (after excluding multi-variant units) against the configured split weights `w_k` (shares of the experiment hash space, unaffected by ramping). A flagged experiment's results are marked **untrusted** and the dashboard shows a banner; the threshold is strict because every experiment is checked every day:
```
E_k = N · w_k,   χ² = Σ_k (O_k − E_k)² / E_k,   df = K − 1,   flag if p < 0.001
```

**Always-valid p-values (mSPRT)** (Johari, Koomen, Pekelis, Walsh, Operations Research 2022). Normal mixture over the effect with mixing variance τ². At look `t`, with estimate `Δ̂_t` and variance `V_t = SE_t²`:
```
Λ_t = sqrt( V_t / (V_t + τ²) ) · exp( τ² Δ̂_t² / (2 V_t (V_t + τ²)) )
p_t = min( p_{t−1}, 1 / Λ_t ),   p_0 = 1
```

Rejecting when `p_t ≤ α` controls type-I error at α under continuous monitoring. τ (D26) = relative MDE (default 2%) × pre-period mean (pooled `X̄` for mean metrics, `ΣX_num/ΣX_den` for ratios), taken from the **first** daily snapshot and then fixed. It runs on the raw (not CUPED) estimate from each day's cumulative sufficient statistics. The guarantee assumes independent Gaussian increments; units keep accruing events, so here it is approximate (the validation suite measures it under daily peeking).

**Decision basis.** Results rows have raw and (for mean metrics) CUPED columns. `decision_basis` says which one `p_value_bh` and `guardrail_status` use: CUPED for mean metrics, raw for ratios. **Multiple metrics:** raw p-values are always shown. Benjamini–Hochberg applies across *secondary* metrics only. The primary metric is pre-registered (`experiments.primary_metric`); guardrails are never adjusted.

**Guardrails.** Each guardrail metric's harmful direction comes from its `direction` in `analysis/metrics.py` (e.g. `latency_ms` is `lower_is_better`; a `neutral` metric cannot be a guardrail), with a relative tolerance `δ` (e.g. 2%). Using the 95% CI of the relative lift, oriented so harm is negative:
- `FAIL`: the CI lies entirely on the harmful side of 0.
- `PASS`: the CI's harmful bound is within `δ` (non-inferiority shown).
- `INCONCLUSIVE`: anything else.

**Implementation: DuckDB SQL + numpy (D74).** Rows and closed-form arithmetic in SQL; distribution functions and iterative methods in Python. [`analysis/sqlengine.py`](../analysis/sqlengine.py) runs six `.sql` files in order, in one DuckDB session per run date:

| Stage | What it computes |
|---|---|
| `00_inputs.sql` | parameter tables: the registry (experiments, variants, weights, windows, `pre_days`) and the metric catalogue from `analysis/metrics.py` |
| `01_events.sql` | reads `data/{exposures,metrics}/date=*/hour=*/*.parquet` (never `late/` or `*.tmp`), prunes `date=` partitions to the run's range, dedupes by `event_id` keeping the earliest `(ingest_ts, partition, offset)` |
| `02_exposure_table.sql` | per (experiment, unit): first exposure `t0`, its variant, the first conflicting exposure `t_conflict` |
| `03_unit_metrics.sql` | per unit and as-of day: cumulative raw metrics from `t0`, and the pre-period covariates |
| `04_suffstats.sql` | per (experiment, variant, metric, as-of day): `n, ΣY, ΣY², ΣX, ΣX², ΣXY` |
| `05_scorecard.sql` | means, Welch effect, SE and df for mean metrics; delta-method ratio, SE and relative lift for ratio metrics; test statistics; SRM χ² |

Python ([`analysis/results.py`](../analysis/results.py) over [`analysis/stats/`](../analysis/stats/)) adds t/normal quantiles and CDFs, the χ² survival function, CUPED's θ and adjusted variance, mSPRT and its running minimum, and Benjamini–Hochberg, all from the SQL sums.
- **Outputs.** A run for date D writes `results/date=D/suffstats.parquet`, `results.parquet` and `summary.json` for every as-of day from the start to D, and upserts Postgres `results` on (experiment, variant, metric, as_of_date). Each snapshot uses only events before its own end, so re-runs are idempotent and the mSPRT gets its looks.
- **Inputs.** `analysis/metrics.py` gives each metric's kind (mean or ratio), raw events, `direction` and whether it is heavy-tailed. The registry comes from `experiments.json` or Postgres (`ABP_REGISTRY=postgres`; D38).
- **How it's checked.** `analysis/stats` is the oracle (scipy/statsmodels or closed-form tests), and the SQL output is compared against it (`analysis/tests/test_sql_stages.py`, `test_pricing_metrics.py`) and against golden files ([parity-golden.txt](results/v2/parity-golden.txt)). On the real datasets it matches an independent pandas/scipy analysis ([v2/datasets/](results/v2/datasets/)).
- **Trade-off.** DuckDB runs on one node, so horizontal scale is given up ([analysis-bench.txt](results/v2/analysis-bench.txt), [analysis-bench-memlimit.txt](results/v2/analysis-bench-memlimit.txt)). The stages are plain enough to port to Spark SQL or a warehouse, untested (D70).

## 10. Failure modes

| Failure | Detection | Behavior |
|---|---|---|
| Config server down | SDK stream errors; config age grows; health check | SDKs keep the last-known-good snapshot and reconnect with backoff. New SDK processes serve defaults (no exposures). Admin changes are unavailable, never half-applied. |
| Postgres down | admin API 5xx; LISTEN connection drops | Config server serves its in-memory snapshot. Publishes fail atomically. Analysis writes fail; the run alerts and a re-run repeats it. |
| Kafka down | producer errors; `exposures_dropped` rises; sink lag | SDK queue fills, then drops with a counter (§6); evaluation unaffected. Fewer units, no bias. Drop-rate alert. |
| Late events | `ts` vs `ingest_ts`; `late_events` counter | Within 48h: lands in its event-time partition, and the late-data DAG re-runs that date and later ones (§13). Older: `data/late/`, counted, not analyzed. |
| Duplicate events | duplicate `event_id` rate check | Kept by the sink, removed by analysis dedupe. Above threshold: warning (likely producer bug). |
| Undecodable record | `decode_errors_total`, `dead_lettered_total` | Sent to `deadletter.v1` with its source position, then skipped. |
| Partially written partition | leftover `.tmp`; freshness check | Only renamed `*.parquet` are visible; `.tmp` is overwritten on retry and cleaned on start. |
| Clock skew on producers | `|ts − ingest_ts|`; `clock_skew_events` | Events > 1h in the future are placed by `ingest_ts`. First exposure per unit makes small skew harmless. |
| Unit in two variants | exposure table count | Excluded and reported (§9); flagged above 0.1%. |
| Exposure loss in one arm | SRM check | Results marked untrusted; banner. |

## 11. Validation plan

A simulator with known ground truth (§12) produces sufficient statistics directly for thousands of runs (fast path: the simulator's model, a numpy twin of the SQL suffstats and the production `analysis.results`, D29), plus one end-to-end run through Kafka, the sink and the SQL engine that must match it. A failing check means a bug is fixed, not the test tuned. `make validate` runs (results: [RESULTS.md](RESULTS.md)):
1. **A/A:** 2,000 runs each for a mean, a heavy-tailed and a ratio metric; the 95% binomial CI of the false-positive rate at α = 0.05 must contain 0.05 (with and without CUPED; p-value histograms and QQ plots).
2. **Injected effects** (+1%, +2%, +5%): CI coverage ≈ 95%, bias, power, CUPED variance reduction and sample size for 80% power.
3. **Ratio metric:** naive per-impression vs delta-method coverage.
4. **Peeking:** 28 daily A/A looks; naive "stop at first p < 0.05" vs mSPRT (≤ 0.05), and mSPRT's power cost.
5. **SRM:** treatment exposure loss of 0.5%, 1%, 2% → detection rate; false-alarm rate ≈ 0.001; bias under SRM (outcome-dependent drop mode, D30).
6. **End-to-end consistency:** real pipeline vs fast path, same seed.

## 12. Simulator

[`simulator/`](../simulator/) produces traffic with **known ground truth**. A per-user propensity `λ ~ LogNormal(−σ²/2, σ)` (mean 1) drives session rate before and during the experiment, so the 14-day pre-period predicts outcomes. Metrics: sessions, impressions, clicks (per-user CTR from a Beta), revenue (3% purchase probability, lognormal amount) and latency_ms. Effects are multiplicative from first exposure, so `ground_truth.json` gives the exact effect on every sum and ratio (D23). Assignment uses the real Go evaluator (`sdk/go/cmd/assign`, D21). Seeded faults: `--drop-treatment-exposures`, `--duplicate-rate`, `--late-rate`, `--cross-variant-units`. `sink/cmd/emit` encodes real Protobuf events and produces them to Kafka or writes Parquet through the sink's `batch` package (D22).

## 13. Orchestration

Two Airflow 3 DAGs ([`airflow/dags/`](../airflow/dags/)) are thin wrappers: every step is a plain function in [`pipeline/`](../pipeline/) with no Airflow imports, tested without Airflow (D72, D78).

```
abplatform_daily (02:00 UTC, catchup, one run at a time)
  begin ─► freshness ─┐
        └► schema ────┴► exposure_table ► unit_metrics ► suffstats ► results ► load ─┐
   finish (all_done) ◄── volume, duplicates, srm_checks, guardrail_checks ◄──────────┘

abplatform_late_data (every 30 min): stale dates from pipeline_runs ─► trigger abplatform_daily per date
```

- **Which day.** The run firing at D+1 02:00 UTC analyses the closed UTC day D (two hours of sink settle time); a late-data re-run names its day in `conf.run_date`. It recomputes every daily snapshot of every experiment from its start to D (D27), one SQL stage (§9) per task, each in its own DuckDB session, passing tables on as Parquet. Outputs in `<results_root>/date=D/` are byte-identical to `python -m analysis --date D`.
- **Writes and idempotency.** `load` upserts `results`; `srm_checks` sets `trust_status`; both take an advisory lock, since a backfill can run beside a scheduled run. Outputs are written to a temporary sibling and swapped in (D39). Day D depends only on raw files, so a re-run gives identical bytes and the same rows apart from `computed_at`. Each run records a `pipeline_runs` row (run date, input fingerprint, engine, times, status, trigger, inputs, check results).
- **Late data and backfills (D34).** Results are cumulative, so a late event (within 48h) landing in partition d invalidates every run date D ≥ d. The fingerprint covers the registry and every input file's path, size and mtime; a date is stale when its newest finished run's fingerprint differs from the files now. `abplatform_late_data` re-runs each stale date whose files have settled for 5 minutes, plus every later analysed date, once per change. `make backfill START=… END=…` runs `airflow backfill create` for the range and later dates (`NO_CASCADE=1` to opt out).
- **Data-quality checks (D36).** A blocking failure stops everything downstream. A warning fails only its own task (alert sent); `finish` runs on `all_done`, so the run and results stay successful.

  | Check | Task | Severity | Fault that triggers it |
  |---|---|---|---|
  | Freshness: newest hour ≤ 3 h before the end of D | freshness | **blocking** | `--outage-start … --outage-hours` at the end of the window |
  | Schema: required columns, no null/empty keys | schema | **blocking** | `--schema-drift-date` |
  | Volume: ±50% of the trailing 7-day median | volume | warn | a whole-day `--outage-…` |
  | Duplicates: ≤ 2% of rows repeat an `event_id` | duplicates | warn | `--duplicate-rate 0.05` |
  | SRM (p < 0.001) → results untrusted | srm_checks | warn | `--drop-treatment-exposures` |
  | Guardrail FAIL on the latest day | guardrail_checks | warn | a harmful latency effect |
- **Alerts and runtime.** Failed checks and unexpected task errors are POSTed as JSON to `ABP_ALERT_WEBHOOK` (locally the stub `pipeline/webhook.py`); a failed POST never fails the run. Run status is also exported to Prometheus (§18). Airflow runs from its own image on the official slim `apache/airflow` image (D75, D79), LocalExecutor, metadata in its own Postgres database: `airflow standalone` on :8080 in compose; scheduler, API server and DAG processor in Helm.

## 14. Results API and dashboard

The results API ([`resultsapi/`](../resultsapi/), Go, pgx, :8091) reads Postgres and proxies `/api/admin/*` to the assignment admin API (D40). It also serves the built dashboard. NaN and ±Inf are encoded as `null`; timestamps are UTC. Experiments with results but no `experiments` row are `unregistered` (D41); trust, freshness and banner rules are D42.

| Route | Returns |
|---|---|
| `GET /api/experiments[/{id}]` | status, owner, layer, dates, trust, freshness, banner flag, primary-metric headline per treatment |
| `GET /api/experiments/{id}/results?as_of=` | scorecard rows for one as-of date (default newest) with `metric_direction`, `verdict` and provenance (`engine`, `sql_version`, `run_date`, `input_fingerprint`, …) |
| `GET /api/experiments/{id}/timeseries?metric=` | per day and treatment: n, raw and CUPED relative effect with CI, p, always-valid p, SRM flag |
| `GET /api/experiments/{id}/health` | trust, freshness, expected split, exposed and new units per variant per day, SRM p per day |

The **dashboard** ([`dashboard/`](../dashboard/), React + TS + Vite + Recharts) has a list (lift with CI, trust badge), a detail page with an SRM/stale banner and three tabs, and an admin page (start / stop / ramp, create experiment and layer; 409 for unsafe ramps). The *Scorecard* tab (D80) shows primary, secondary and guardrail metrics from the raw estimate, coloured by metric direction, with CUPED, always-valid p and BH p in a collapsed **Advanced** section ("CUPED not applicable" without pre-period data, D62). *Time series* shows cumulative lift and naive vs always-valid p against α; *Health* shows units per variant and the SRM p per day.

## 15. Deployment and CI

- **Compose** (`make demo`): postgres, redpanda, assignment, sink, resultsapi, airflow, and a one-shot `pipeline` container that replays the real datasets (§17). **Helm on k3d** (`make k3d-up`, `deploy/helm/abplatform`): the same services, plus a setup Job (topics, migrations, Airflow db), no demo data (D68). Init containers wait for migrations or topics (D48).
- **Images** (`deploy/docker/`): Go services on distroless/static as uid 65532; a Python `pipeline` tools image; the `airflow` image (D46, D75, D79).
- **CI** (`.github/workflows/`): `ci.yml` on every push/PR, `images.yml` on main (build, Trivy, push, k3d smoke test), `nightly.yml` (A/A calibration gate) (D49, D51).

## 16. Real-time guardrails and auto-kill

The daily analysis (§9) answers "did the treatment **win**?" and never changes an experiment. A streaming job answers "is it **safe to keep running**?" from Kafka, in event-time 1-minute windows evaluated every second, using only always-valid tests and fixed rules. It can only **stop** an experiment, and only if the owner enabled `auto_kill_enabled`. A killed experiment's data still flows through the daily analysis.

**Data flow.** SDK `client.Track` → `metrics.v1` and `GetVariant` → `exposures.v1` → the guardrails job (`guardrails/cmd/guardrails`: engine, detect, actions) → Postgres `guardrail_status`, `_windows`, `_actions`, `_checkpoints` → results API `/api/experiments/{id}/live` → the dashboard's "Live health" tab (polls every 5 s). A kill goes through the admin API, which publishes a new config version, so SDKs serve control.

**Events.** `MetricEvent.assignments` (field 7, `repeated Assignment{experiment_id, variant, config_version}`) is filled by `client.Track` from local evaluation **without logging an exposure** (`eval.EvaluateInto`), so tracking never inflates exposure counts (D57). Untagged events are joined to exposures on `unit_id`. Metrics: `request`, `error`, `crash` (counts) and `latency_ms`.

**Engine** (`guardrails/engine`):
- **Time:** watermark = newest event time − **2 minutes**; events for closed windows are dropped and counted. State per running experiment and variant: cumulative counts since start and the last 90 minutes of windows.
- **Units** count once, at first exposure. An exposure in another variant is a counted conflict and the unit stays in its first variant, the right owner of its errors (D57).
- **Untagged join:** `Units` (TTL **24 h**, cap **2,000,000**; beyond it units count for SRM but aren't joinable) and `Pending` (cap **100,000** events, dropped when their window closes). Size per unit: [state_size.txt](results/guardrails/state_size.txt) (D53).
- **Latency histogram** (`guardrails/hist`): log buckets, ratio 1.04 (±2%), 400 buckets from 0.1 ms; mergeable and serializable.

**Checks** (defaults in migration 0004; per-experiment overrides):

| Check | Type | Rule | Default |
|---|---|---|---|
| `error_rate` | `rate_increase` | mSPRT on p_t − p_c (cumulative), always-valid p < α **and** p_t − p_c > threshold, both arms ≥ min_sample requests | α 0.01, +0.2 pp, 1,000 req, auto_kill |
| `crash_rate` | `rate_increase` | same | α 0.01, +0.1 pp, 1,000 req, auto_kill |
| `latency_p99` | `percentile_ratio` | p99_t / p99_c > threshold in each of the last N closed windows, each with ≥ min_sample requests per arm | 1.5×, 3 windows, 200 req, auto_kill |
| `error_rate_max` | `absolute_max` | errors/requests of the treatment over the last N closed windows > threshold | 5%, 5 windows, 500 req, auto_kill |
| `srm` | `srm` | Dirichlet-multinomial anytime-valid test (Lindon & Malek 2022) on cumulative new units vs the configured split | α 0.001, 100 units, **alert** |

- Reference functions: `analysis/stats/sequential.py`; the Go port `guardrails/detect` is tested against golden vectors (`testdata/guardrail_vectors.json`, `make vectors`).
- mSPRT (D54): normal mixture with τ = 5 × threshold (0.01 if the threshold is 0), pooled variance, always-valid p = running minimum of 1/LR, one look per evaluation once min_sample is met.
- **Platform-incident guard** (D55): control is *degraded* when its error rate over the last 5 closed windows is > 2× **and** > +1 pp above its own previous 30 windows (≥ 500 requests), **or** above half the experiment's `error_rate_max` threshold. Then every triggered check except SRM becomes `incident`: alert, never kill.

**Safety rails** (`guardrails/actions`, D56):
- `auto_kill` → `POST /experiments/{id}/stop` with `X-Actor: guardrail-bot` and a `reason` stored in `audit_log.reason`. The `Stopper` interface has one method: the bot cannot delete, ramp or edit.
- **Idempotent:** a partial unique index allows one `kill` row per experiment, claimed (`pending`) before the call and finished `done` or `failed` (retried on the next trigger; a 409 counts as done).
- **Circuit breaker:** more than 3 distinct experiments asking to be killed within 10 minutes → further kills become `kill_suppressed`, plus one `circuit_open` alert.
- **Cooldown:** one alert per (experiment, check) per 15 minutes; incident alerts at most every 30 minutes. `auto_kill_enabled = false` (default) → alert only; `dry_run = true` → a `would_kill` row and an alert.

**Exactly-once restart** (D53). The job reads partitions directly (no consumer group). Every 5 s it writes the whole engine state **and** the Kafka offsets it covers in one Postgres statement (`guardrail_checkpoints`), and resumes from both. Outputs are upserts and actions idempotent, so a replay only rewrites rows (`TestRestartDoesNotDoubleCount`). Metrics on `:9103/metrics` (`abp_guardrails_*`).

## 17. Real datasets

Three public A/B tests run as **imported experiments** and are the default data of `make demo`; the simulator stays the source for validation (D59). `make datasets` downloads and checksums the CSVs; adapters in `datasets/adapters/` add seeded synthetic timestamps and deterministic event ids (D60); `bin/replay` sends them through Kafka or writes the sink's Parquet layout directly (D61). `datasets/reference.py` is an independent pandas/scipy analysis of the raw rows.

| | Hillstrom (id 900) | Cookie Cats (901) | Criteo uplift v2.1 (902) |
|---|---|---|---|
| Units | 64,000 customers | 90,189 players | 13,979,592 users (5% sample: 698,231) |
| Arms (intended split) | no_email (control), mens_email, womens_email (1/3 each) | gate_30 (control), gate_40 (50/50) | control, treatment (15/85) |
| Metrics (primary first) | spend, visit, conversion, conversion_per_visit | active_d7, active_d1, gamerounds | visit, conversion, conversion_per_visit |
| Pre-period | `history` as spend at day −7 → CUPED covariate | none → CUPED not applicable (D62) | none |

Assignment is the dataset's own; SRM is tested against the intended split. Imported experiments are `stopped` and read-only; metric lists are per experiment (D63). Criteo is intent to treat: `treatment` is ad eligibility, `exposure` is not analysed. Checks: `make datasets-check` (pipeline = reference), `make datasets-kafka` (Kafka = direct), `make datasets-realchecks` (D65); CI uses ~1,000-row fixtures (D64). Results: [RESULTS.md](RESULTS.md).

## 18. Monitoring and SLOs

- **Install.** `make monitoring-up` installs kube-prometheus-stack 96.2.1 (pinned in `deploy/monitoring/`) in its own namespace. The app chart only ships PodMonitors (assignment, results API, sink, Redpanda), a PrometheusRule and a Grafana dashboard ConfigMap, behind `metrics.*` flags that are off by default (D81). PodMonitors, because the sink has no Service. Alertmanager posts to `pipeline/webhook.py`.
- **Not scraped:** Airflow 3.4 has no Prometheus endpoint, and the guardrails job isn't in the chart. The results API exports pipeline health from `pipeline_runs`: `abp_results_latest_run_timestamp_seconds{experiment,status}`, `abp_pipeline_last_run_success`, `abp_pipeline_last_run_timestamp_seconds`, `abp_pipeline_runs{status}`.
- **Alerts:** four, each with a runbook ([`docs/runbooks/`](runbooks/README.md)), unit-tested with `promtool test rules` (`make rules-check`, in CI).

| SLO | Target | How it is measured | Alert |
|---|---|---|---|
| Results freshness | Results for day D by **06:00 UTC on D+1** (run fires 02:00 UTC) | `pipeline_runs.finished_at` of the successful run for D, minus D+1 00:00 UTC; `abp_results_latest_run_timestamp_seconds`, `abp_pipeline_last_run_success` | `PipelineRunFailed`; `ResultsStale` (> 26 h since the last successful run for a running experiment) |
| Config propagation | **p99 < 100 ms** from an admin change (POST `/ramp`) to the SDK installing the snapshot | `make bench`: `TestPropagationLatency`, 100 publishes against compose ([`docs/results/phase1-bench.txt`](results/phase1-bench.txt)) | None: the assignment service exports no config metrics (D50) |

**Known gap.** `PipelineRunFailed` fires within one scrape and rule evaluation ([`docs/results/v2/alerts/`](results/v2/alerts/)), but a run that never starts (scheduler down, DAG paused) is only caught by `ResultsStale`, 26 hours later. Closing it needs Airflow's scheduler heartbeat in Prometheus.
