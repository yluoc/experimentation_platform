# abplatform design

Status: updated in phase 11 (new §17, real datasets). Phase 10 added §16 (real-time guardrails) and changed the §1 non-goals. Phase 2 changed §7, §8, §10 and added §12. Later phases may change this document; every deviation also gets an entry in [DECISIONS.md](DECISIONS.md).

## 1. Goals and non-goals

**Goals**

- Deterministic, sticky assignment of units (users, devices) to experiment variants, evaluated **locally** in a Go SDK with no network call per check.
- Layers: experiments in one layer are mutually exclusive; experiments in different layers are independent, so many experiments can run on the same traffic.
- Targeting rules, holdouts, and **safe ramping**: a unit never changes variant during an experiment.
- An event pipeline (Protobuf → Kafka → hourly Parquet) with at-least-once delivery and idempotent output files.
- An analysis engine that is statistically correct and *proven* correct: Welch t-test, delta method for ratio metrics, CUPED, SRM checks, always-valid sequential p-values (mSPRT).
- A daily orchestrated pipeline (Airflow), a results API and a dashboard.
- Reproducibility: every number in the docs comes from a seeded command whose raw output is saved under `docs/results/`.

**Non-goals**

- Multi-tenant auth, RBAC, SSO. The admin API trusts its caller and records an `actor` string.
- SDKs in languages other than Go. The bucketing spec and golden vectors (`testdata/`) make another SDK possible, but none is built.
- Real-time *decision* analysis. Whether an experiment won is decided daily, plus intra-day reruns at most hourly. The real-time path (§16, phase 10) decides only whether an experiment is *safe to keep running*.
- Bayesian analysis, multi-armed bandits, interference/network effects, and CUPED for ratio metrics.
- High availability of the local stack (single Postgres, single Redpanda node).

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

Full DDL: [`assignment/migrations/0001_init.sql`](../assignment/migrations/0001_init.sql). Summary:

| Table | Purpose | Key constraints |
|---|---|---|
| `layers` | One hash space. `salt` is random and immutable. | `key`, `salt` unique |
| `experiments` | Belongs to one layer; own random `salt`; `unit_type`; status `draft → running → stopped`. | `salt` unique (never reused); `started_at` set iff not draft; `stopped_at` set iff stopped |
| `variants` | Variant key, `is_control`, `split` = range of the **experiment** hash space, JSON `payload`. | splits disjoint per experiment (`EXCLUDE … split WITH &&`); one control per experiment |
| `allocations` | Ranges of the **layer** hash space owned by an experiment. Ramp-up adds rows; `released_at` set on stop. | live ranges disjoint per layer (`EXCLUDE (layer_id WITH =, buckets WITH &&) WHERE released_at IS NULL`); `(experiment_id, layer_id)` FK keeps the layer consistent |
| `targeting_rules` | One rule tree per experiment (protojson of `TargetingGroup`). | one per experiment |
| `holdouts`, `holdout_experiments` | A holdout is a hash slice of units, with its own salt, that receives the default for every covered experiment. | `salt` unique |
| `config_versions` | Immutable published snapshots: `version`, serialized `ConfigSnapshot` bytes, SHA-256. | append-only (trigger rejects UPDATE/DELETE); `version` gap-free |
| `audit_log` | actor, action, entity, before/after JSON, resulting `config_version`. | written in the same transaction as the change |

Bucket ranges use the domain `bucket_range`: a half-open `int4range` `[start, end)` inside `[0, 10000)`.

Note on naming: the brief describes `allocations` as "bucket ranges per variant". This design has two levels of ranges (§4): `allocations` holds the experiment's ranges in the *layer* hash space, and `variants.split` holds each variant's range in the *experiment* hash space. A unit's variant is fully determined by `(allocations, variants.split)`.

The `results` table (one row per experiment, variant, metric and as-of date; `assignment/migrations/0002_results.sql`) is written by the analysis engine (§9).

## 4. Bucketing spec

All hashes are **xxHash64, seed 0**, over the UTF-8 bytes of `salt + ":" + unit_id`, reduced as an unsigned 64-bit integer modulo 10,000. The modulo bias is below 2⁶⁴ mod 10⁴ / 2⁶⁴ ≈ 3·10⁻¹⁶ and is ignored.

```
layer_bucket(u)      = xxhash64(layer.salt      + ":" + u) % 10000
experiment_bucket(u) = xxhash64(experiment.salt + ":" + u) % 10000
holdout_bucket(u)    = xxhash64(holdout.salt    + ":" + u) % 10000
```

`u` is the unit ID of the experiment's `unit_type`, taken from the caller's unit context. All experiments in a layer must use the same `unit_type` (D13): mutual exclusion only holds if they all hash the same ID. The admin API and the SDK compiler both enforce this.

**Evaluation of one layer for unit `u`:**

1. `b = layer_bucket(u)`. Find the running experiment `E` whose live allocation contains `b`. If there is none, the unit is not in any experiment in this layer.
2. If `u` is in an active holdout that covers `E`, return the default (`inExperiment = false`, no exposure).
3. If `E` has targeting rules and they evaluate false, return the default. A condition on an attribute the unit doesn't have is false for every operator, including `NEQ` and `NOT_IN` (D12). The unit does **not** fall through to another experiment in the layer, because that would make assignment in one experiment depend on another experiment's targeting.
4. `v = experiment_bucket(u)`. Return the variant whose `split` contains `v`, and log an exposure.

**Why layers give mutual exclusion within and independence across** (Tang, Agarwal, O'Brien, Meyer, "Overlapping Experiment Infrastructure: More, Better, Faster Experimentation", KDD 2010):

- *Within a layer:* each unit has exactly one `layer_bucket`, and live allocations in a layer are disjoint (a database EXCLUDE constraint). So a unit is eligible for at most one experiment per layer. Use one layer for experiments that touch the same parameters and must not interact.
- *Across layers:* layers have different random salts. Treating xxHash64 as a pseudo-random function, `layer_bucket_A(u)` and `layer_bucket_B(u)` are independent and uniform, so membership in layer A tells you nothing about layer B. Each pair of experiments in different layers is a factorial design, and interactions average out of each main effect. Phase 1 tests this with a chi-square test on the 2×2 contingency table over 1M IDs.
- *Why a second hash for the variant:* the variant comes from `experiment_bucket`, which is independent of `layer_bucket`. So (a) the split is the same in every subset of the experiment's layer buckets, and ramping only has to add layer buckets; (b) a new experiment re-using freed layer buckets gets a fresh, independent shuffle (new salt), which limits carryover from the previous experiment in those buckets.

**Ramping rule.** While an experiment is running:

- **Allowed:** adding layer buckets (new `allocations` rows that are free in the layer). Units in the new buckets enter the experiment; units already in it keep their bucket and their `experiment_bucket`, so their variant cannot change.
- **Rejected (HTTP 409):** removing or shrinking allocations; changing any variant `split`, key, control flag or **payload** (a payload change is a different treatment); adding or removing variants; changing targeting rules, holdouts, `unit_type`, the experiment key, the layer, or the primary metric. Any of these needs a **new experiment with a new salt**. Owner, description and hypothesis may still be edited. The check lives in `assignment/ramp` and is property-tested against the real evaluator.

*The contamination this prevents:* if a unit moves from treatment to control mid-experiment, its later metrics are attributed to control while it still carries effects of treatment (learning, novelty, saved state). Control is no longer a clean counterfactual, and the effect estimate is biased toward zero, or in either direction for persistent effects. Shrinking an allocation sends units back to the default experience, which has the same problem for their post-exposure metrics. Changing the split moves units between variants directly. Restarting with a new salt reshuffles everyone, and the analysis starts from new first exposures. Units seen in more than one variant are excluded and counted (§9), which turns any residual contamination into a visible data-quality number instead of hidden bias.

Starting an experiment requires: variant splits cover `[0, 10000)` with no gaps, exactly one control, and at least one allocation. Stopping sets `released_at` on its allocations. The admin API applies a configurable cooldown before freed buckets can be reallocated (default 7 days, `-cooldown`) to limit carryover. A draft reserves its buckets as soon as it is created (D17). Deactivating a holdout is allowed while covered experiments run: its units can only *enter* experiments, which is as safe as a ramp-up (D18).

## 5. Config propagation

- **Publish:** every admin change that affects evaluation runs one transaction: `LOCK TABLE config_versions IN EXCLUSIVE MODE` → apply the change → build the complete `ConfigSnapshot` (running experiments only) → insert with `version = max(version) + 1` → write `audit_log` → `NOTIFY config_published, '<version>'` → commit. The lock serializes publishes, so versions are gap-free and become visible in version order. A Postgres sequence would allow version 6 to commit before version 5, and a watcher at 6 would never see 5.
- **Snapshot:** immutable, complete (no deltas), and stored as the exact protobuf bytes sent to SDKs (deterministic marshaling, SHA-256 stored). Before writing it, the server compiles it with the SDK's own evaluator (`eval.Compile`), so it never publishes a snapshot an SDK would reject. Its size grows with the number of running experiments: a few KB each. Full snapshots make every message self-contained and idempotent, and an SDK can never apply deltas in the wrong order.
- **Stream:** gRPC `ConfigService.WatchConfig(since_version)` (see [`config.proto`](../proto/abplatform/v1/config.proto)). The server holds the latest snapshot in memory. On connect it sends that snapshot if `version > since_version`, then pushes each new version. A `LISTEN config_published` connection wakes the server, and it reloads the newest row. It also reloads after every reconnect and at least every 30 s (`-resync`), so a missed notification can only delay an update, never lose it. If several versions are published while a send is in flight, a watcher gets only the newest one; snapshots are complete, so nothing is lost. If Postgres is down, the server keeps serving its in-memory snapshot to existing and new watchers.
- **SDK:** keeps the current snapshot in an `atomic.Pointer` with rules precompiled. Evaluation never blocks on the network. On disconnect it keeps the **last-known-good** snapshot and reconnects with capped exponential backoff and full jitter (base 100 ms, cap 30 s) using `since_version = current`. On **cold start** (no snapshot yet), `GetVariant` returns `inExperiment = false`, so the caller uses its default, and logs **no** exposure. It exports `abp_sdk_config_version`, `abp_sdk_config_stream_connected`, `abp_sdk_config_updates_total` and `abp_sdk_config_rejected_total`. A snapshot that fails to compile is rejected, and the SDK keeps the previous one.

## 6. Exposure semantics

- **When:** an exposure is logged when `GetVariant` returns `inExperiment = true`, i.e. at evaluation time at the point of use. `Evaluate` (bulk, e.g. for debugging) does not log. Holdout units and targeting misses log nothing for that experiment.
- **Dedupe:** per SDK process, a bounded LRU (default 100k entries) keyed by `(unit_id, experiment_id, variant)`. A repeat key is counted in `exposures_deduped` and not sent. The variant is in the key on purpose: if a unit ever shows up in a second variant (a bug, or a misconfigured ramp), that exposure is still emitted, so analysis can detect it (§9). Dedupe only reduces volume. Correctness does not depend on it, because analysis uses the *first* exposure per unit and dedupes by `event_id`.
- **Event IDs:** a random UUIDv4 per exposure, generated in the SDK.
- **Async batching:** exposures go into a bounded in-memory queue (default 10k events). A background goroutine batches to Kafka (franz-go, linger 50 ms or 1000 events), keyed by `unit_id`.
- **Backpressure: drop with a counter, never block.** When the queue is full, the event is dropped and `exposures_dropped` increments.
  - *Why not block:* `GetVariant` sits on the product's request path. Blocking would turn a Kafka outage into a product latency or availability incident.
  - *Why dropping is acceptable:* drops are decided by queue state and time, not by variant. So they remove units from both arms in the same proportion: lower power, but no bias, and no SRM.
  - *Residual risk:* if a treatment makes the app emit more events, so the queue fills more often in that arm, drops become variant-correlated. The SRM check (§9) is the backstop, and `exposures_dropped / exposures_emitted` gets an alert threshold.
  - A dropped exposure's key is removed from the dedupe LRU, so the unit's next evaluation tries again.
- **Counters** (Prometheus, namespace `abp_sdk`): `exposures_emitted_total` (delivered to the sink), `exposures_dropped_total` (queue full or logger closed), `exposures_deduped_total`, and `exposures_failed_total` (the sink returned an error for their batch; franz-go has already retried).

## 7. Event schemas

Defined in [`proto/abplatform/v1/events.proto`](../proto/abplatform/v1/events.proto):

```
ExposureEvent { event_id, ts, unit_id, unit_type, experiment_id, layer_id, variant, config_version }
MetricEvent   { event_id, ts, unit_id, unit_type, metric_name, value }
```

- `event_id` is a UUID assigned when the event is created. Retries reuse it, so downstream dedupe by `event_id` removes transport duplicates.
- `ts` (`google.protobuf.Timestamp`, UTC) is **event time** on the producing host. The sink stores the Kafka record timestamp as `ingest_ts`. Topics use the default `CreateTime`, so this is the producer's send time (the SDK host's clock), not the broker's append time (DECISIONS.md D20).
- Topics: `exposures.v1`, `metrics.v1`, keyed by `unit_id`, 6 partitions. Schema changes follow `buf breaking` (FILE level). An incompatible change means a new `.v2` topic.

## 8. Storage layout

```
data/exposures/date=YYYY-MM-DD/hour=HH/exposures.v1-<partition>-<startOffset>-<endOffset>.parquet
data/metrics/date=YYYY-MM-DD/hour=HH/metrics.v1-<partition>-<startOffset>-<endOffset>.parquet
data/late/{exposures,metrics}/date=.../hour=.../...parquet
```

**Parquet schema** (zstd; timestamps are `TIMESTAMP(MICROS, UTC)`), defined once in [`sink/batch/rows.go`](../sink/batch/rows.go) and shared by the sink and the simulator's direct mode:

```
exposures: event_id, ts, unit_id, unit_type, experiment_id, layer_id, variant, config_version, ingest_ts, kafka_partition, kafka_offset
metrics:   event_id, ts, unit_id, unit_type, metric_name, value, ingest_ts, kafka_partition, kafka_offset
```

**Placement** (`batch.Place`) depends only on the record, never on consumer state:
- `date` and `hour` come from **event time** `ts` (UTC).
- **Late:** `ingest_ts − ts > lateness` (default 48h) → `data/late/...` (same event-time date/hour), counted in `abp_sink_late_events_total`. Analysis does not read `late/`.
- **Clock skew:** `ts − ingest_ts > 1h` (event from the future) → placed by `ingest_ts` and counted in `abp_sink_clock_skew_events_total`.
- Because placement is a pure function of the record, replaying the same offsets always produces the same files (D20).

**Flush and commit** ([`sink/consumer`](../sink/consumer/consumer.go)):
- Each topic-partition is buffered by (late, date, hour). When the partition reaches 200k rows, about 32 MiB, or its oldest row is 30 s old, **every** bucket of that partition is written: one file per bucket, named by the bucket's first and last offset, written as `*.parquet.tmp`, fsynced, renamed, then the directory is fsynced. Only then is offset `last + 1` committed.
- A file holds the rows of one bucket from a contiguous range of the partition's offsets. Rows of other buckets interleave in that range, so different buckets' files can have overlapping offset ranges, but never a shared (partition, offset).
- **Crash between rename and commit:** on restart, the first record fetched for a partition reveals the committed offset C. Files of that partition with `start ≥ C` were renamed but not committed. The sink replays up to the largest `end` among them and flushes exactly there, without any other flush in between. This rewrites the **same file names with the same contents**, and any uncommitted file that was not regenerated is removed. Leftover `*.tmp` files are deleted. Tested with failpoints at each stage and by SIGKILLing the real binary (`sink/consumer`, `sink/cmd/sink` tests).
- Readers only glob `*.parquet`, never `*.tmp`.
- Undecodable records are produced synchronously to `deadletter.v1` (original key/value, headers `source_topic`, `source_partition`, `source_offset`, `error`) before their offset can be committed. They never stop the sink.
- Revoked partitions are flushed and committed in the rebalance callback; lost partitions are dropped without commit.
- **Duplicates:** the sink writes every Kafka record exactly once, but it does **not** dedupe by `event_id`. Producer retries and duplicate sends have distinct offsets and stay in the files. **Analysis dedupes by `event_id`** (D24). A duplicate always has the same `ts`, so it is in the same date partition as the original (unless one copy went to `late/`, which analysis ignores).
- Metrics: `abp_sink_consumer_lag{topic,partition}`, `rows_written_total{topic,kind}`, `files_written_total`, `flush_duration_seconds`, `late_events_total`, `clock_skew_events_total`, `decode_errors_total`, `dead_lettered_total`, `replayed_flushes_total`, `tmp_files_removed_total`.

## 9. Analysis method

Notation: for one experiment, variants `t` (treatment) and `c` (control), `n_k` units in variant k, and unit-level metric `Y_i`.

**Unit-level aggregation from first exposure.** For each (experiment, unit), take the first exposure time `t0_i` and its variant. For each metric, `Y_i = Σ value` over the unit's metric events with `t0_i ≤ ts < analysis_end`. Events before first exposure cannot be affected by the treatment, and including them dilutes the effect. Exposed units with no metric events get `Y_i = 0`. Dropping them would condition on a post-treatment outcome: if treatment changes *whether* a unit acts at all, the remaining units are no longer comparable. Events are deduped by `event_id` first.

**Units seen in more than one variant.** Excluded from all metrics. The count is reported per experiment, and per variant of first exposure. A rate above 0.1% of exposed units is flagged as a data-quality issue. Exclusion is variant-symmetric only if the cause is symmetric, which is why the count is reported rather than hidden.

**Welch t-test (mean metrics).** With sample means `Ȳ_k` and sample variances `s_k²`:

```
Δ̂  = Ȳ_t − Ȳ_c
SE = sqrt(s_t²/n_t + s_c²/n_c)
df = (s_t²/n_t + s_c²/n_c)² / [ (s_t²/n_t)²/(n_t−1) + (s_c²/n_c)²/(n_c−1) ]       (Welch–Satterthwaite)
t  = Δ̂ / SE,   p = 2·(1 − F_t(|t|; df)),   CI = Δ̂ ± t_{1−α/2, df} · SE
```

From sufficient statistics: `Ȳ = S1/n`, `s² = (S2 − S1²/n)/(n−1)`, where `S1 = ΣY` and `S2 = ΣY²`. Phase 3 computes these directly from the sums in float64. Cancellation costs about `(Ȳ/s)²` in relative accuracy; for our metrics the coefficient of variation is at least about 0.1, so this is negligible. `analysis/stats/moments.py` raises an error rather than return a variance that lost more than about 6 digits.

**Relative lift** `L = Ȳ_t/Ȳ_c − 1`, with variance from the delta method (independent arms):

```
Var(L̂) ≈ s_t² / (n_t Ȳ_c²)  +  Ȳ_t² s_c² / (n_c Ȳ_c⁴),      CI = L̂ ± z_{1−α/2} · sqrt(Var(L̂))
```

**Ratio metrics (delta method).** For a ratio such as CTR, `R = ΣY/ΣX` per variant (clicks/impressions), randomized by user. Units are the independent observations; impressions are not. Per variant, with unit means `μ_x, μ_y`, unit-level variances `σ_x², σ_y²`, and covariance `σ_xy`:

```
R̂ = Ȳ / X̄
Var(R̂) ≈ (1 / (n μ_x²)) · [ σ_y² − 2 R σ_xy + R² σ_x² ]
Δ̂_R = R̂_t − R̂_c,   SE = sqrt(Var(R̂_t) + Var(R̂_c)),   z-test and normal CI
```

This needs per-variant `n, ΣX, ΣY, ΣX², ΣY², ΣXY`. A naive per-impression t-test treats correlated impressions of one user as independent, underestimates the variance, and under-covers. Phase 4 measures by how much.

**CUPED** (Deng, Xu, Kohavi, Walker, WSDM 2013). Covariate `X_i` = the same metric for the unit in the `N` days (default 14) before the experiment **start**. This is the same window for every unit, entirely pre-treatment. Units with no pre-period data get `X_i = 0` and an indicator, so a new-user rate is reported too. θ is **pooled** across variants:

```
θ = Σ_k Σ_{i∈k} (X_i − X̄_k)(Y_i − Ȳ_k) / Σ_k Σ_{i∈k} (X_i − X̄_k)²     (pooled within variants, D25)
Y_i' = Y_i − θ (X_i − X̄)         (X̄ = mean over all units of the experiment)
```

The Welch test is then run on `Y'`, with per-variant `mean(Y'_k) = Ȳ_k − θ(X̄_k − X̄)` and `var(Y'_k) = s²_y − 2θ s_xy + θ² s²_x`. Because `X` is pre-treatment, `E[X̄_t − X̄_c] = 0` and the estimate stays unbiased. With the within-variant θ, the adjusted difference equals the OLS coefficient on the variant dummy in `Y ~ 1 + T + X` exactly (Frisch–Waugh–Lovell); the tests check this against statsmodels to 1e-9. Variance reduction is reported on the effect estimate, `1 − SE²(Δ')/SE²(Δ)`, which is ≈ `ρ²(X, Y)` within variants. Both θ and `Var(Y')` come from the sufficient statistics `n, ΣY, ΣY², ΣX, ΣX², ΣXY` per variant. CUPED applies to mean metrics only; ratio metrics use the raw delta method (D25).

**Sample-ratio mismatch (SRM).** Chi-square goodness of fit of observed exposed-unit counts `O_k` against the configured split weights `w_k`. Note `w_k` is the share of the experiment hash space, which is unaffected by ramping. `O_k` counts the **analyzed** units (after excluding units seen in more than one variant), because those are the units the estimate uses:

```
E_k = N · w_k,   χ² = Σ_k (O_k − E_k)² / E_k,   df = K − 1,   flag if p < 0.001
```

A flagged experiment's results are marked **untrusted**, and the dashboard shows a banner. The threshold is strict because SRM is checked on every experiment every day.

**Always-valid p-values (mSPRT)** (Johari, Koomen, Pekelis, Walsh, "Always Valid Inference: Continuous Monitoring of A/B Tests", Operations Research 2022; arXiv 2015). Use a normal mixture over the effect with mixing variance τ². At look `t`, with estimate `Δ̂_t` and its variance `V_t = SE_t²`:

```
Λ_t = sqrt( V_t / (V_t + τ²) ) · exp( τ² Δ̂_t² / (2 V_t (V_t + τ²)) )
p_t = min( p_{t−1}, 1 / Λ_t ),   p_0 = 1
```

Rejecting when `p_t ≤ α` controls the type-I error at α under continuous monitoring. τ² heuristic (D26): `τ = relative MDE × pre-period mean`, with relative MDE defaulting to 2%. For a mean metric the pre-period mean is the pooled covariate mean `X̄`; for a ratio metric it is the pre-period ratio `ΣX_num/ΣX_den`. It is taken from the **first** daily snapshot and then held fixed, so it uses only pre-treatment data and never changes between looks. The test runs on the raw (not CUPED) estimate: `Δ̂_t, V_t` are the Welch (mean) or delta-method (ratio) difference and its variance from each day's cumulative sufficient statistics. The guarantee assumes independent Gaussian increments, but units keep accruing events in later snapshots, so it is approximate here; phase 4 measures the false-positive rate under daily peeking.

**Decision basis.** Each results row has raw and (for mean metrics) CUPED columns. `decision_basis` says which one the decision fields use: CUPED for mean metrics, raw for ratio metrics. Those fields are `p_value_bh` and `guardrail_status`.

**Multiple metrics.** Raw p-values are always shown. Benjamini–Hochberg is available across *secondary* metrics only. The primary metric is pre-registered (`experiments.primary_metric`). Guardrails are never adjusted.

**Guardrails.** Each guardrail metric has a harmful direction, derived since phase 15 from the metric's `direction` in `analysis/metrics.py` (e.g. `latency_ms` is `lower_is_better`, so up is bad; a `neutral` metric cannot be a guardrail) and a tolerance `δ` (relative, e.g. 2%). Using the 95% CI of the relative lift, oriented so that harm is negative:

- `FAIL`: the CI lies entirely on the harmful side of 0 (a significant regression).
- `PASS`: the CI's harmful bound is within `δ` (non-inferiority shown).
- `INCONCLUSIVE`: anything else (not enough data to rule out a δ regression).

**Implementation (v2: DuckDB SQL + numpy).** The split is "rows and closed-form arithmetic in SQL; distribution functions and iterative methods in Python" (D74, phase 12). [`analysis/sqlengine.py`](../analysis/sqlengine.py) runs six plain `.sql` files in order, in one DuckDB session per run date:

| Stage | What it computes |
|---|---|
| `00_inputs.sql` | parameter tables: the registry (experiments, variants, weights, windows, `pre_days`) and the metric catalogue from `analysis/metrics.py` |
| `01_events.sql` | reads `data/{exposures,metrics}/date=*/hour=*/*.parquet` (never `late/` or `*.tmp`), prunes `date=` partitions to the run's range, dedupes by `event_id` keeping the earliest `(ingest_ts, partition, offset)` |
| `02_exposure_table.sql` | per (experiment, unit): first exposure `t0`, its variant, the first conflicting exposure `t_conflict` |
| `03_unit_metrics.sql` | per unit and as-of day: cumulative raw metrics from `t0`, and the pre-period covariates |
| `04_suffstats.sql` | per (experiment, variant, metric, as-of day): `n, ΣY, ΣY², ΣX, ΣX², ΣXY` |
| `05_scorecard.sql` | means, Welch effect, SE and df for mean metrics; delta-method ratio, SE and relative lift for ratio metrics; test statistics; SRM χ² |

Python ([`analysis/results.py`](../analysis/results.py) over [`analysis/stats/`](../analysis/stats/)) then adds only what SQL can't: t/normal quantiles and CDFs, the χ² survival function, CUPED's θ and adjusted variance, the mSPRT mixture and its running minimum across looks, and Benjamini–Hochberg. Those use the SQL sums, never rows.

- **Outputs.** A run for date D writes `results/date=D/suffstats.parquet`, `results.parquet` and `summary.json` for every as-of day from the start to D, and upserts Postgres `results`, keyed on (experiment, variant, metric, as_of_date). Every snapshot uses only events before its own end, so the run for D reproduces what any earlier run would have computed from the same data. That makes re-runs idempotent and gives the mSPRT its looks.
- **Metric catalogue.** `analysis/metrics.py` defines each metric's kind (mean or ratio), its raw events, its `direction` (phase 15) and whether it is heavy-tailed. The pricing metrics (phase 17) are examples of each kind. `booking_conversion` (bookings/quotes) and `cancellation_rate` (cancellations/bookings) are ratio metrics, `fare_per_trip` is a neutral ratio, and `revenue_per_rider` is a heavy-tailed mean.
- **Registry.** Experiment definitions come from `experiments.json` (the simulator writes one) or from Postgres (`ABP_REGISTRY=postgres`, built from `experiments` and `variants`; D38). Imported experiments and those created through the admin API carry their `metrics` list.
- **How it's checked.** `analysis/stats` is the oracle: every formula has a scipy/statsmodels or closed-form test, and the SQL output is compared against it (`analysis/tests/test_sql_stages.py`, `test_pricing_metrics.py`). Golden files frozen from the v1 Spark engine pin the full output: 7 cases, largest relative difference 1.71e-12 ([parity-golden.txt](results/v2/parity-golden.txt)). On the real datasets, the SQL engine matches an independent pandas/scipy analysis of the raw CSVs on every field ([v2/datasets/](results/v2/datasets/)).

**History (v1, phases 3–11).** The first engine was PySpark 3.5: Spark DataFrames for dedupe, the exposure table and the sufficient statistics, with the same numpy library on top, because the original brief named PySpark 3.5 (D28). Phase 12 replaced it with the SQL stages above, and phase 14 removed Spark, the JRE and Dagster, after both engines had been run side by side (D70, D74, D79). The reasons, measured:
- **Runtime.** Full Criteo (14.68M events) took 155.4 s on Spark and 6.7 s on DuckDB, on one machine ([analysis-bench.txt](results/v2/analysis-bench.txt)).
- **Image size and findings.** The `pipeline` image went from 2.1 GB to 997 MB. Its fixable HIGH/CRITICAL library findings went from 83 to 0, all of them in jars bundled in the PySpark wheel ([before-after.md](results/v2/before-after.md)).
- **Readability.** Each stage is a SQL file a reviewer can read on its own.

What was given up is horizontal scale. DuckDB runs on one node, and full Criteo peaks at 7.69 GiB without a memory limit (2.25 GiB and 19.1 s with a 2 GB limit, [analysis-bench-memlimit.txt](results/v2/analysis-bench-memlimit.txt)). The stages are plain enough SQL to port to Spark SQL or a warehouse, but that port is untested (D70). The formulas above did not change between v1 and v2.

## 10. Failure modes

| Failure | Detection | Behavior |
|---|---|---|
| Config server down | SDK stream errors; `config_age_seconds` grows; server health check | SDKs keep evaluating on last-known-good snapshot; reconnect with jittered backoff. New SDK processes serve defaults (no exposures) until connected. Admin changes are unavailable, never half-applied (single transaction). |
| Postgres down | admin API 5xx; server LISTEN connection drops | Config server keeps serving its in-memory snapshot. Publishes fail atomically. Analysis writes to `results` fail; the run fails and alerts, and a re-run or backfill repeats it. |
| Kafka down | producer errors; `exposures_dropped` rises; sink consumer lag metric | SDK queue fills, then drops with counter (§6); evaluation unaffected. App metric emitters follow the same policy. Expected effect: fewer units, no bias. A drop-rate alert fires. |
| Late events | sink compares event `ts` to the record's `ingest_ts`; `late_events` counter | Within the lateness window (48h) the event lands in its event-time partition, and the sensor re-materializes that date and later cumulative results (phase 5). Older events go to `data/late/` and are counted, not analyzed. |
| Duplicate events | duplicate `event_id` rate (pipeline check) | The sink keeps them (each Kafka record written once). Removed by `event_id` dedupe in analysis. A rate above threshold raises a warning, since it hints at a producer bug. |
| Undecodable record | `decode_errors_total`, `dead_lettered_total` | Produced to `deadletter.v1` with its source position and the error, then skipped. The sink keeps running. |
| Partially written partition | `.tmp` files left behind; pipeline freshness check | Only renamed `*.parquet` files are visible. A crash before rename leaves a `.tmp` that is overwritten on retry and cleaned up on start. Analysis for hour H runs only after the watermark passes H plus a grace period. |
| Clock skew on producers | `|ts − ingest_ts|` distribution; `clock_skew_events` counter | If event `ts` is more than 1h ahead of `ingest_ts` (an event from the future), the sink partitions by `ingest_ts` instead and counts it. Events too far in the past are handled as late events (row above). Analysis uses first exposure *per unit*, so small skew only shifts boundaries by seconds. |
| Unit in two variants | count from the exposure table | Excluded and reported (§9). Above 0.1%, flagged. |
| Exposure loss in one arm | SRM check | Results marked untrusted; banner. |

## 11. Validation plan (phase 4)

A simulator with known ground truth produces sufficient statistics directly (fast path) for thousands of runs, plus one end-to-end run through Kafka, the sink and the SQL engine that must match the fast path.

1. **A/A:** 2,000 runs each for a mean metric (sessions), a heavy-tailed metric (revenue) and a ratio metric (CTR). The false-positive rate at α = 0.05 must have a 95% binomial CI containing 0.05. Also a p-value histogram and a QQ plot against Uniform(0,1). Repeated with CUPED.
2. **Injected effects** (+1%, +2%, +5% relative at several n): CI coverage ≈ 95%, bias, power; CUPED variance reduction and the n needed for 80% power with vs without CUPED.
3. **Ratio metric:** naive per-impression vs delta-method coverage.
4. **Peeking:** 28 daily looks, A/A. Naive "stop at first p < 0.05" FPR vs mSPRT FPR (≤ 0.05), plus mSPRT's power cost at day 28.
5. **SRM:** treatment exposure loss of 0.5%, 1%, 2% → detection rate; no fault → false-alarm rate ≈ 0.001; show the effect estimate is biased under SRM.
6. **End-to-end consistency:** real pipeline vs fast path, same seed.

If a check fails, the bug gets fixed, not the test tuned, and the bug is recorded in DECISIONS.md.

**Implementation (phase 4):** `validation/` (`make validate`). The fast path is the simulator's own model, a numpy twin of the SQL engine's suffstats and the production `analysis.results` (D29). §5 also uses an outcome-dependent drop mode (D30). Results and charts: [VALIDATION.md](VALIDATION.md).

## 12. Simulator (phase 2)

The simulator ([`simulator/`](../simulator/)) produces traffic with **known ground truth**, for the pipeline and for the validation suite (§11).

- **Users** (defaults shown): propensity `λ ~ LogNormal(−σ²/2, σ)` (mean 1) drives session rate before and during the experiment, so pre-period metrics predict outcomes (CUPED). 60% of users arrive during the 14-day pre-period, the rest during the experiment; new users are first exposed on arrival, pre-period users at their first visit after the start (`Exponential(rate λ·sessions_per_day)`).
- **Metrics:** sessions (Poisson process), impressions per session (Poisson), clicks (Binomial over impressions, per-user CTR from a Beta), revenue (3% purchase probability, lognormal amount: many zeros, heavy tail), latency_ms per session (lognormal).
- **Effects** are configured per (experiment, variant, component), relative or absolute: session rate, impressions per session, clicks per impression (CTR), revenue per session, latency per session. All are multiplicative and apply from the unit's first exposure, so every unit's `E[Y | variant]` is known in closed form. `ground_truth.json` reports the **exact** effect on every unit-level sum and on the ratios CTR and latency per session, over each experiment's exposed units (D23).
- **Assignment** uses the real Go evaluator through `sdk/go/cmd/assign` (D21).
- **Faults** (all seeded): `--drop-treatment-exposures` (drop non-control exposures), `--duplicate-rate` (same `event_id` delivered twice, up to 60 s apart), `--late-rate` (ingest delay `U(0, 2 × lateness)`, so about half of them land in `late/`), `--cross-variant-units` (an extra exposure in another variant, later in the window).
- **Output:** events go to `sink/cmd/emit` as tab-separated lines. It encodes the real Protobuf events and either produces them to Kafka with record timestamp = simulated arrival time, or writes Parquet directly through the sink's own `batch` package (D22). Both write identical schema and placement; `sink/cmd/pqcheck` verifies either tree against `ground_truth.json`.

## 13. Orchestration

Two Apache Airflow 3 DAGs ([`airflow/dags/`](../airflow/dags/)) run the analysis. They are thin wrappers: every step is a plain function in [`pipeline/`](../pipeline/), with no Airflow imports, tested without Airflow (D72, D78). v1 ran the same steps as Dagster assets; the decisions that carried over keep their numbers (D34–D39).

```
abplatform_daily (02:00 UTC, catchup, one run at a time)
  begin ─► freshness ─┐
        └► schema ────┴► exposure_table ► unit_metrics ► suffstats ► results ► load ─┐
   finish (all_done) ◄── volume, duplicates, srm_checks, guardrail_checks ◄──────────┘

abplatform_late_data (every 30 min): stale dates from pipeline_runs ─► trigger abplatform_daily per date
```

- **Which day a run analyses.** The run that fires at D+1 02:00 UTC (its logical date) analyses the closed UTC day D. The two hours are the sink's settle time. A late-data re-run names its day in `conf.run_date` (D78).
- **Steps.** The run for D recomputes every daily snapshot of every experiment from its start to D (D27). Each analysis task runs one SQL stage (§9) in its own DuckDB session and passes its tables on as Parquet. The outputs in `<results_root>/date=D/` are byte-identical to `python -m analysis --date D`:
  - `inputs.json`, `stages/`, `suffstats.parquet`, `results.parquet` and `summary.json`;
  - check markers and verdicts (`checks/`, `srm_checks.json`, `guardrail_checks.json`).
- **Writes.** `load` upserts Postgres `results`, and `srm_checks` sets `trust_status`. Both take an advisory lock, because a backfill run can run beside a scheduled one (D78).
- **Idempotency.** Each output is written to a temporary sibling and swapped in (D39). Day D's result depends only on raw files, never on another day's output, so re-running a date gives identical bytes, and the same Postgres rows apart from `computed_at`.
- **Run records.** Each run inserts a `pipeline_runs` row (migration 0006): run date, input fingerprint, engine, start and finish times, status, trigger, read range, input files and bytes, and each check's result.
- **Backfills and late data (D34).**
  - **Why results go stale.** Results are cumulative: the run for D reads every `date=` partition from the earliest pre-period to D. An event that arrives late, within the sink's 48 h window, lands in an old partition d. That invalidates every run date D ≥ d, and nothing earlier.
  - **Detecting it.** The fingerprint covers the registry plus every input file's path, size and mtime. A date is stale when the fingerprint of its newest finished run differs from the files now.
  - **Re-running.** `abplatform_late_data` triggers `abplatform_daily` for each stale date whose files have settled for 5 minutes, and for every later analysed date. The run id carries the new fingerprint, so a change is re-run once.
  - **Backfills.** `make backfill START=… END=…` runs `airflow backfill create` for the range and every later analysed date (`NO_CASCADE=1` to opt out).
- **Data-quality checks (D36).**

  | Check | Task | Severity | Fault that triggers it |
  |---|---|---|---|
  | Freshness: newest hour ≤ 3 h before the end of D | freshness | **blocking** | `--outage-start … --outage-hours` at the end of the window |
  | Schema: required columns, no null/empty keys | schema | **blocking** | `--schema-drift-date` |
  | Volume: ±50% of the trailing 7-day median | volume | warn | a whole-day `--outage-…` |
  | Duplicates: ≤ 2% of rows repeat an `event_id` | duplicates | warn | `--duplicate-rate 0.05` |
  | SRM (p < 0.001) → results untrusted | srm_checks | warn | `--drop-treatment-exposures` |
  | Guardrail FAIL on the latest day | guardrail_checks | warn | a harmful latency effect |

  - **A blocking failure** fails its task, and nothing downstream runs.
  - **A warning** fails its own task (red in the UI, alert sent). `finish` runs on `all_done`, so the run and the results stay successful.
- **Alerts.** Every failed check, and every unexpected task error (failure callback), is POSTed as JSON to `ABP_ALERT_WEBHOOK`. Locally that is the stub in `pipeline/webhook.py`, which appends to a file. A failed POST is logged and never fails the run.
- **Registry.** `ABP_REGISTRY` is either an `experiments.json` or `postgres`, built from `experiments` and `variants` (D38).
- **Running it.** Airflow runs from its own image built on the official slim `apache/airflow` image (D75, D79), with the LocalExecutor and its metadata in its own Postgres database. Compose runs `airflow standalone` on :8080; Helm runs the scheduler, API server and DAG processor (§15).

- **Monitoring.** The results API exports the newest run's status and time from `pipeline_runs` as Prometheus gauges. `PipelineRunFailed` and `ResultsStale` alert on them (§18). Airflow itself isn't scraped.
- **Measured.** In `make demo`, registering the experiments plus one DAG run takes 28 s, against 95 s for the v1 Dagster job ([before-after.md](results/v2/before-after.md)). On k3d, a run for one day took 35 s from `begin` to `finish` ([k3d-demo.txt](results/v2/monitoring/k3d-demo.txt)).

**History (v1, phases 5–12).** The same steps ran as Dagster software-defined assets, with daily partitions, a late-data sensor and asset checks. Phase 13 moved them to Airflow 3, because the job descriptions this portfolio targets name Airflow (D72). Every step became a plain function in `pipeline/`, and the DAGs became thin wrappers (D72). Phase 14 removed Dagster after `pipeline compare` showed that the Airflow DAG and the CLI produce equal bytes on the same inputs (D78, D79). The behaviour carried over unchanged:
- one full recompute per date (D27);
- fingerprint-based late-data re-runs (D34);
- the blocking and warning checks (D36);
- atomic swaps (D39).

The decision numbers D34–D39 still describe it.

## 14. Results API and dashboard (phase 6)

```
browser ──► resultsapi :8091 ──► Postgres (results, experiments, variants, layers)
  (dashboard/dist      │
   or Vite :5173)      └─ /api/admin/* ──► assignment admin API :8090   (D40)
```

- **Results API** ([`resultsapi/`](../resultsapi/), Go, pgx). Read-only over Postgres; every route is under `/api`:

| Route | Returns |
|---|---|
| `GET /api/experiments` | every experiment: status, owner, layer, dates, days running, trust, freshness, banner flag, primary-metric headline per treatment variant |
| `GET /api/experiments/{id}` | one list entry |
| `GET /api/experiments/{id}/results?as_of=` | the scorecard rows of one as-of date (default newest), the list of dates, trust of that date; since phase 15 each row also has `metric_direction`, `verdict` and its provenance (`engine`, `engine_version`, `sql_version`, `run_date`, `input_fingerprint`), and the response a `provenance` block (window, the producing and the newest `pipeline_runs` row, a link to `analysis/sql/`) |
| `GET /api/experiments/{id}/timeseries?metric=` | per day and treatment variant: n, raw and CUPED relative effect with CI, p-value, always-valid p, SRM flag (default metric: the primary) |
| `GET /api/experiments/{id}/health` | trust, freshness, newest `computed_at`, expected split (variants table), exposed units per variant per day with daily new units and shares, SRM p per day |

  - Units per variant per day are the analysis `n` (cumulative exposed units, max over mean metrics); new units are day-over-day differences.
  - NaN and ±Inf (undefined statistics) are encoded as `null`. Timestamps are UTC.
  - Experiments with results but no `experiments` row are listed as `unregistered` (D41).
  - Trust, freshness and the banner rule: D42.
- **Dashboard** ([`dashboard/`](../dashboard/), React + TS + Vite + Recharts), three hash routes:
  - **List:** status, owner, start, days running, primary-metric lift with CI (coloured if significant, struck through if untrusted), trust badge (OK / SRM / stale / checks pending / no results).
  - **Detail:** header (owner, layer, dates, primary metric, guardrails, hypothesis), red banner (D42), and three tabs:
    - *Scorecard* (v2, phase 15, D80): as-of selector; tables for primary, secondary and guardrail (with verdict) metrics: control mean, treatment mean, relative lift, CI with a CI bar, p, all from the raw estimate; the lift is coloured by the metric's direction (good / bad / changed / inconclusive). A collapsed **Advanced** section holds the CUPED estimate and variance reduction, the always-valid p and the BH-adjusted p (and says "CUPED not applicable" without pre-period data, D62); a forest plot of the CIs; a collapsed **How this was computed** panel. (v1 had a CUPED toggle on the main table, D43.)
    - *Time series:* cumulative lift with its CI band per day, and naive vs always-valid p-values on a log scale against α, with a sentence on what daily peeking would have concluded.
    - *Health:* new units per variant per day, observed vs expected split at the newest date, and new units / day share / SRM p per day.
  - **Admin:** experiments from the admin API with start / stop / ramp; create-experiment form (layer, owner, metrics, guardrails, variants with weights, allocation, targeting JSON); create layer. Errors show the service's status and message (409 for unsafe ramps).
- **Data for the demo:** `make demo` registers the three real datasets as imported experiments and runs the Airflow DAG for the last day, which loads every daily snapshot into `results` and sets trust. (Until D69, `make dashboard-data` loaded a simulated set with an SRM-faulted experiment.)


## 15. Deployment and CI (phase 7)

```
make demo (docker compose)                 make k3d-up (Helm chart deploy/helm/abplatform)
  postgres, redpanda      (infra)            StatefulSets: postgres, redpanda
  assignment, sink, resultsapi, airflow      Deployments: assignment, sink, resultsapi (+Ingress),
  pipeline (one-shot: datasets, replay)                   airflow-scheduler, -api-server, -dag-processor
                                             Jobs: setup (topics, migrations, Airflow db); no demo data (D68)
```

- **Images** (`deploy/docker/`): the Go services on distroless/static as uid 65532, with the results API carrying the built dashboard; a Python `pipeline` tools image for the simulator, the dataset steps, the analysis CLI and migrations, and the `airflow` image for the DAGs (D46, D75, D79).
- **Data path:** SDKs or a replay (`make demo`: the real datasets, `deploy/demo-pipeline.sh`) → Kafka → sink → Parquet volume → Airflow DAG (SQL + stats) → Postgres → results API → dashboard (D45, D47). The Kubernetes chart runs the same services but loads no demo data (D68).
- **Start-up order** without hooks: init containers wait for the newest migration or for the topics (D48).
- **Observability:** `/metrics` on the assignment service, sink and results API, with Prometheus scrape annotations (D50). Since phase 16 the chart can also ship PodMonitors, a PrometheusRule and a Grafana dashboard for kube-prometheus-stack (§18).
- **CI** (`.github/workflows/`): `ci.yml` on every push/PR, `images.yml` on main (build, Trivy, push, k3d smoke test), `nightly.yml` (A/A calibration gate) (D49, D51).


## 16. Real-time guardrails and auto-kill (phase 10)

### Fast path vs slow path

| | Slow path (§9, §13) | Fast path (this section) |
|---|---|---|
| Question | Did the treatment **win**? | Is the experiment **safe to keep running**? |
| Input | Parquet, all metrics, every unit, whole days | Kafka, four guardrail metrics (`request`, `error`, `latency_ms`, `crash`) and exposures |
| Cadence | daily (intra-day reruns at most hourly) | event-time 1-minute windows, evaluated every second |
| Statistics | Welch / delta / CUPED, fixed horizon plus mSPRT as a peeking guard | always-valid tests only (mSPRT, Dirichlet-multinomial SRM) and fixed rules |
| Output | `results` → scorecard | `guardrail_status`, `guardrail_windows`, alerts, and `POST /experiments/{id}/stop` |
| Can change an experiment | never (people decide) | only **stop** it, only when the owner turned `auto_kill_enabled` on |
| Wrong answer costs | a bad ship decision | a killed healthy experiment (restart it) or minutes of harm |

The fast path never reports an effect size for decision making, and the slow path never stops anything. A killed experiment's data still flows through the slow path, so its scorecard shows what happened before the kill.

### Data flow

```
app ── SDK client.Track(ctx, unit, "error", 1) ──► metrics.v1 (MetricEvent + assignments[])
    └─ SDK GetVariant ─────────────────────────────► exposures.v1
                                                         │
                 guardrails job (Go, franz-go, one process, guardrails/cmd/guardrails)
                   engine: event-time windows + cumulative counts + unit join
                   detect: rules (ported from analysis/stats/sequential.py, golden vectors)
                   actions: rails → webhook alert | admin API stop (actor guardrail-bot)
                         │                                   │
       Postgres: guardrail_status / _windows / _actions /    assignment svc publishes a new
                 _checkpoints                                config version → SDK serves control
                         │
       results API GET /api/experiments/{id}/live → dashboard "Live health" tab (polls every 5 s)
```

### Events

- `MetricEvent.assignments` (field 7, `repeated Assignment{experiment_id, variant, config_version}`) carries the variants the unit is in. `client.Track` fills it from **local evaluation without logging an exposure** (`eval.EvaluateInto`), so tracking never inflates exposure counts (D57).
- Untagged events (older clients, other services) are joined to exposures on `unit_id` (below).
- `request` and `error`/`crash` are counts; `latency_ms` is one observation per event.

### Engine semantics (`guardrails/engine`)

- **Time:** event time. Window size 1 minute; the watermark is the newest event time seen minus **2 minutes**. A window closes when the watermark passes its end. Events for a closed window are *late* and dropped (counted in `abp_guardrails_events_total{kind="metrics_late"}`).
- **State per running experiment and variant:** cumulative-since-start counts (new units, requests, errors, crashes, latency histogram) and the last 90 minutes of per-window counts. Only experiments in `running` state are tracked; events before `started_at` are ignored; state of an experiment that stops is dropped.
- **Units:** a unit counts once per experiment, at its first exposure. A later exposure of the same unit in another variant counts as a *conflict*: the unit stays in its first variant and the conflict is counted. Batch excludes such units (§9); a streaming job cannot exclude a unit retroactively from windows already written, and for a safety signal the first variant is the right owner of the unit's errors (D57).
- **Untagged join (stream–stream, bounded):**
  - `Units`: unit → [(experiment, variant, first exposure time)], TTL **24 h** after the unit's last event, cap **2,000,000** units. Beyond the cap new units still count for SRM but are not joinable (`units_not_tracked`).
  - `Pending`: untagged events whose unit has no exposure yet, cap **100,000** events. They are applied when an exposure arrives (if the event is not older than the exposure) and dropped when their window closes.
  - Measured size: **~170 B of heap and ~66 B of checkpoint per tracked unit** with two experiments per unit; 2M units = 337 MB heap, 131 MB checkpoint, 1.5 s to serialize ([results/guardrails/state_size.txt](results/guardrails/state_size.txt)). Fine for the local stack; the full-state checkpoint is the first thing to change at larger scale (D53).
- **Latency histogram** (`guardrails/hist`): fixed log buckets, ratio 1.04 (±2% relative error), 400 buckets from 0.1 ms; mergeable and serializable, so windows and cumulative state add exactly.

### Checks (defaults in migration 0004; per-experiment overrides by name)

| Check | Type | Rule | Default |
|---|---|---|---|
| `error_rate` | `rate_increase` | mSPRT on p_t − p_c (cumulative), always-valid p < α **and** p_t − p_c > threshold, both arms ≥ min_sample requests | α 0.01, +0.2 pp, 1,000 req, auto_kill |
| `crash_rate` | `rate_increase` | same | α 0.01, +0.1 pp, 1,000 req, auto_kill |
| `latency_p99` | `percentile_ratio` | p99_t / p99_c > threshold in each of the last N closed windows, each with ≥ min_sample requests per arm | 1.5×, 3 windows, 200 req, auto_kill |
| `error_rate_max` | `absolute_max` | errors/requests of the treatment over the last N closed windows > threshold | 5%, 5 windows, 500 req, auto_kill |
| `srm` | `srm` | Dirichlet-multinomial anytime-valid test (Lindon & Malek 2022) on cumulative new units vs the configured split | α 0.001, 100 units, **alert** |

- The pure functions live in `analysis/stats/sequential.py` (reference, tested against statsmodels/scipy and seeded A/A runs) and are ported to Go in `guardrails/detect`, which is tested against golden vectors generated from the Python (`testdata/guardrail_vectors.json`, `make vectors`).
- mSPRT details (D54): normal mixture with τ = 5 × threshold (0.01 if the threshold is 0), pooled variance, the always-valid p is the running minimum of 1/LR over looks. A look is taken at every evaluation once min_sample is met; skipping looks keeps validity.
- **Platform-incident guard** (D55): control is *degraded* when its error rate over the last 5 closed windows is > 2× **and** > +1 pp above its own previous 30 windows (≥ 500 requests), **or** above half the experiment's `error_rate_max` threshold. A degraded control turns every triggered check except SRM into status `incident`: alert, never kill.

### Actions and safety rails (`guardrails/actions`, D56)

- `alert` → webhook (phase 5 stub) with experiment, check, numbers and a dashboard link; `auto_kill` → `POST /experiments/{id}/stop` with `X-Actor: guardrail-bot` and `{"reason": {check, value, p_value, ...}}`, which lands in `audit_log.reason`.
- **Idempotent:** a partial unique index allows one `kill` row per experiment. The row is claimed (`pending`) before the stop call and finished as `done` or `failed`; a failed stop is retried on the next trigger; a 409 because someone already stopped it counts as done.
- **Circuit breaker:** more than 3 distinct experiments asking to be killed within 10 minutes opens the breaker: further kills become `kill_suppressed` and one `circuit_open` alert ("possible platform incident, human needed") is sent.
- **Cooldown:** repeated alerts of one (experiment, check) at most every 15 minutes; after a kill nothing more is done for that experiment; platform-incident alerts at most every 30 minutes.
- **Only stop:** the `Stopper` interface has one method; the bot cannot delete, ramp or edit.
- `auto_kill_enabled = false` (the default) → alert only; `dry_run = true` → a `would_kill` row and an alert, no stop.

### Exactly-once restart (D53)

The job reads partitions directly (no consumer group). Every 5 s it writes the engine's whole state (gob) **and** the Kafka offsets that state covers in one Postgres statement (`guardrail_checkpoints`). On start it restores both and resumes from those offsets, so every event is counted exactly once in the state. Outputs are upserts and actions are idempotent, so the replay after a crash only rewrites rows. `TestRestartDoesNotDoubleCount` kills the job at random points and compares the final state with a clean run; `TestNoCheckpointWouldDoubleCount` shows the failure the design prevents.

### Observability

`:9103/metrics` (`abp_guardrails_*`): events by outcome (processed, late, unknown experiment, joined, pending full), join-state units and pending events, the event-time watermark, checkpoint size and duration, decode errors, per-check status and always-valid p, actions by kind, and whether the circuit breaker is open. `/healthz` checks Postgres.

## 17. Real datasets (phase 11)

Three public A/B tests run through the platform as **imported experiments**. They are the default data of `make demo`. The simulator stays the source for validation and the guardrail benches (D59).

```
data/raw/<key>/*.csv          make datasets: kagglehub download, SHA-256 vs datasets/manifest.yaml
  │  datasets/frames.py       one row per unit: unit_id, variant (the dataset's own arm), outcomes
  ├─ datasets/reference.py    pandas/scipy reference analysis on the raw rows (docs/datasets/<key>.md)
  ▼  datasets/adapters/       seeded synthetic timestamps, deterministic event ids (D60)
data/datasets/<name>/events.tsv   emit line format, event-time order; + units.csv.gz, registry.json
  │  bin/replay -mode kafka   → exposures.v1 / metrics.v1 (key unit_id, paced, checkpointed) → sink
  │  bin/replay -mode parquet → the sink's Parquet layout directly (D61)
  ▼
analysis (SQL + stats) → results; python -m datasets check (vs reference) / compare (Kafka vs direct)
```

| | Hillstrom (id 900) | Cookie Cats (901) | Criteo uplift v2.1 (902) |
|---|---|---|---|
| Units | 64,000 customers | 90,189 players | 13,979,592 users (5% sample: 698,231) |
| Arms (intended split) | no_email (control), mens_email, womens_email (1/3 each) | gate_30 (control), gate_40 (50/50) | control, treatment (15/85) |
| Metrics (primary first) | spend, visit, conversion, conversion_per_visit | active_d7, active_d1, gamerounds | visit, conversion, conversion_per_visit |
| Synthetic calendar | send day 0 (first 6 h); outcomes within 14 days | installs over 7 days; d1, d7, rounds over 14 days | entry over 7 days; outcomes within 7 days of entry |
| Pre-period | `history` as spend at day −7 → CUPED covariate | none → CUPED not applicable (D62) | none |

- **Assignment** is the dataset's (D60). The registered split is the *intended* allocation, and SRM is tested against it. Imported experiments are `stopped`, `source = 'imported'`, and read-only in the admin API and UI.
- **Metric lists** are per experiment (`experiments.metrics`, migration 0005); old experiments keep the default seven (D63).
- **Intent to treat** on Criteo: `treatment` is eligibility for ads; `exposure` (an ad was shown) stays a unit attribute and is not analysed.
- **Checks** (`docs/DATASET_RESULTS.md`): pipeline = reference on every dataset and metric (`make datasets-check`). Kafka mode = direct mode (`make datasets-kafka`). Placebo A/A false-positive rates, semi-synthetic lift recovery and delta vs bootstrap (`make datasets-realchecks`, D65). Replay and sink throughput (`make datasets-replay-bench`).
- **CI** uses ~1,000-row fixtures in `datasets/fixtures/`: Hillstrom a real sample, the others synthetic (D64).


## 18. Monitoring and SLOs (phase 16)

```
namespace monitoring (make monitoring-up)          namespace abplatform (chart, metrics.* flags)
  kube-prometheus-stack 96.2.1                        PodMonitors: assignment :8090, resultsapi :8091,
    Prometheus  ◄──────── scrapes ──────────────────               sink :9102, redpanda :9644/public_metrics
    Alertmanager ──► alert-receiver (pipeline/webhook.py)  PrometheusRule abp-alerts (files/alerts.yaml)
    Grafana ◄──── sidecar loads ─────────────────────  ConfigMap abp-grafana-dashboard (files/grafana-dashboard.json)
```

- **Separate install.** kube-prometheus-stack is pinned and configured in `deploy/monitoring/`, not as a dependency of the app chart. The app chart only ships monitoring objects, behind `metrics.serviceMonitor.enabled`, `metrics.prometheusRule.enabled` and `metrics.grafanaDashboard.enabled`, all off by default. With them off, the pod scrape annotations from phase 7 are unchanged (D81).
- **PodMonitors, not ServiceMonitors:** the sink has no Service. Using PodMonitors for every component keeps one pattern, and scrapes each pod directly rather than through a load-balanced Service.
- **Not scraped:** Airflow 3.4 has no Prometheus endpoint (StatsD/OpenTelemetry only), and the guardrails job isn't in the chart. Pipeline health comes from `pipeline_runs` instead: the results API exports `abp_results_latest_run_timestamp_seconds{experiment,status}`, `abp_pipeline_last_run_success`, `abp_pipeline_last_run_timestamp_seconds` and `abp_pipeline_runs{status}`, computed with one query per scrape.
- **Alerts:** four alerts, each with a runbook ([`docs/runbooks/`](runbooks/README.md)), unit-tested with `promtool test rules` (`make rules-check`, in CI).

### SLOs

| SLO | Target | How it is measured | Alert |
|---|---|---|---|
| Results freshness | Results for day D are available by **06:00 UTC on D+1** (the daily run fires at 02:00 UTC) | `pipeline_runs.finished_at` of the successful run for `run_date` D, minus D+1 00:00 UTC. In Prometheus: `abp_results_latest_run_timestamp_seconds` per running experiment, and `abp_pipeline_last_run_success` | `PipelineRunFailed` (the run failed, so day D will miss 06:00); `ResultsStale` (> 26 h since the last successful run that wrote a running experiment's results) |
| Config propagation | **p99 < 100 ms** from an admin change (POST `/ramp`) to the SDK installing the new snapshot | `make bench`: `TestPropagationLatency`, 100 publishes against the compose stack, measured in the test (phase 1: p99 15.8 ms, [`docs/results/phase1-bench.txt`](results/phase1-bench.txt)) | None: the assignment service exports no config metrics (D50), so propagation isn't measured in production. That would need an SDK-side "snapshot installed" timestamp exported by clients |

The freshness SLO has no dedicated alert at 06:00. `PipelineRunFailed` fires within one scrape and rule evaluation of the failure (measured: [`docs/results/v2/alerts/`](results/v2/alerts/)). A run that never starts (scheduler down, DAG paused) is only caught by `ResultsStale`, 26 hours later. Closing that gap needs Airflow's scheduler heartbeat in Prometheus (e.g. its OpenTelemetry metrics through a collector), which is listed in PROGRESS as a follow-up.

