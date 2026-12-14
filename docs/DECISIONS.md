# Decisions

Each entry: context → options → decision → consequence. Newest last.

## D1. Exposure backpressure: drop with counter (phase 0)

- **Context:** the SDK logs exposures from the product's request path. When Kafka is slow or down, the bounded queue fills.
- **Options:** (a) block the caller until there is space; (b) drop the event and count it; (c) spill to local disk.
- **Decision:** (b) drop with `exposures_dropped` counter and an alert on drop rate.
- **Consequence:** a Kafka outage can't hurt product latency. Drops are variant-independent, so they cost power, not bias. If drops ever correlate with variant, the SRM check catches it. (c) was rejected as extra complexity (disk management, replay ordering) that a portfolio project doesn't need.

## D2. Hash function and bucket count (phase 0)

- **Context:** bucketing must be deterministic, fast and identical across languages.
- **Options:** MD5/SHA-1 (slow, crypto not needed), MurmurHash3 (common, but 32/128-bit variants differ by library), xxHash64.
- **Decision:** xxHash64, seed 0, over `salt + ":" + unit_id`, modulo 10,000 (fixed by the brief). Golden vectors in `testdata/` pin the behavior.
- **Consequence:** 0.01% allocation granularity; modulo bias ~3·10⁻¹⁶ (negligible).

## D3. Two-level ranges: layer allocations + experiment splits (phase 0)

- **Context:** the brief names an `allocations` table ("bucket ranges per variant") but also specifies two hashes: layer bucket, then experiment bucket for the variant split.
- **Options:** (a) per-variant ranges in the layer hash space (one hash); (b) experiment ranges in the layer space (`allocations`) plus per-variant ranges in the experiment space (`variants.split`).
- **Decision:** (b), matching the two-hash spec.
- **Consequence:** ramping just adds layer buckets while every unit's variant stays fixed. Splits are frozen once running. The `allocations` table is per experiment, not per variant; DESIGN.md §3 notes this.

## D4. Gap-free config versions via table lock, not a sequence (phase 0)

- **Context:** SDKs ask for snapshots newer than `since_version`. Watchers must never skip a version.
- **Options:** (a) `bigserial`/sequence; (b) `max(version)+1` under `LOCK TABLE config_versions IN EXCLUSIVE MODE`.
- **Decision:** (b).
- **Consequence:** publishes are serialized. That's fine at admin-change rates (a few per minute at most). Versions commit in order, so a watcher at version N can't miss N−1. With a sequence, transaction A could take version 5 and transaction B version 6, B could commit first, and watchers would skip 5.

## D5. Full snapshots, not deltas, on the config stream (phase 0)

- **Context:** how SDKs receive changes.
- **Options:** deltas (smaller) vs complete immutable snapshots.
- **Decision:** complete snapshots. They are a few KB per running experiment.
- **Consequence:** every message is self-contained and idempotent, there are no ordering or replay bugs, and reconnect is trivial. Revisit only if snapshots exceed a few MB.

## D6. Changing targeting while running is rejected (phase 0)

- **Context:** narrowing targeting removes units mid-experiment, the same contamination as shrinking an allocation. Widening is safe in principle, but "is rule B a superset of rule A?" is hard to decide in general.
- **Options:** (a) let the API reason about rule subsets; (b) freeze targeting while running.
- **Decision:** (b). A change means a new experiment.
- **Consequence:** simpler and provably safe. Users who want to widen an audience restart the experiment.

## D7. Holdout and targeting misses do not fall through (phase 0)

- **Context:** a unit whose layer bucket belongs to experiment E but which fails E's targeting (or is held out) could be offered to another experiment in the layer.
- **Decision:** no fall-through. The unit gets the default for this layer.
- **Consequence:** the eligible population of one experiment never depends on another experiment's targeting rules, which keeps experiments in a layer independent of each other's config. Some layer traffic goes unused.

## D8. Exposure dedupe key includes the variant (phase 0)

- **Context:** the brief says dedupe per (unit, experiment).
- **Decision:** key on (unit, experiment, variant).
- **Consequence:** identical in normal operation. If a bug ever puts a unit in a second variant, that exposure is still emitted, so analysis can count and exclude cross-variant units instead of silently missing them.

## D9. CUPED pre-period window: before experiment start (phase 0, confirm in phase 3)

- **Context:** the covariate window can end at the experiment start or at each unit's first exposure.
- **Decision:** a fixed window of N days (default 14) before the **experiment start**.
- **Consequence:** the covariate is pre-treatment for every unit by construction and the same calendar window for everyone. Units that arrive later have pre-period data from further back, which slightly lowers the correlation for them. Phase 3 can revisit this with measured variance reduction.
- **Phase 3 confirmation:** kept. Measured on `make analyze-report` (e2e config, 90k users; `docs/results/phase3-analysis.txt`), the CUPED variance reduction on the effect estimate is 42–44% for sessions and 38–43% for the other count metrics, against a theoretical ceiling of ρ² within variants. Revenue gets only about 1%: per-user revenue is dominated by rare, lognormal purchases that the pre-period cannot predict. The alternative window (before each unit's first exposure) would raise the correlation slightly for late arrivals. It would also make the window depend on exposure time, which treatment can influence when exposure is triggered by behaviour. It was not adopted.

## D10. Repo tooling: Go workspace with local module paths; generated code committed (phase 0)

- **Context:** no public module path exists yet. CI and consumers shouldn't need codegen tools just to build.
- **Decision:** Go modules `abplatform/{proto,sdk,assignment,sink,resultsapi}` tied together by `go.work`. Generated Go code is committed under `proto/gen/go`, and CI fails if `make proto` produces a diff (`make proto-check`). All modules declare `go 1.26`, because grpc v1.85 requires it, which meets the brief's "Go 1.22+".
- **Consequence:** module paths have no domain, so `go get` from outside the repo won't work until they are renamed to a real host path (a mechanical rename). When a module starts importing another (phase 1), it also needs a `replace` directive so `go mod tidy` works outside workspace mode.

## D11. Python: one uv project for simulator, analysis and orchestration (phase 0)

- **Context:** three Python packages share the event schema and stats code.
- **Options:** a uv workspace with three projects vs one project with three packages.
- **Decision:** one root `pyproject.toml` (hatchling) with packages `simulator`, `analysis`, `orchestration`. Runtime dependencies are added in the phase that first needs them.
- **Consequence:** one lockfile and one venv. The heavy dependencies (PySpark, Dagster) land in the same environment, which is acceptable for a single-repo demo.

## D12. Targeting on a missing attribute is false for every operator (phase 1)

- **Context:** `country NEQ "US"` on a unit with no `country` attribute: should it match?
- **Options:** (a) treat missing as "not equal", so it matches; (b) every condition on a missing attribute is false.
- **Decision:** (b), including `NEQ` and `NOT_IN`.
- **Consequence:** missing data can never widen an audience. A rule that should include units without the attribute has to say so with an OR group. Tested in `sdk/go/eval/targeting_test.go` and mirrored in the Python reference evaluator.

## D13. One unit type per layer (phase 1)

- **Context:** the layer bucket is `xxhash64(layer_salt:unit_id)`. If one experiment in a layer hashes `user_id` and another hashes `device_id`, the same person can land in both, which breaks mutual exclusion.
- **Decision:** all non-stopped experiments in a layer must share a `unit_type`. The admin API rejects violations (400), and `eval.Compile` rejects such snapshots.
- **Consequence:** use separate layers for user-level and device-level experiments.

## D14. Payload, key and primary-metric changes are unsafe while running (phase 1)

- **Context:** the phase 0 list of unsafe changes covered allocation, split, targeting and variants. Three more change what an experiment measures.
- **Decision:** while running, the following are also rejected with 409: a variant's payload (that is a different treatment), the experiment key (SDK callers look it up by key), the layer, and the primary metric (pre-registration). Owner, description and hypothesis stay editable.
- **Consequence:** results always describe one fixed treatment and one pre-registered primary metric.

## D15. Prometheus client library added (phase 1)

- **Context:** phase 1 requires SDK counters "exposed via Prometheus", but `prometheus/client_golang` isn't in the brief's stack.
- **Options:** client_golang, or hand-written exposition with only the standard library.
- **Decision:** client_golang, approved by the project owner on 2026-12-04. Counters are `CounterFunc`s over atomics, registered on a caller-supplied `prometheus.Registerer` (nil means not registered).
- **Consequence:** one extra dependency in `sdk/go`. The SDK never registers on the global registry by itself.

## D16. Chi-square p-values: small in-repo helper, checked against scipy (phase 1)

- **Context:** the uniformity and independence tests need chi-square p-values in Go. gonum would be a new dependency.
- **Decision:** a ~60-line regularized incomplete gamma (Numerical Recipes §6.2) in `sdk/go/internal/stattest`, tested against `scipy.stats.chi2.sf` values that `testdata/gen_vectors.py` writes to `testdata/chi2_sf_reference.json` (relative error < 1e-7).
- **Consequence:** no new runtime dependency. The helper lives in test support code only.

## D17. Drafts reserve their layer buckets (phase 1)

- **Context:** a draft's allocation could be checked for conflicts either at creation or only at start.
- **Decision:** allocation rows are inserted when the draft is created, so the database's exclusion constraint applies immediately. Deleting the draft frees them.
- **Consequence:** conflicts surface while editing, not at launch. Abandoned drafts hold buckets until deleted.

## D18. Deactivating a holdout is allowed while covered experiments run (phase 1)

- **Context:** a holdout's units get the default for covered experiments. Deactivating it moves those units into the experiments.
- **Decision:** allowed, and it publishes a new config. Units only *enter* experiments, never leave or switch variant, which is the same as a ramp-up. Adding a holdout to a running experiment stays unsafe, because units would leave.
- **Consequence:** a long-running holdout can be ended without stopping the experiments it covered.

## D19. Golden vectors come from an independent Python implementation (phase 1)

- **Context:** the brief asks for golden vectors so any future SDK agrees with Go.
- **Decision:** `testdata/gen_vectors.py` implements bucketing and full evaluation directly from DESIGN.md §4, not translated from the Go code. It writes 1,000 `(salt, unit_id) -> bucket` cases, including empty strings, Unicode, and IDs longer than the 256-byte stack buffer, plus 400 full-evaluation cases with layers, holdouts and nested targeting. `make vectors-check` (in CI) fails if a regeneration changes the file.
- **Consequence:** a bug would have to be made identically in both languages to slip through.

## D20. Sink: commit after rename, placement from the record only, replay to the same cut (phase 2)

- **Context:** the sink must not lose or duplicate rows across crashes, and the brief asks that a crash between rename and commit rewrite the *same* file. Two things can make a replay differ from the original run: (1) placement that depends on consumer state, such as a watermark built from earlier records, and (2) flush points chosen by wall-clock time (the age trigger).
- **Options:** (a) Kafka transactions plus a transactional file commit protocol; (b) on restart, delete every uncommitted file and rewrite with whatever cut the new run picks; (c) make placement a pure function of the record, and on restart replay to exactly the previous cut.
- **Decision:** (c), with parts of (b) as a safety net.
  - **Lateness and skew are judged against the record's own timestamp** (`ingest_ts` = Kafka `CreateTime`), not a consumer watermark: late iff `ingest_ts − ts > 48h`; skewed iff `ts − ingest_ts > 1h`. A replay therefore places every row exactly as before.
  - A flush always writes **all** buckets of the partition and then commits `last + 1`, so each committed offset is a clean cut.
  - On the first record after assignment (whose offset is the committed offset C), the sink lists the partition's files with `start ≥ C`. Those were renamed but never committed. It replays to the largest `end` among them, flushing there and nowhere earlier (age flushes are suspended for the partition until then). This regenerates the same names with byte-identical contents (`TestRewriteIsIdentical`). Any uncommitted file not regenerated is deleted, and `.tmp` leftovers are removed.
  - A commit failure is fatal (the process exits). So at most one uncommitted flush per partition can exist, and the "largest end" rule is unambiguous.
- **Consequence:**
  - **At-least-once delivery with idempotent files.** Every record (partition, offset) appears in exactly one file, including after SIGKILL mid-stream (`TestSIGKILLMidStream`) and failpoints before rename, between renames of one flush, after rename and after commit (`TestCrashRestart`).
  - The cost of judging lateness against `CreateTime` is trusting producer clocks for ingest time as well as event time. The clock-skew rule caps events from the future. The alternative, broker `LogAppendTime`, would make every replayed historical event "late".
  - Replaying weeks of simulated history with past record timestamps requires `retention.ms=-1` on the topics. Otherwise Redpanda's default 7-day time-based retention could delete those segments before the sink reads them. `make topics` sets it.
  - Recovery walks the topic's whole data tree once per assigned partition. That is fine locally; a production sink would keep a manifest of uncommitted files.

## D21. Simulator assignment through the real Go evaluator (phase 2)

- **Context:** the simulator must assign units exactly as the SDK does. Options from the brief: a small Go CLI over stdin/stdout, or the golden-vector-tested Python port.
- **Options:** (a) `sdk/go/cmd/assign`: the simulator writes a ConfigSnapshot and pipes unit IDs through `eval.Compile` + `Snapshot.Evaluate`; (b) a full Python port of the evaluator, checked against `testdata/bucketing_vectors.json`.
- **Decision:** (a).
- **Consequence:**
  - There is no second implementation to keep in sync. Simulated assignments *are* SDK assignments for the same snapshot, and the snapshot passes the same compiler the assignment service uses before publishing.
  - Cost: about 1 s per 100k units of JSON over a pipe, which is negligible next to event generation. The simulator needs a Go toolchain or prebuilt `bin/assign` (`make bins`).
  - Checks: the CLI runs all 400 golden full-evaluation cases (`sdk/go/cmd/assign`), and a Python test recomputes 15,000 (unit, experiment) assignments from the spec with `xxhash` and matches every one.
  - Phase 4's fast path can still call the same CLI once per run.

## D22. Simulator output goes through a Go helper that reuses the sink's writer (phase 2)

- **Context:** the simulator must produce Protobuf to Kafka (e2e) and write Parquet directly (fast path), with the same schema. In Python that needs three packages that are not in the brief's stack: a Kafka client, the protobuf runtime plus codegen, and pyarrow.
- **Options:** (a) add those Python dependencies and write a second Parquet schema in Python; (b) the Python simulator streams tab-separated events to `sink/cmd/emit`, which encodes the real Protobuf messages and either produces them (franz-go) or feeds them through the sink's own `batch` package.
- **Decision:** (b).
- **Consequence:**
  - **No new Python dependencies**; numpy is the only runtime dependency. Schema, placement and file naming are identical in both modes by construction (same code), and `pqcheck` verifies both trees against ground truth.
  - Direct mode assigns partitions with franz-go's own key partitioner (Kafka murmur2) and sequential offsets, so the layout matches a Kafka run.
  - Direct mode skips fsync, because its output is regenerable from the seed. Measured on this machine, fsync is the dominant cost of writing many small hourly files: 16.6 s without vs 130.0 s with fsync for the same 11,549 files (`docs/results/phase2-pipeline.txt`).

## D23. Simulator effect model: multiplicative per component, exact ground truth (phase 2)

- **Context:** validation (phase 4) needs the *true* effect on what analysis estimates: unit-level sums from first exposure, and ratios of sums. A per-session parameter is not the same thing, for example when sessions also change.
- **Options:** (a) configure effects on the analyzed metrics and back-solve per-session parameters; (b) configure per-component multiplicative effects and compute every metric's true effect from closed-form expectations.
- **Decision:** (b).
  - Components: session rate, impressions per session, clicks per impression (CTR), revenue per session, latency per session.
  - Factors from different experiments multiply, and apply from the unit's first exposure.
  - Absolute effects are converted to factors using the control-arm value over the exposed units (iterated to a fixed point when several experiments use absolute effects).
  - **Exposure happens at a "visit" (flag evaluation), not at a session.** The post-exposure session process is then Poisson with the treated rate. Counting the exposure as a session would add one untreated session to every unit and dilute the configured effect.
  - `ground_truth.json` reports, per experiment and variant, `E[Y]` under each arm over the experiment's exposed units: the relative and absolute effect on every sum metric and on CTR and latency per session.
- **Consequence:**
  - Truth is exact, not Monte-Carlo, so phase 4's bias and coverage checks compare against the real estimand.
  - Effects compose: +10% sessions and +20% revenue per session gives +32% revenue per unit, and ground truth says so.
  - Checked by `test_generator_matches_closed_form_expectations`: every (experiment, variant, metric) cell's mean residual against its closed-form expectation is within 5 standard errors. One SE is about 0.25% of the mean for sessions and 2% for revenue. The lift test checks the same effects end to end.

## D24. Duplicate events are removed in analysis, not in the sink (phase 2)

- **Context:** duplicates have two sources. (1) The sink's own replays are already prevented: every (partition, offset) lands in exactly one file (D20). (2) Producers send the same event twice (retries, at-least-once SDK queues), with distinct offsets and the same `event_id`.
- **Options:** (a) the sink keeps a persistent `event_id` index and drops repeats; (b) analysis dedupes by `event_id` when it reads a date.
- **Decision:** (b).
- **Consequence:**
  - The sink stays stateless beyond its buffers, and its files are a faithful log of what was produced.
  - Analysis needs no cross-day state for this: a duplicate has the same `ts`, so it lands in the same date and hour partition as the original. The exception is when one copy arrives more than 48h late; it goes to `late/`, which analysis does not read.
  - The duplicate rate stays measurable, which is a data-quality signal (DESIGN.md §10).
  - Measured in `make simulate-e2e`: 1,691 exposure and 37,250 metric duplicates injected; exactly that many repeated `event_id`s in the Parquet output, and zero repeated (partition, offset).

## D25. CUPED θ is the pooled within-variant slope; no CUPED for ratio metrics (phase 3)

- **Context:** the brief says "θ = Cov(X, Y)/Var(X) pooled across variants" and asks to check equivalence with OLS on the covariate. The covariance over all units ignoring variants (the "total" slope) and the regression coefficient in `Y ~ 1 + T + X` are different numbers: the total slope also contains a between-variant term (effect × covariate imbalance).
- **Options:** (a) the total slope, which matches OLS only approximately; (b) the within-variant slope `Σ_k Σ_i (X−X̄_k)(Y−Ȳ_k) / Σ_k Σ_i (X−X̄_k)²`, "pooled" in the same sense as a pooled variance.
- **Decision:** (b). For ratio metrics (CTR, latency per session), CUPED is not implemented. It needs covariates for both numerator and denominator, and four extra cross sums per metric (Deng et al. 2018, §4).
- **Consequence:**
  - The CUPED difference equals the OLS treatment coefficient exactly. It is tested against statsmodels to 1e-9 with two and three variants. The Welch SE of `Y'` matches OLS-HC2 to 0.2%; it treats θ as known, a O(1/n) difference.
  - Both choices are unbiased (X is pre-treatment) and asymptotically equivalent, so nothing downstream depends on this beyond exactness of the check.
  - Ratio metrics report raw delta-method results only (`decision_basis = 'raw'`). Adding ratio CUPED later would mean new suffstats columns, not a schema change to `results`.

## D26. mSPRT mixing variance τ² from the pre-period, fixed at the first look (phase 3)

- **Context:** the mSPRT's guarantee holds for any τ fixed in advance. Power is best when τ is close to the plausible effect size (Johari et al. 2022, §5). τ must not depend on outcomes.
- **Options:** (a) one global τ per metric; (b) τ from the control mean at each look, which is data-dependent and changes over time; (c) `τ = mde_rel × pre-period mean`, taken from pre-treatment data at the first look and held fixed.
- **Decision:** (c), with `mde_rel = 0.02` (CLI `--mde`). For ratio metrics, the pre-period ratio. The test runs on the raw estimate (not CUPED), so the look sequence does not depend on a θ that is re-fitted each day.
- **Consequence:**
  - Every run recomputes the same τ, because the first snapshot never changes, so always-valid p-values are reproducible across runs.
  - The pre-period is a 14-day window, while day-t outcomes cover at most t days since exposure. So τ is about right at the end of a 14-day test and too large early on. That costs early power, not validity.
  - The theoretical guarantee assumes independent Gaussian increments. Cumulative per-unit sums only approximate that, so phase 4 must measure the false-positive rate under daily peeking (DESIGN.md §11.4).

## D27. Analysis I/O: registry JSON, full recompute per run date, results loaded with psql (phase 3)

- **Context:** the analysis needs experiment definitions, must be idempotent for Dagster backfills (phase 5), and must write Postgres from Python.
- **Decisions:**
  - **Registry.** Experiments come from `experiments.json` (`analysis/spec.py`). The simulator writes it next to its output, with no ground truth in it; phase 5 will build it from Postgres. Analysis never reads `ground_truth.json`, and only the report does.
  - **Recompute.** A run for date D recomputes every daily snapshot from the experiment start to D from the current data. It overwrites `results/date=D/` and upserts every (experiment, variant, metric, as_of_date) row: delete the matching keys, then insert, in one transaction. Late events inside the 48h window are therefore picked up by later runs, and re-running a date gives the same rows.
  - **Postgres loading.** It goes through `psql` and `COPY ... FROM STDIN` (CSV, floats written with `repr`, so they round-trip exactly). psql is already used by `deploy/migrate.sh`, which avoids a Python Postgres driver that isn't in the stack.
  - **SRM counts.** SRM runs on the analyzed unit counts, after excluding multi-variant units.
- **Consequence:**
  - Each run costs O(days) snapshots; 25–31 s for the 28-day, 4M-event e2e dataset on this machine.
  - The `results` table has no FK to `experiments`, so simulated experiments can be analysed without registering them.
  - Units whose only exposure arrived more than 48h late are never counted. In the e2e run, 232 of 44,429 exposed units in `checkout_button` were lost this way (0.5%, symmetric across arms).

## D28. Python dependencies for phase 3; Spark 3.5 on Java 21 (phase 3)

- **Context:** the stack names PySpark 3.5, scipy, and scipy/statsmodels as reference implementations. PySpark 3.5 documents Java 8/11/17, and this machine has OpenJDK 21.
- **Decision:**
  - Added `pyspark>=3.5,<3.6` (resolved 3.5.10) and moved `scipy` from dev to runtime dependencies.
  - `statsmodels` is a dev-only dependency, used solely as the reference in tests (OLS for CUPED, BH).
  - No pyarrow and no pandas at runtime: Spark writes the Parquet, and results are collected as rows.
  - Spark runs on the installed JDK 21.
- **Consequence:**
  - Spark 3.5.10 on JDK 21 reads the sink's `TIMESTAMP(MICROS, UTC)` columns correctly and passes every test, including the hand-written dataset with exact expected sums.
  - The session forces UTC both for Spark SQL and for the JVM.
  - If a future Spark/JDK combination misbehaves, pin JDK 17 instead.

## D29. Validation fast path: the simulator's model plus a numpy twin of the Spark job (phase 4)

- **Context:** the validation suite needs about 20,000 simulated experiments. Through Kafka, the sink and Spark, one run takes minutes, so thousands are impossible. The phase allows "direct-Parquet mode or sufficient statistics in numpy", but statistics validated on a separate generator or a separate aggregation would not validate the production path.
- **Options:** (a) direct-Parquet mode plus Spark for every run (≈30 s each, still too slow); (b) a separate, simplified unit-level generator in numpy; (c) the simulator's own model code (`simulator.model`: users, sessions, metric events, exact ground truth), a numpy reimplementation of `analysis/jobs/suffstats.py`, and the production `analysis.results.analyze`.
- **Decision:** (c), in `validation/sim.py` and `validation/fastpath.py`.
  - Assignment is a seeded categorical draw with the configured weights, not the Go SDK. That avoids a subprocess per run; the SDK's hashing is validated in phase 1.
  - Delivery faults (duplicates, lateness) are skipped in the bulk runs. `fastpath.events_from_sim` applies the sink's late rule and the dedupe when a full simulator run is given.
- **Consequence:**
  - The fast path must produce the same rows as Spark, and that is tested two ways:
    - `validation/tests/test_fastpath.py` (in `make test`): sink-written Parquet with duplicates, late events beyond 48h, cross-variant units, a 3-variant experiment and a partial last day. Spark and the fast path agree to 1e-12 relative, with identical counts.
    - `make validate-kafka` (§6): one experiment through Redpanda and the sink.
  - Only the statistics code is shared between the bulk runs and production. A bug in the Spark job's semantics would show up as a fast-path mismatch, not as a passing validation.
  - A 10k-user, 14-day run takes 0.1 s, and a 200k-user run takes 1.4 s and 0.8 GB, so `make validate-sim` sizes its process pool from available memory.

## D30. An outcome-dependent SRM fault: `drop_mode = "light_users"` (phase 4)

- **Context:** the phase 2 fault drops treatment exposures uniformly at random. That causes a sample-ratio mismatch but no bias: the units that remain are a random subsample of the arm. The phase asks to show that the estimate is biased under SRM, which is why SRM blocks the scorecard. Real SRMs usually come from losses that depend on the user, such as a treatment whose exposure log is lost on short visits or a bot filter that treats arms differently.
- **Options:** (a) report only the uniform case and claim bias anyway (false); (b) add a fault whose drop probability depends on the user's latent activity.
- **Decision:** (b), as `faults.drop_mode = "light_users"` (`--drop-mode`). It sets `P(drop) ∝ 1/λ_i` for each treatment exposure, where λ_i is the user's activity propensity, scaled so the mean over treatment exposures is `drop_treatment_exposures` and capped at 1. The default `uniform` mode draws the same random numbers as before, so existing runs are unchanged.
- **Consequence:** §5 reports both modes. Uniform loss gives SRM without bias; light-user loss gives SRM with bias. The analysis cannot tell which one it is facing, so any SRM has to block the scorecard. Dropped units average `E[λ·(1/λ)]/E[1/λ] = e^(−σ²) ≈ 0.44` of the mean activity. Removing a share `d` of the treatment arm therefore inflates the treatment mean by about `d · 0.56 / (1 − d)`.

## D31. matplotlib as a dev-only dependency (phase 4)

- **Context:** the phase asks for PNG charts made with matplotlib, which wasn't in the stack.
- **Decision:** added `matplotlib` to the dev dependency group (resolved 3.11.2), with the user's approval. Only `validation/plots.py` imports it, using the Agg backend, so no display is needed.
- **Consequence:** runtime dependencies are unchanged, and `make validate` needs `uv sync` with dev dependencies (the default).

## D32. Finding: the mSPRT is valid but costs most of its power at the default τ (phase 4)

- **Context:** validation §4 measured the always-valid p-value (D26) under 28 daily looks, 20k simulated users (≈9,900 per arm), 2,000 A/A runs and 1,000 runs with +5% on sessions and CTR (`docs/results/validation/peeking.json`).
  - **Validity holds**, and with a wide margin. The false-positive rate is 0.004 (sessions), 0.000 (revenue) and 0.001 (CTR), against 0.17–0.29 for naive "stop at the first p < 0.05".
  - **Power is low.** Sessions +5%: 0.17 with the default τ and 0.34 with τ = 5%, against 0.74 for the fixed-horizon test at day 28. CTR +5%: 0.32 / 0.52 against 0.84.
- **Cause, measured on one run** (`validation.sim`, seed 4010000):
  1. **Wrong scale for cumulative mean metrics.** τ = 2% × the pooled pre-period mean. That mean covers 14 days and includes zeros for units with no pre-period, so τ = 0.16 sessions. The day-28 control mean is 17.3, so 2% of it is 0.35, and the injected +5% is 0.86. D26 expected τ to be "about right at the end of a 14-day test". That holds for 14 days (2% of the day-14 mean is 0.18), but on a 28-day test τ targets effects half the stated MDE.
  2. **The mixture test is conservative anyway.** For CTR, a ratio metric where the scale problem doesn't arise, τ matched to the true effect still gives 0.52 against 0.84. This is the documented price of always-valid inference (Johari et al. 2022, §5).
- **Options:**
  - (a) leave τ as is and document the cost;
  - (b) scale τ to the planned horizon, e.g. `mde_rel × pre-mean × planned_days / pre_days` for mean metrics;
  - (c) headline the fixed-horizon result at the planned end and use the mSPRT only as an early-stopping monitor.
- **Decision:** (a) for now. Nothing failed: the acceptance criterion is false-positive control, and it is met. Changing τ changes production results, so it is left for the user to decide; it is listed under "Notes for later" in PROGRESS.md. No test was tuned.
- **Consequence:** the scorecard (phase 6) should not present "not significant by mSPRT" as evidence of no effect. The planned-horizon fixed test is the better-powered decision rule, and the mSPRT stops early only for large effects. When the default-τ mSPRT did reject sessions, it did so on day 3.6 on average.

## D33. Dagster assets mirror the analysis stages, with Parquet in between (phase 5)

- **Context:** the brief asks for `exposure_table → unit_metrics → suffstats → experiment_results` as daily-partitioned assets. Phase 3 ran those stages as one in-memory Spark plan (`python -m analysis --date D`), recomputing every daily snapshot from each experiment's start (D27).
- **Options:**
  - (a) one asset that calls the phase 3 CLI;
  - (b) one asset per stage, each persisting its output;
  - (c) incremental assets that add day D to day D−1's state.
- **Decision:** (b).
  - `analysis/jobs/suffstats.py` exposes the stages (`stage_exposure_table`, `stage_unit_metrics`, `stage_suffstats`). `compute()` chains them in memory for the CLI, and the assets write each result to `<results_root>/date=D/<asset>.parquet`, so both paths run the same code.
  - Each partition still recomputes from the start, as in D27, rather than (c). Day D's result then depends only on raw files, never on the previous partition's output. That makes re-runs, out-of-order backfills and partial failures safe.
  - The job uses the in-process executor: one Spark session (a JVM) is reused by every step of a run.
- **Consequence:**
  - **Re-running a partition is row-identical.** All four Parquet outputs and every JSON file are equal across runs, checked in `test_partition_equals_cli_and_rerun_is_identical`. The Parquet bytes are not identical: Spark's part-file names and row order within a file vary.
  - **Pipeline vs CLI:** identical keys, counts and `summary.json` (timings aside). Floats differ by at most about 1e-14 relative in sums and 5e-10 in p-values, because reading a stage back from Parquet changes Spark's summation order.
  - **Cost:** the stored `unit_metrics` is one row per unit and day (13 MB for day 14 of the 90k-user run). Measured runtime per partition: `docs/results/phase5-pipeline/`.

## D34. Late data: input fingerprints decide which partitions are stale (phase 5)

- **Context:** the sink places an event that arrives up to 48 h late in its event-time partition. Results are cumulative: the run for D reads every `date=` partition from the earliest pre-period to D. A late event in partition d therefore invalidates the results of every run date D ≥ d whose read range covers d.
- **Options:**
  - (a) re-run a fixed window, e.g. the last 3 days, every day;
  - (b) Dagster's own staleness over a cross-partition dependency mapping;
  - (c) record what each run read and compare.
- **Decision:** (c).
  - **Fingerprint.** Before reading, `exposure_table` writes `date=D/inputs.json`: a SHA-256 over the registry digest and `(path, size, mtime)` of every visible `*.parquet` file in the run's read range. The sink never rewrites a file, so new data always changes the fingerprint.
  - **Stale partitions.** A partition is stale when its recorded fingerprint differs from the current one. This gives exactly the cumulative rule: a late file in d makes all materialized D ≥ d stale and nothing earlier. A registry change makes everything stale.
  - **The sensor.** `late_data_sensor` requests one run per stale partition. The run key includes the new fingerprint, so a tick that sees the same state does not ask twice. It waits until the newest input file is `settle_seconds` old (default 300), so a burst of late files triggers one re-run.
  - **Backfills.** `make backfill START END` runs START..END and every materialized partition after END; `--no-cascade` turns that off.
  - Rejected: (a) misses events that arrive late but within the 48 h window, and re-runs days that didn't change. (b) needs a partition mapping from each date to all earlier dates, which Dagster can't express for an unbounded range.
- **Consequence:**
  - The test `test_late_events_backfill` delivers a run in two passes, split by arrival time:
    - Only days 2 and 3 become stale: day 1's late events are past the 48 h window and go to `late/`.
    - The sensor requests exactly those two days, and a backfill from day 2 cascades to day 3.
    - Afterwards every output equals a from-scratch run on the complete data, and day 1 is untouched.
  - A late event costs a re-run of every later materialized day: up to 14 Spark runs for a 14-day experiment, versus 2–3 for the "last 3 days" rule. That is acceptable at the current scale.
  - Postgres alone would be correct after re-running just the latest day, because it upserts every as-of day. The per-date Parquet history needs the cascade.

## D35. Pipeline metrics as Dagster metadata, not a Prometheus pushgateway (phase 5)

- **Context:** the brief asks for job duration and row counts in Prometheus (pushgateway) or in Dagster's own metadata.
- **Decision:** Dagster metadata.
  - Every materialization records `seconds` and its row counts: units, unit-day rows, rows read, duplicates removed, suffstats/results rows, Postgres rows. Each also records the input file count and bytes.
  - The Dagster UI plots numeric metadata per partition and keeps the history in its run storage. Check results carry their measurements as metadata too, such as lag hours, volume change and duplicate rate.
- **Consequence:**
  - No pushgateway container and no client code. Nothing scrapes these numbers, so they can't drive a Prometheus alert, which is why alerts go to the webhook instead.
  - If the platform later runs Prometheus for the Go services (it already exposes `abp_sink_*`), pushing the same numbers from a run-success sensor is a small addition.

## D36. Which data-quality checks block, and how each is defined (phase 5)

- **Context:** the pipeline needs freshness, volume, schema, duplicate and SRM checks, and has to decide which ones stop downstream assets.
- **Decision:**
  - Checks run inside the asset that first reads a topic, after it wrote its output: `exposure_table` checks exposures, `unit_metrics` checks metrics. Blocking checks use Dagster's `blocking=True`: the step fails and nothing downstream runs. The other checks are `WARN` severity. Every failure also POSTs an alert.
  - **Freshness (blocking).** The newest `hour=` partition of the topic must end at most 3 h before the end of day D.
    - Why blocking: without it the day is incomplete, and its results would be wrong without anyone noticing.
    - The reference is the end of D, not the wall clock. The check means the same for the 02:00 run and for a backfill of an old day.
  - **Schema (blocking).** The day is read with the analysis schema, exactly as the analysis reads it. Every key column must be non-null and non-empty. A file that lacks a column reads as nulls in it; the check names such files and their missing columns.
    - Why blocking: null `unit_id`s would become one fake unit per experiment.
  - **Volume (warn).** Rows must be within ±50% of the trailing 7-day median, and the check is skipped while fewer than 7 earlier days have data.
    - Why warn: real traffic varies with launches and holidays, and a drop also shows up in SRM and freshness.
    - Why 50%: exposures are first exposures only, so they decay as the user pool saturates. In the 90k-user run, day 8 is −42% against its median, which a 30% bound would flag on every clean run.
  - **Duplicates (warn).** At most 2% of rows may repeat an `event_id`.
    - Why warn: the analysis dedupes, so results stay correct, but a higher rate points at a producer bug. The default simulator config has 1%.
  - **SRM (warn, marks results untrusted).** The results are computed; `srm_checks` sets `results.trust_status = 'untrusted'` with reason `srm` for every (experiment, as-of day) whose SRM test flagged. Blocking would hide the evidence the dashboard needs for the banner.
  - **Guardrails (warn).** The check fails if any guardrail FAILs on an experiment's latest day.
- **Fault flags:** each check can be triggered from the simulator (D37), and the tests prove it.
- **Consequence:** a blocked day keeps its previous outputs, if any. When the missing data arrives, the fingerprint changes and the late-data sensor re-runs it (D34).

## D37. Simulator faults for the pipeline checks, and two-pass delivery (phase 5)

- **Context:** the acceptance criteria require every data-quality check to be triggerable by a simulator fault flag.
- **Decision:** three new faults and one output option.
  - `--outage-start/--outage-hours`: events arriving in the window are lost. This covers duplicates and late copies; a copy that arrives after the window survives. A tail outage triggers freshness; a whole lost day triggers volume.
  - `--schema-drift-date` (`--mode parquet`): adds one exposures file from a "legacy writer" whose unit column is named `user_id`, written with Spark into that day's partition. The sink can't produce such a file because it validates every record (dead-letter), so the fault models a second writer.
  - Duplicates and SRM use the existing `--duplicate-rate` and `--drop-treatment-exposures`.
  - `--arrived-before/--arrived-from` with `emit -first-offset` deliver one run in two passes, as Kafka would with later offsets. Ground truth stays that of the whole run; `pqcheck` verifies the union of the two passes.
- **Consequence:** `test_quality.py` builds one seeded run per fault. Each fault makes exactly its own check fail, on both topics where it applies, and nothing else; the clean run passes every check on every tested day.

## D38. Trust status in the results table; the registry can come from Postgres (phase 5)

- **Context:** a failing SRM check must mark the results untrusted in the results table. Phase 3's notes said the registry should eventually come from Postgres.
- **Decision:**
  - Migration `0003_orchestration.sql` adds `results.trust_status` and `untrusted_reasons`. `trust_status` is `'trusted'`, `'untrusted'`, or NULL for not checked yet: `experiment_results` rewrites rows and `srm_checks` then sets the status.
  - The migration also adds `experiments.guardrails` (default `{latency_per_session}`).
  - `ABP_REGISTRY=postgres` builds the registry from `experiments` and `variants`. Draft experiments are excluded, and weight = split width / 10000.
- **Consequence:**
  - Between the two assets, or when a blocking check stopped the run, a row's trust is NULL. The dashboard should show "checks pending", not "trusted".
  - The admin API does not set `guardrails` yet (phase 6/7).
  - The simulated runs keep using `experiments.json`: their experiments are not in the config store.

## D39. Atomic-enough output swaps (phase 5)

- **Context:** each partition must overwrite its own output, writing to a temporary path and then swapping it in.
- **Decision:**
  - Every output is written to a hidden sibling (`.<name>.tmp-<id>`) and then renamed into place. Files use one atomic `rename`.
  - A Spark output is a directory, and a directory can't be renamed over a non-empty one. So the old one is renamed aside first, the new one renamed in, and the old one deleted.
  - Leftovers of a crashed run are deleted the next time that output is written.
- **Consequence:**
  - A reader never sees a half-written output. For an instant between the two renames it may see none; readers are the next asset in the same run and the results API (which reads Postgres), so that window doesn't matter here.
  - Two runs must not write the same partition at once. `deploy/dagster.yaml` limits the instance to one concurrent run, which also keeps local Spark memory bounded.

## D40. The dashboard talks to one origin; admin calls are proxied by the results API (phase 6)

- **Context:** the dashboard needs results (results API) and admin actions (assignment service). The spec allows proxying or calling the assignment service directly from the UI.
- **Options:** (a) the browser calls both services, which needs CORS on the assignment service and two URLs in the UI; (b) the results API reverse-proxies `/api/admin/*` to the assignment admin API.
- **Decision:** (b). `resultsapi` forwards `/api/admin/<path>` to `<admin>/<path>` unchanged (`httputil.ReverseProxy`), sets `X-Actor: dashboard` when the caller sent none, and answers 502 if the service is down, 503 if no admin URL is configured. It can also serve the built dashboard (`-static dashboard/dist`), so one process serves the whole UI.
- **Consequence:**
  - The assignment service stays the only writer of experiment config and keeps its own validation. Status codes and messages pass through, so an unsafe ramp shows the service's 409 text verbatim in the UI (tested in Go, Vitest and Playwright).
  - No CORS anywhere. In development Vite proxies `/api` to the results API.
  - No auth (non-goal); `X-Actor` is informational only.

## D41. Simulated experiments are registered in Postgres with the simulator's ids (phase 6)

- **Context:** the dashboard shows owner, status, dates and the expected split from the `experiments` and `variants` tables, but simulated runs (phase 2–5) only exist in `experiments.json`. Their `results` rows carry the simulator's experiment ids (100, 101, …), and identity columns are assigned by Postgres.
- **Options:** (a) the results API lists experiments from `results` alone; (b) create them through the admin API and rewrite the ids in the event data; (c) write the simulator's config snapshot into the config tables with its own ids.
- **Decision:** (c), in `python -m simulator.register`. It upserts layers by key and experiments by id (`OVERRIDING SYSTEM VALUE`), with variants, allocations (released at the stop time) and an audit row, in one transaction. It refuses to touch an id or key that belongs to an experiment not created by the simulator (salt not `sim-…`), and moves the id sequence past the largest id so the admin API never hands out a simulated id. Status is derived from the run's dates and `now()`.
  - The results API still lists experiments that only have results, as `unregistered` (option a as a fallback).
- **Consequence:** simulated and real experiments look the same in the dashboard. Simulated ones have no config versions (the SDKs never evaluated them through the service); the audit row says where they came from.

## D42. What makes results "untrusted" in the UI (phase 6)

- **Context:** the detail page must show a red banner if SRM fails or data is stale. Phase 5 left `trust_status` NULL until the checks run (D38).
- **Decision:** computed per experiment from the rows of its newest as-of date (`resultsapi/model.go`):
  - **Trust:** `untrusted` if any row has `trust_status = 'untrusted'` or `srm_flag` (so an SRM is shown even when results were loaded by the CLI and the pipeline checks never ran); otherwise `pending` if any row is unchecked (NULL); otherwise `trusted`. `pending` gets a yellow note, not the red banner.
  - **Freshness:** the expected newest as-of date is the last full UTC day before `now − 6 h` (the job runs at 02:00 for the previous day; 6 h covers the run), capped at the experiment's last day. Results older than that are stale. Nothing is expected before the first full day.
  - **Banner:** untrusted or stale. The list shows the same state as a badge and strikes through an untrusted headline.
- **Consequence:** a finished experiment never goes stale; a running experiment with no pipeline run goes stale a day after it starts. Freshness is about the results, not raw data (that is the pipeline's freshness check, D36).

## D43. Scorecard semantics (phase 6)

- **Context:** each results row has raw and CUPED columns, a decision basis, a fixed-horizon p-value, an always-valid p-value and (secondary) a BH-adjusted p-value. Phase 4 showed the mSPRT is valid but low-powered at the default τ (D32).
- **Decision:**
  - The headline (list page) is the primary metric at the newest as-of date, using the analysis's `decision_basis`. For a stopped experiment that is the planned end: the fixed-horizon result is the decision.
  - The CUPED toggle swaps means, lift, CI and p-value for mean metrics and adds the variance reduction; ratio metrics have no CUPED estimate and stay raw (labelled).
  - The always-valid p-value is shown next to the naive one, and the time-series tab says in words what daily peeking at the naive p-value would have concluded (computed from the data, not hard-coded).
  - Colour: a CI entirely above 0 is green, below 0 red, otherwise grey (sign, not good/bad). Guardrails are coloured by their verdict instead (a +5% latency is a red FAIL).
- **Consequence:** a reader sees "significant" only for the estimate the analysis chose. The legend states that green means "above 0", not "good", since metric direction (higher is better?) is not in the data model.

## D44. Dashboard dependencies and Node (phase 6)

- **Context:** React + TypeScript + Vite and a charting library are in the stack; the phase spec names Vitest, Testing Library and Playwright. Node was not installed in WSL (only a Windows one).
- **Decision:**
  - Node 26 LTS from nodejs.org (checksum verified) in `~/.local/opt/node`, like Go; `make` targets use `NODE_BIN`.
  - Runtime deps: `react`, `react-dom`, `recharts`. Dev: `vite`, `@vitejs/plugin-react`, `typescript`, `@types/*`, `vitest`, `jsdom`, `@testing-library/react`/`dom`, `@playwright/test`. All pinned exactly in `package-lock.json`.
  - No router library: three hash routes (`#/`, `#/experiments/:id/:tab`, `#/admin`) in 15 lines. The CI chart is plain SVG (a forest plot is a few lines; Recharts is used for the two time-series charts and the exposure bars).
  - Playwright runs the headless Chromium shell, which needs no extra system packages here.
- **Consequence:** `make test` now also type-checks the dashboard and runs Vitest (it runs `npm ci` first if `node_modules` is missing). The Playwright tests need the stack and data, so they are a separate target (`make dashboard-e2e`).

## D45. `make demo` runs everything in containers (phase 7)

- **Context:** the demo must work from a clean clone by following the README alone. The developer targets need Go, uv, a JDK, Node and psql on the host.
- **Options:** (a) chain the existing host targets (`dashboard-data`, `run-resultsapi`, ...), (b) build images and run every step in containers with compose.
- **Decision:** (b). `deploy/demo.sh` builds the four images, starts Postgres and Redpanda, then the assignment service, sink, results API (serving the built dashboard) and Dagster webserver from the compose profile `app`. The simulator, pqcheck, registration and the Dagster job run in one-shot `pipeline` containers. The data goes through the real path: simulator → Kafka → sink → Parquet volume → Dagster/Spark → Postgres → results API.
  - Every run starts clean: database `abp_demo` is dropped and recreated, topics and the sink's consumer group are reset, the `demodata` volume is removed. The `abplatform` database used by tests and the phase 1–6 targets is never touched.
  - The Dagster job runs for the last day only. It recomputes every daily snapshot (D27), so the time series is complete; the other 13 partitions show as not materialized in the Dagster UI. `make pipeline-demo` shows the per-day backfill.
- **Consequence:** the host needs Docker (compose v2), bash, curl and make. The first run pulls the base images and builds (92 s measured, mostly the Python image); later runs reuse the layer cache.

## D46. Images: distroless for Go, one Python image for the data steps (phase 7)

- **Context:** the phase asks for multi-stage, non-root, small images.
- **Decision:**
  - The Go services (assignment, sink, results API) are static binaries (`CGO_ENABLED=0`, `-trimpath -s -w`) on `gcr.io/distroless/static-debian13:nonroot`, uid 65532. They are 27–40 MB. The results API image also carries the built dashboard (a Node build stage), so one process serves UI and API.
  - The simulator, analysis, Dagster and migrations share one image, `pipeline`: `python:3.12-slim-bookworm` + OpenJDK 17 JRE (PySpark 3.5 supports Java 8/11/17) + `psql` + the uv-locked environment (`--no-dev`) + three Go helpers (`emit`, `pqcheck`, `assign`). It runs as uid 65532 too.
- **Consequence:** the `pipeline` image is 1.96 GB, most of it the PySpark wheel, the JRE and scipy/numpy. It is not small. Splitting it (a Spark image without Dagster, a slim simulator image) would save little, because every step that needs Dagster also needs Spark. Distroless images have no shell, so compose cannot run a health-check command inside them; `deploy/demo.sh` polls their HTTP endpoints instead, and Kubernetes uses `httpGet` probes.
- **Phase 14 update (D79):** PySpark and the JRE are gone, so `pipeline` is now `python:3.12-slim-bookworm` + `psql` + the uv environment + the Go helpers: **997 MB** (`docker image ls`; 240.9 MB of content), down from 2.1 GB ([before-after](results/v2/before-after.md)). It holds the dataset steps, the analysis CLI, the simulator and migrations. Airflow has its own image (D75).

## D47. How the demo knows the sink has caught up (phase 7)

- **Context:** the sink is a long-running consumer with no "done" signal. The analysis must not start before every event is in Parquet.
- **Decision:**
  - Compose (`make demo`): poll `rpk group describe` until every partition of both topics has a committed offset equal to its end offset. The sink commits an offset only after the Parquet files holding those records are renamed into place (D20), so committed lag 0 means everything is on disk. Then `pqcheck` must pass once.
  - Kubernetes (the seed Job, removed in D68): the Job cannot run `rpk` against the group from inside the pipeline image, so it retries `pqcheck` (Parquet vs the simulator's ground truth; it also fails on `.tmp` files) every 10 s for up to `seed.waitSeconds`.
- **Consequence:** both waits end in the same check: the Parquet tree matches the ground truth exactly. A real data problem looks like a timeout in Kubernetes; the Job then prints the last pqcheck report.

## D48. One Helm chart with in-chart Postgres and Redpanda (phase 7)

- **Context:** the phase asks for charts for the five services, with Postgres and Redpanda through community charts or simple manifests.
- **Options:** (a) the Bitnami Postgres chart and the Redpanda chart as dependencies, (b) simple single-replica StatefulSets in our chart.
- **Decision:** (b), in one chart `deploy/helm/abplatform`. The Redpanda chart brings an operator-style setup (TLS, cert-manager, several brokers) that is far more than a laptop needs. Bitnami's free image catalogue changed in 2025, so the chart would need image overrides anyway.
  - A `setup` Job per Helm revision creates the topics with 6 partitions (auto-create is off, so nothing creates a 1-partition topic first) and applies the migrations. It is a plain Job, not a hook: with `--wait`, a post-install hook would run only after the Deployments are ready, and they wait for the schema.
  - Assignment, results API and Dagster have an init container that waits for the newest migration (`migrations.latest`, checked against `assignment/migrations/` by `make chart-check`). The sink and the seed Job (removed in D68) wait for the topics.
  - The sink, Dagster and the seed Job (removed in D68) share one ReadWriteOnce volume (`/data`). That is enough on a single node; a multi-node cluster needs object storage for the Parquet tree (S3/MinIO), which the sink does not support yet.
  - All pods run as non-root with a read-only root filesystem (except Postgres and Redpanda, whose images write to their data directories), have requests and limits, and readiness/liveness probes. Prometheus scrape annotations are on every pod that serves metrics: assignment, sink, results API (`/metrics`, D50) and Redpanda (`/public_metrics`).
- **Consequence:** `helm install` is enough on k3d. For production, Postgres and Redpanda should come from managed services or their operators; the chart's `postgres`/`redpanda` sections would then be replaced by connection settings.

## D49. CI split: PR checks, main images, nightly A/A gate (phase 7)

- **Decision:**
  - Every push and PR (`ci.yml`): `make lint test` (Go, Python, TypeScript), generated code and golden vectors up to date, `make chart-check`, integration tests against compose Postgres + Redpanda. PRs also run `buf breaking` against the base branch.
  - Main (`images.yml`): build the four images, scan each with Trivy, push them to GHCR (`abplatform-<name>:<sha>` and `:main`), then run `deploy/k3d-up.sh` with those images on a k3d cluster: chart install, seed Job (removed in D68), dashboard and API checked through the ingress.
  - Images are built, scanned, and pushed only if the scan passes. Trivy fails the build on HIGH or CRITICAL findings that have a fixed version (`--ignore-unfixed`). Findings without a fix are reported but don't block, since nothing in this repo can act on them. The `pipeline` image is gated on OS packages only (D51).
  - Nightly (`nightly.yml`): `make validate-nightly` runs §1 of the validation suite (2,000 A/A experiments) and `python -m validation check-aa` fails if any false-positive-rate CI misses 0.05. The other sections take 20+ minutes and test power and coverage, which a broken test statistic would also break in A/A.
- **Consequence:** the seeds are fixed, so the nightly run reproduces the committed `aa.json` exactly unless code or dependencies change. It is a regression test of the statistics, not a fresh random draw. A dependency update (numpy, scipy) that changed the results would show up there first.

## D50. `/metrics` on the assignment service and the results API (phase 7)

- **Context:** the chart should carry Prometheus scrape annotations, but only the sink served metrics.
- **Decision:** both HTTP servers are wrapped by `WithMetrics` (in `assignment/admin` and `resultsapi`): `/metrics` with Go runtime and process collectors, `abp_http_requests_total{code,method}` and `abp_http_request_duration_seconds{code,method}`, each with a `service` label. It uses `prometheus/client_golang`, already approved (D15). No per-route label: the admin API's paths carry ids, and the mux pattern is not exposed by the standard library middleware.
- **Consequence:** the assignment service's gRPC config stream has no metrics yet (connected SDKs, snapshot pushes).

## D51. Trivy policy for the `pipeline` image: OS packages gate, PySpark's bundled jars are reported (phase 7)

- **Context:** the first scan found fixable HIGH/CRITICAL issues in two places.
  - Go binaries: `golang.org/x/net` v0.60.0, CVE-2026-78661. Bumped to v0.62.0 in every module; the three Go images now have no findings.
  - The `pipeline` image: 6 Debian packages (fixed by `apt-get upgrade` in the Dockerfile), and 82 findings (78 HIGH, 4 CRITICAL) in jars that ship inside the PySpark 3.5.10 wheel: the Hadoop client runtime, netty, jackson, derby, zookeeper, mesos, jetty and others.
- **Options:**
  - (a) gate on everything, so the main branch never builds images;
  - (b) delete or replace jars inside the wheel, an untested Spark distribution;
  - (c) move to PySpark 4.x, outside the stack in the brief;
  - (d) gate the `pipeline` image on OS packages only and report its libraries.
- **Decision:** (d). The jars' exposure is limited here. Spark runs in local mode inside a batch container: no cluster manager, no UI (`spark.ui.enabled=false`), no Hive metastore, and no listening ports reachable from outside the pod. It reads only Parquet written by our own sink. The three Go images and every OS package stay fully gated.
- **Consequence:** `make scan` and `images.yml` print the jar findings on every build, so they stay visible ([docs/results/phase7-trivy.txt](results/phase7-trivy.txt)). Revisit when a PySpark 3.5 patch release updates its bundled jars, or when the stack moves to Spark 4. This is a known issue, not a fixed one.
- **Phase 14 update (D79): every image now gates on libraries too.** With PySpark removed, the `pipeline` image has 0 fixable HIGH/CRITICAL findings in OS packages and libraries, and so do the Go images. `make scan` and `images.yml` gate all five images on both (`vuln-type: os,library`).
  - **One accepted finding, in the `airflow` image:** CVE-2025-47273 (HIGH, setuptools path traversal in `PackageIndex`, fixed in 78.1.1). Trivy reads it from `pip/_vendor/vendor.txt`: pip 25.x and 26.x list setuptools 70.3.0 there, but vendor only `pkg_resources` from it, so the vulnerable `setuptools/package_index.py` is not in the image. It is listed in [`.trivyignore`](../.trivyignore) with this reason, and the unsuppressed scan is kept in [after/trivy.txt](results/v2/after/trivy.txt). Revisit when pip's vendor list moves past 78.1.1.
  - The full `apache/airflow` image had 6 more HIGH findings (jackson and guava inside `ray_dist.jar`, which the Ray provider installs); the slim base drops them (D75, [after/airflow-base.txt](results/v2/after/airflow-base.txt)).

## D52. Streaming technology: a Go consumer, not Spark Structured Streaming (phase 10)

- **Context:** the guardrail job needs event-time 1-minute windows, a ~2-minute watermark, cumulative state, a stream–stream join on `unit_id`, exactly-once restart, and a stop call within seconds of detection. The phase allowed either Spark Structured Streaming (in PySpark already) or a Go consumer with in-memory windowed state, not both.
- **Options:**
  - (a) **Spark Structured Streaming.** Native watermarks and stream–stream joins. But it needs the `spark-sql-kafka` connector jars, which are not in the PySpark wheel: an extra download, and more jars for the Trivy story (D51). Micro-batch triggers add seconds per batch, and a JVM sits in the kill path. The always-valid running p is per-look state, which needs `flatMapGroupsWithState`/`applyInPandasWithState`; that state then lives in Spark's checkpoint format, separate from the Postgres action log. The kill/alert side effects would run in `foreachBatch`, where at-least-once replay makes idempotence our problem anyway.
  - (b) **Go consumer** (`franz-go`, already in the stack) with the state machine in plain Go: windows, join and rules are a few hundred lines, testable without I/O, and run in one process next to the other Go services.
- **Decision:** (b). Detection is tiny (four metrics, a few experiments × variants); the hard parts are semantics (event time, lateness, join, restart) and side-effect safety, which are easier to get exactly right, and to test deterministically, in code we own. It also keeps the kill path short: measured detection→stop API→SDK in tens of milliseconds (results/guardrails/ttk.txt).
- **Consequence:** we own watermarking and checkpointing (D53) instead of inheriting Spark's. One process holds all state, so it scales vertically; partitioning by unit across several consumers is possible (state is keyed by unit and experiment) but not built. The detection rules exist twice, Python (reference, `analysis/stats/sequential.py`) and Go (`guardrails/detect`), kept equal by golden vectors.

## D53. Exactly-once restart: whole state + offsets in one Postgres row, no consumer group (phase 10)

- **Context:** "restart must not double-count." Kafka consumer-group commits and a separate state store can disagree after a crash.
- **Options:** (a) consumer-group offsets + idempotent per-event dedupe (needs every event id in state); (b) Kafka transactions (exactly-once only within Kafka; our outputs are in Postgres); (c) checkpoint the engine state **and** the offsets it covers atomically in the same store, and seek to those offsets on start.
- **Decision:** (c). Every 5 s the job gob-encodes the engine `State` and writes it with the per-partition next offsets in one `INSERT ... ON CONFLICT` into `guardrail_checkpoints`. On start it restores both and assigns partitions at those offsets (`ConsumePartitions`, no group). Records already fetched when shutting down are processed before the final checkpoint. Outputs are upserts keyed by (experiment, check/variant, minute), and actions go through the idempotent claim (D56), so the replay after a crash only rewrites.
- **Consequence:**
  - Tested by `TestRestartDoesNotDoubleCount` (random crashes, final state equals a clean pass) and `TestNoCheckpointWouldDoubleCount`.
  - Results that depend on *cross-partition arrival order* can differ between a run and its replay: an event near the watermark can be on time in one run and late in the other, and which of a conflicting unit's exposures came first. The test fixture keeps units sticky to partitions and delivers in event-time order, as the real producers (SDK, keyed by unit) do. Counts are never doubled either way.
  - The checkpoint is the whole state: ~66 B per tracked unit, 131 MB and 1.5 s to serialize at the 2M-unit cap (results/guardrails/state_size.txt). At that scale the next step is an incremental checkpoint (changelog of touched units, or a key-value store such as Pebble), or a shorter unit TTL.
  - New job name = fresh state. `-from-end` (default) starts a job without a checkpoint at the end of the topics.

## D54. Detection parameters: τ = 5 × threshold, pooled variance, SRM concentration 1000 (phase 10)

- **Context:** the mSPRT mixture scale τ and the Dirichlet concentration trade early detection of large effects against power for small ones; the always-valid guarantee holds for any choice.
- **Decisions:**
  - Rate checks: normal mixture centred at 0 with **τ = 5 × the configured threshold** (0.01 if the threshold is 0). The interesting effects are at or a little above the threshold; τ a few times larger keeps power for effects 2–10× the threshold. Variance of p_t − p_c is the **pooled** binomial variance (under H0 the rates are equal, so pooling is the efficient estimate under the null the test controls).
  - Trigger needs both always-valid **p < α** and the observed difference **> threshold**: "statistically real" and "big enough to care".
  - Looks start at `min_sample` per arm (skipping looks keeps validity; the normal approximation is poor below it).
  - SRM: Dirichlet-multinomial Bayes factor with prior α_k = **1000 · θ0_k** (centred on the split). 100 was tried first; 1000 detected a 5% loss of treatment exposures faster at the same α in `test_sequential.py`'s seeded runs.
- **Consequence:** measured A/A false kills 0.001 per experiment-day [0.000, 0.006] and SRM alerts 0.002 [0.000, 0.007], against 0.32–1.0 for naive per-minute tests (results/guardrails/offline.txt). The Python and Go versions use the same constants (golden vectors).

## D55. Platform-incident guard and SRM as alert-only (phase 10)

- **Context:** when everything degrades (a bad deploy, a dependency outage), treatment and control both get worse. A rate *difference* test usually stays quiet, but the absolute-max check (treatment error rate > 5%) would kill every experiment, and a slightly worse treatment can cross the rate threshold during the chaos.
- **Decision:**
  - Control is *degraded* if its error rate over the last 5 closed windows is > 2× **and** > +1 pp above its own previous 30 windows (≥ 500 requests), **or** above half (`IncidentCeilingShare`) of the experiment's `error_rate_max` threshold. The ceiling catches an incident from the first minutes of an experiment (no baseline yet) and one that ramps up slowly.
  - A degraded control turns every triggered check except SRM into status `incident`: one `incident_alert` (at most every 30 minutes, platform-wide) and `kill_suppressed` rows, never a kill.
  - **SRM defaults to `alert`.** SRM means the data is untrustworthy, not that users are harmed; the usual cause is logging, and stopping would lose the evidence. Owners can set `auto_kill` per experiment.
- **Consequence:** a real treatment fault that starts during an incident is not killed until control recovers; humans get the incident alert. Measured in `make guardrail-bench` (results/guardrails/incident.txt).

## D56. Actuator rails: claim-before-stop, circuit breaker, cooldowns (phase 10)

- **Context:** the bot writes to production config. Every rail must hold across restarts and races.
- **Decisions:**
  - **Idempotence in the database:** `guardrail_actions` has a partial unique index, one `kill` row per experiment. The bot claims the row (`pending`) *before* calling stop, then marks it `done`/`failed` with the published config version. A failed stop is retried on the next trigger; a 409 because the experiment is already stopped counts as done. On start the bot loads completed kills. So repeated triggers, two bot instances or a restart produce one stop and one audit entry.
  - **Circuit breaker:** more than N = 3 distinct experiments requesting a kill within M = 10 minutes opens it for the rest of the window; kills become `kill_suppressed` and one `circuit_open` alert asks for a human. Distinct experiments, so one experiment re-triggering does not open it.
  - **Cooldown:** alerts for one (experiment, check) at most every 15 minutes; after a kill the experiment is skipped entirely (it is stopped; the kill is the cooldown).
  - **Only stop:** the `Stopper` interface has only `Stop`; the HTTP client calls only `POST /experiments/{id}/stop`. `TestStopperHasOnlyStop` stops compiling if the interface grows.
  - `auto_kill_enabled` defaults to false (alert only); `dry_run` records `would_kill` and alerts.
- **Consequence:** each rail has a test in `guardrails/actions` and `TestPGClaimKillIsIdempotent` checks the database side. The breaker state is in memory: a restart closes it (the kills it suppressed are re-evaluated and suppressed again only if the incident persists).

## D57. Tagged events first, bounded unit join as fallback; conflicts stay with the first variant (phase 10)

- **Context:** the fast path must attribute guardrail events to variants. Exposures and metric events are separate streams, and services other than the one hosting the SDK may not know the assignment.
- **Decisions:**
  - `MetricEvent.assignments` (new field 7) carries the unit's variants. `client.Track` evaluates locally **without** logging an exposure, so tracking can't inflate exposures or SRM counts. Tagged events need no state.
  - Untagged events are joined to the unit's first exposure per experiment, keeping only events at or after it. State: units with a 24 h TTL after their last event, capped at 2M units; untagged events waiting for an exposure capped at 100k and dropped when their window closes. Over the caps, events are counted and dropped, never block.
  - A unit seen in two variants stays in the first one (batch excludes such units, §9). The stream cannot rewrite windows already written; for safety the first variant is the one that served the unit.
- **Consequence:** sizes are bounded and measured (results/guardrails/state_size.txt). A unit whose exposure arrives more than ~2 minutes (watermark) after its untagged events loses those events.

## D58. How time to kill is measured (phase 10)

- **Context:** "fault starts → detection → stop API → new config at SDK → error rate back to baseline", p50/p95 over ≥ 20 trials.
- **Decision:** `gbench ttk` runs `bin/livesim` (real SDK, real Kafka, real assignment service, real guardrail job) per trial at 1,000 requests/s, 1× speed, treatment error rate 1% → 5% after 30 s. Stage timestamps come from three processes on one host clock: livesim's report (`fault_start`, `experiment_gone` when the SDK's snapshot no longer has the experiment, `first_request_after_gone` = first request served control afterwards), `guardrail_actions` (`detected_at`, `stop_completed_at`, `config_version`) and `config_versions.published_at`. "Back to baseline" is the first request after the SDK dropped the experiment (every later request is control); as a check, livesim also reports the first full 1-second bucket whose error rate is back near 1%. The guardrail job gets a fresh job name per bench run, so it starts at the end of the topics instead of restoring an old checkpoint and replaying a backlog (a first attempt reused the name and was discarded for that reason). For the 20 trials the circuit breaker is set out of reach (`-circuit-n 1000`): each trial kills one experiment about every 40 s, which would otherwise open it after the fourth; the breaker has its own tests and the incident run uses the default.
- **Consequence:** detection dominates and is bounded below by statistics (the mSPRT needs enough errors), not by the pipeline. Stage times are from one machine; WSL's clock can be stepped by the host, which would show as a negative or inflated stage (none was seen in the committed run). The result is per-trial in `ttk_trials.csv`.

## D59. Real datasets drive the demo; the simulator stays the source of truth for validation (phase 11)

- **Context:** phase 11 makes three public A/B datasets (Hillstrom, Cookie Cats, Criteo uplift) the default data of `make demo`. The simulator was the only data source before.
- **Options:** (a) replace the simulator everywhere; (b) datasets for the demo and end-to-end pipeline, simulator for `make validate` and the guardrail benches; (c) keep the demo on the simulator and analyse the datasets offline only.
- **Decision:** (b). A real dataset has no known true effect, so it cannot show that a test is calibrated or that a CI covers the truth. Only a generator with ground truth can (A/A false-positive rate, injected-effect recovery, peeking inflation, SRM detection). The datasets also have no latency, error or crash events, which the real-time guardrails (phase 10) need. On real data we run the checks that do not need the truth: agreement with an independent pandas/scipy reference, placebo A/A splits of the control arm, and semi-synthetic lifts added to real outcomes (`docs/DATASET_RESULTS.md`).
- **Consequence:** `make demo` shows real experiments; `DEMO_SOURCE=sim make demo` restored the simulated one until D68 removed it. `make validate`, `make validate-nightly`, `make guardrail-bench` and `make guardrail-demo` are unchanged.

## D60. Imported experiments: assignment from the data, intended split in buckets, synthetic calendar (phase 11)

- **Context:** the datasets record each unit's arm and outcomes but no timestamps, and the platform's experiments are bucket ranges evaluated by the SDK.
- **Options:** for assignment, re-hash units through the SDK (would invent a new randomisation) or take the dataset's arm. For timestamps, put every event at one instant, or spread them with a seeded generator inside a plausible window.
- **Decision:** the arm is the dataset's own (`segment`, `version`, `treatment`). The experiment is registered (`python -m datasets register`) with fixed ids 900–902, `source = 'imported'` (migration 0005), status `stopped` and its *intended* split in buckets: Hillstrom 3334/3333/3333, Cookie Cats 5000/5000, Criteo 1500/8500. That is the v2.1 "Treatment Ratio: .85" from ailab.criteo.com; a first draft used .846, the v1 dataset's ratio, which gave SRM p = 0 against v2.1's 15.000% control. SRM is tested against these weights. All datasets start on a synthetic day 0 (2026-11-02T00:00Z). Each adapter documents its timestamp rule (exposure spread over hours or days, outcomes inside the dataset's stated window) and draws them from a seeded stream per (dataset, purpose). Hillstrom's `history` becomes a `spend` event at day −7 ± 12 h, inside CUPED's 14-day pre-period. Event ids are xxh3-128 of `dataset|row|event type|k`, so the same input and seed give byte-identical output, and a replayed duplicate is dropped by the analysis's `event_id` dedupe (D24).
- **Consequence:** per-unit sums of the events equal the dataset's columns exactly, so final-day results equal the raw-CSV reference (`make datasets-check`). Intermediate daily snapshots and the time series depend on the synthetic calendar and say nothing about the real tests' timing. The admin API refuses every change to an imported experiment (409), and as a stopped experiment it is never in a published config. Its allocation row is released at the synthetic stop time.

## D61. Replay in Go, sharing the emit line format and the sink's Parquet writer (phase 11)

- **Context:** adapter output must reach Kafka in event-time order (keyed by unit, paced, resumable) or go straight to Parquet, and both paths must give identical analysis results.
- **Options:** a Python replayer (kafka client plus a second Parquet writer) or Go, reusing what `bin/emit` and the sink already have.
- **Decision:** Go (`replay/`, `bin/replay`). The line parser and the Parquet writer moved from `sink/cmd/emit` into `sink/eventline`, shared by `emit`, `replay` and (through the writer) the sink's own layout. Kafka mode uses franz-go, sets the record key to `unit_id` and the record timestamp to the event's arrival time, and paces with `-rate` (events/s) or `-speedup` (event time ÷ x). Every N lines it flushes the producer and writes a checkpoint (input path, size, first event id, line number); a restart resumes after the last checkpointed line. Delivery is at least once: lines after the last checkpoint can be sent twice, and the analysis drops the duplicates by `event_id`. A checkpoint from another input is refused. Direct mode writes the same `date=/hour=` Parquet layout as the sink, using the sink's lateness and skew rules.
- **Consequence:** one Parquet writer, so the two modes cannot drift apart. Measured: Kafka-mode and direct-mode results are bit-identical on all four runs, including the full 14M-row Criteo (`docs/results/datasets/kafka_vs_direct_*.txt`). A paced replay turns event-time gaps into wall-clock gaps, so the sink's idle exit must be longer than the longest gap (`SINK_IDLE`). Hillstrom's 6-day gap between pre-period and day 0 is about 17 s at 30,000×.

## D62. CUPED "not applicable" when there is no pre-period data, shown instead of hidden (phase 11)

- **Context:** Cookie Cats (installs) and Criteo have no pre-period events. With a covariate that is zero for everyone, CUPED's θ = cov/var is 0/0.
- **Options:** report CUPED equal to raw with 0% variance reduction; drop the CUPED columns silently; mark it not applicable.
- **Decision:** when the covariate has no variance (`has_cov` false), the analysis leaves every `cuped_*` column and `variance_reduction` null and sets `decision_basis = 'raw'`. The dashboard says "CUPED not applicable: this experiment has no pre-period data…" above the scorecard, and the variance-reduction cell reads "n/a (no pre-period)" (ratios still say "n/a (ratio)").
- **Consequence:** a 0% reduction is never shown when CUPED could not run at all. Hillstrom spend does have a covariate, and its measured reduction is real but tiny (0.04%, D66), which is a different situation from "not applicable".

## D63. Per-experiment metric lists (phase 11)

- **Context:** the datasets' outcomes (`visit`, `conversion`, `spend`, `active_d1`, `active_d7`, `gamerounds`) are not the simulator's metrics, and computing every metric for every experiment would put empty rows on each scorecard.
- **Decision:** the metric catalogue gains these raw metrics (appended, so the simulator's int8 metric codes keep their order), the derived metrics, and a display name and type (`proportion`, `heavy_tailed`, `ratio`, `count`) for each. A registry entry may list `metrics` (column `experiments.metrics`, migration 0005); without one an experiment gets `DEFAULT_METRICS`, the simulator's seven. The dashboard's labels are generated from the Python catalogue (`dashboard/src/metrics.json`, kept current by a test).
- **Consequence:** experiments from before phase 11 analyse exactly as before (the analysis tests are unchanged). An experiment's primary metric and guardrails must be in its list (spec validation).

## D64. CI fixtures: a real sample only where the license allows (phase 11)

- **Context:** CI must not download gigabytes or need Kaggle credentials, and the repo must not redistribute rows it may not.
- **Decision:** `datasets/fixtures/<key>/<file>` mirrors the raw layout (so every command takes `--raw datasets/fixtures`), about 1,000 rows each. Hillstrom (Apache-2.0 on Kaggle) is a deterministic hash sample of the real rows. Cookie Cats' Kaggle license is "other" and Criteo's own release is CC BY-NC-SA 4.0, so both are synthetic rows with the real schema and rough base rates, generated from a seed (`python -m datasets fixtures`), and carry no information about the real data.
- **Consequence:** `make test` runs the adapters, the direct replay, the Spark job and the reference comparison on all three fixtures. Their numbers are not results and are not quoted anywhere.

## D65. Real-data statistical checks use the stats library on unit sums, not 1,000 Spark runs (phase 11)

- **Context:** the placebo A/A test needs 1,000 random splits per dataset, the semi-synthetic check 1,000 more, and the bootstrap 2,000 resamples. A Spark job per split would take hours.
- **Decision:** `python -m datasets realchecks` computes per-arm sums from the adapted per-unit table and calls the same `analysis.stats` functions the pipeline uses (Welch, delta-method ratio, CUPED). `make datasets-check` shows that the pipeline's Spark job reproduces the independent pandas/scipy reference on every dataset (largest relative difference 7.8e-15 for estimates and CIs, 1.7e-13 for p-values), and the reference is computed from the same per-unit table. Rates come with 95% Clopper–Pearson CIs.
- **Consequence:** the checks test the statistics on real data, not Spark's summation. The bootstrap uses Poisson(1) weights within each arm (a standard large-n approximation to the multinomial bootstrap).

## D66. Reporting what the real data say, including the unflattering parts (phase 11)

- **Context:** several real-data results are not the textbook picture: Cookie Cats' split is off (SRM p = 0.0086), CUPED does nothing on Hillstrom spend, and the semi-synthetic mean estimate is biased upward.
- **Decision:** report them as measured, with the reason. (1) Cookie Cats' arms are 44,700/45,489, SRM p = 0.0086 against 50/50. That is real. It is above the platform's SRM threshold (0.001), so the demo shows the result as trusted, without a banner, and the docs say why: the threshold is strict because SRM is checked on every experiment every day. The imbalance is not re-weighted away. (2) `history` correlates with two-week spend at only 0.022, so CUPED's variance reduction on spend is 0.04%; the covariate is genuine, it just predicts little. (3) Spend is non-zero for 0.57% of the control arm (122 of 21,306 customers), so the relative lift (a ratio of two noisy means) is biased upward in a 10,000-unit half (Jensen; about +3% from a CV² term). The mean estimate of a +5% lift is +9.6% and the median +6.4%, while the delta-method CI still covers +5% in 93.6% [91.9, 95.0]% of splits.
- **Consequence:** `docs/DATASET_RESULTS.md` carries these as findings, and the README's "Real datasets" section quotes them.

## D67. Freshness on replayed datasets with closed enrollment (phase 11)

- **Context:** the pipeline's freshness check (D36, blocking) requires each topic's newest `hour=` partition to end within 3 hours of the end of the run date: "the sink had caught up with this day". The imported datasets stop enrolling on day 7 (Hillstrom after 6 hours), but their outcomes run to day 21. For the run date 2026-11-22, the newest exposure hour is 14 days old, so the check failed the first dataset demo even though the sink was fully caught up.
- **Options:** (a) judge freshness by the newest hour of *either* topic; (b) cap the reference at each experiment's end of enrollment, which the registry does not record; (c) make the limit configurable and set it for the dataset demo.
- **Decision:** (c). `ABP_FRESHNESS_MAX_LAG_HOURS` (default 3, unchanged for live traffic) is set to 360 hours by `demo-pipeline.sh datasets-analyze`. The demo has already waited for committed consumer lag 0, and prints the rows written; that is the evidence the check stands in for.
- **Consequence:** the check keeps its meaning for the simulator and for live traffic. For the replayed historical datasets, a stalled exposure partition would not be caught by freshness, only by the demo's own lag wait and the row counts. Option (b) would be the general fix if the platform modelled an enrollment end date.

## D68. Demos run only the real datasets; the Kubernetes demo is removed

- **Context:** after phase 11, `make demo` had two data sources: the three real datasets (default) and the simulator (`DEMO_SOURCE=sim`), and the Helm chart had an optional seed Job (`make k3d-up`, also run by the main-branch CI) that loaded the simulated demo into the cluster. Several demo paths meant several sets of instructions and expected results, and the simulated ones showed made-up experiments next to real ones.
- **Options:** (a) remove the simulator demo paths only; (b) also remove the make targets that run simulated traffic through the pipeline (phases 2–6); (c) delete the simulator entirely. For Kubernetes: switch the seed Job to the real datasets (CI has no copy of them, and the Cookie Cats and Criteo licenses do not allow redistributing their rows, D64), switch it to the small CI fixtures (placeholder numbers on a dashboard), or remove it.
- **Decision:** (a), and remove the seed Job. `deploy/demo.sh` no longer reads `DEMO_SOURCE`; `deploy/demo-pipeline.sh` keeps only the dataset steps; `simulator/configs/demo.toml` is gone. The chart has no `seed` values or Job, and its Dagster reads the registry from Postgres (`ABP_REGISTRY=postgres`), where the admin API creates experiments. `make k3d-up` (and CI's k3d smoke test) installs the chart and checks the dashboard and the results API through the ingress, without data. The simulator stays, because only a generator with ground truth can validate the statistics (D59): `make validate`, `make validate-nightly`, the guardrail benches and the phase 2–6 targets still use it.
- **Consequence:** `make demo` needs `make datasets` first (uv and Kaggle credentials); without the raw files it stops with that instruction. The k3d smoke test no longer checks that data flows end to end inside the cluster (Kafka → sink → Dagster → Postgres); that path is covered by `make demo` and `make test-integration` on compose. The phase 7 measurements ([phase7-demo.txt](results/phase7-demo.txt), 241 s; [phase7-k3d.txt](results/phase7-k3d.txt), 278 s) are kept as records of that phase, not as commands to rerun.

## D69. Remove the simulator tooling that the real datasets made redundant

- **Context:** an audit after D68 sorted everything built on generated data into three groups. (1) Must stay: the simulator and `make validate`, livesim and the guardrail benches, the orchestration fault tests, the Spark ground-truth tests, the SDK assignment path, the synthetic CI fixtures. Real data has no known effect, no faults, no latency/error events, and bypasses the SDK. (2) Could go, at a cost. (3) Generated run output on disk.
- **Options:** keep everything; remove (2) and (3); remove (2) selectively.
- **Decision:** remove (2) and (3).
  - `make simulate`, `simulate-e2e`, `analyze`, `analyze-report` and `analysis/report.py`'s CLI (its `compare_rows` moved into `analysis/tests/test_e2e.py`), `deploy/summarize_run.py`. `deploy/simulate-e2e.sh` stays: `make validate-kafka` uses it, and its `CONFIG` is now required.
  - `make bench-pipeline` keeps only `pipebench` (the README's 779k–789k events/s). The 28-day simulated history replay (31.7k events/s into 11.9k small files) and the direct-path runs are gone; that removal also fixed a bug, since phase 5 had redefined `PIPE_OUT` to a directory, which `bench-pipeline`'s recipe then used.
  - `make delta-bootstrap` and `analysis/checks/`. `datasets-realchecks` compares the delta method with the bootstrap on real data, and `make validate` measures the naive CI's under-coverage.
  - `make pipeline-demo` (phase 5). The late-data sensor and backfill keep their tests in `orchestration/tests/`.
  - `make dashboard-data`, `make dashboard-truth` and their scripts; `simulator/configs/` (e2e.toml, dashboard.toml). `make dashboard-e2e` now runs on the `make demo` database: the smoke test opens Hillstrom, and the six screenshots of the simulated set (01–06) are removed.
  - The generated runs under `data/` (`runs/{fast,pipeline,dashboard,e2e,validation-e2e}`, `e2e/`, `validation-e2e/`; about 1.1 GB, git-ignored).
- **Consequence:** the results files those targets produced (`phase2-pipeline.txt`'s simulator part, `phase3-*.txt`, `phase5-pipeline/`, `phase6-dashboard-truth.txt`) are kept as records of their phases, not as commands to rerun; the docs that quote them say so. The README no longer shows the SRM banner, CUPED toggle, time series or health pages: none of the real datasets fails SRM (Cookie Cats p = 0.0086 is above the 0.001 threshold). Those pages are still covered by the Vitest component tests. Nothing in `make test`, `make validate` or the guardrail benches lost coverage.

## D70. v2: DuckDB SQL replaces PySpark for the analysis (phase 12 plan)

- **Context:** the analysis has one job: reduce the sink's Parquet to per-unit sums, then to per-variant sufficient statistics, for a handful of experiments a day. The largest input the platform has ever processed is the full Criteo replay: 14,677,295 events (13,979,592 exposures, 697,703 metric events) in 3,083 Parquet files ([replay.txt](results/datasets/replay.txt)). Spark runs here only in `local[*]` mode on one machine (24 logical CPUs, 15 GB RAM). On full Criteo it needed `ABP_SPARK_DRIVER_MEMORY=8g` and 64 shuffle partitions (PROGRESS phase 11, which quotes 214 s; that run left no raw output file, so phase 12 re-measures it). The Spark dependency costs:
  - a JRE and a 1.96 GB `pipeline` image ([phase7-demo.txt](results/phase7-demo.txt));
  - 82 fixable HIGH/CRITICAL findings in the jars bundled in the PySpark wheel, reported but not gated ([phase7-trivy.txt](results/phase7-trivy.txt), D51);
  - a JDK in CI and for every developer.
- **Options:**
  - (a) keep PySpark;
  - (b) move to PySpark 4 (fewer old jars, but still a JVM);
  - (c) DuckDB over the same Parquet, as plain `.sql` files;
  - (d) pandas/polars in Python.
- **Decision:** (c), for these reasons:
  - The data is single-node sized by a wide margin. DuckDB reads hive-partitioned Parquet directly, prunes `date=` partitions, spills to disk past its memory limit, and runs in-process with no JVM.
  - SQL files can be read on their own, so each stage is reviewable as written.
  - Option (d) would put the row-level logic back into imperative code and gains nothing over (c).
  - DuckDB is pinned to an exact version in the main dependencies.
- **Consequence:**
  - Both engines exist through phase 13, so parity can be tested field by field (PLAN_V2 phase 12). PySpark is removed only in phase 14, after the "before" numbers are saved.
  - A data set that outgrows one machine would need a distributed engine again. The `.sql` stages are standard enough to port to Spark SQL or a warehouse, but that port is not tested.
  - The phase 12 benchmark, not this entry, decides whether DuckDB is actually faster here. This entry claims only that one node is enough.

## D71. SQL does the row work and closed-form arithmetic; Python does distribution functions (phase 12 plan)

- **Context:** a scorecard needs two kinds of computation.
  - **Arithmetic on sums:** means, variances, Welch SE and degrees of freedom, delta-method variances for ratio metrics and relative lifts, test statistics, the SRM χ² statistic.
  - **Distribution functions:** t and normal quantiles for CIs, t/normal CDFs for p-values, and the χ² survival function for SRM.

  DuckDB has no t, normal or χ² CDF or quantile functions.
- **Options:**
  - (a) everything after the sums in Python (the v1 split);
  - (b) everything in SQL, with approximations written in SQL (e.g. a series for the incomplete beta function);
  - (c) SQL up to the test statistic and its degrees of freedom; scipy for the distribution functions.
- **Decision:** (c).
  - The SQL scorecard emits means, effects, SEs, Welch df, the statistic, and the SRM χ² with its df.
  - A small Python step turns them into p-values and CIs with scipy: t quantile for Welch, normal for the delta method, χ² survival for SRM.
  - CUPED, mSPRT and BH stay in `analysis/stats` and run on the SQL sums. They need iterative or multi-look logic that would be unreadable in SQL, and they are already validated (D73).
- **Consequence:**
  - A hand-written CDF approximation in SQL would be one more numerical routine to validate, with its own accuracy limits in the tails. Option (c) keeps scipy as the only source of distribution functions, the same one the reference library and the tests use.
  - Variances in SQL must follow `analysis/stats/moments.py`, including its precision guard against catastrophic cancellation, or parity with the reference fails on near-constant metrics (PLAN_V2 open question 3).
  - `analysis/stats` becomes the test oracle for the core scorecard rather than its production path.

## D72. Airflow replaces Dagster, porting each feature (phase 13 plan)

- **Context:** the job descriptions this portfolio targets name Apache Airflow, not Dagster. The orchestration logic itself is mostly plain Python already (`quality.py`, `trust.py`, `fingerprint.py`, `registry.py`, `alerts.py`); the Dagster-specific parts are the asset graph, partitions, the sensor and the check API.
- **Options:**
  - (a) keep Dagster;
  - (b) Airflow 3.x with the logic in a framework-free package and thin DAGs;
  - (c) Airflow with the logic written directly in operators.
- **Decision:** (b). Pipeline steps go into `pipeline/`, with no Airflow imports; `airflow/dags/` only wires tasks. Airflow is pinned, runs from its own image built on the official `apache/airflow` image (D75), and uses LocalExecutor with its own `airflow` database. Each Dagster feature maps as follows:

  | Dagster today | Airflow 3.x in v2 |
  |---|---|
  | Daily UTC partitions, `daily_analysis_schedule` at 02:00 for the closed day | Daily DAG at a fixed UTC time, `catchup=True`, start date from config. The run date comes from the data interval; phase 13 documents exactly which UTC day a run analyses. |
  | Assets `exposure_table → unit_metrics → suffstats → experiment_results → srm_checks / guardrail_checks` | One task per `pipeline/` step, same order |
  | In-process executor, one run at a time (`deploy/dagster.yaml`, D39) | `max_active_runs=1` (results are cumulative per date), LocalExecutor |
  | Blocking asset checks (`blocking=True`: freshness, schema) | The task raises; downstream tasks don't run |
  | WARN checks (volume, duplicates, SRM, guardrail) | Tasks after the load, with trigger rules so a warning failure doesn't mark the results bad. SRM still sets `results.trust_status`. |
  | `inputs.json` fingerprint per partition, `late_data_sensor` with settle time (D34) | Fingerprints in Postgres `pipeline_runs` (migration 0006). A second DAG every 30 min re-runs a changed date and every later analysed date. |
  | `make backfill START END` with cascade | `make backfill` over the Airflow 3 backfill CLI of the pinned version, plus the same cascade |
  | `alert_on_run_failure` + check failures → webhook | Task failure callbacks + warning tasks → the same webhook payloads |
  | Dagster metadata for durations and row counts (D35) | Task logs plus `pipeline_runs` rows; Prometheus exposure is decided in phase 16 |

- **Consequence:**
  - The same behaviour is re-tested on Airflow: unit tests on `pipeline/` without Airflow, a DagBag import test, and a `dag.test()` integration test with a late file.
  - Dagster's per-partition asset UI and metadata plots are lost. Airflow shows task runs, not assets.
  - The fingerprint moves from a file beside the outputs to a table, which the results API can then serve (phase 15).
  - Airflow's dependency tree is large and constraint-pinned, which is why it gets its own image instead of sharing the analysis lockfile (D75).

## D73. CUPED and mSPRT are kept as "advanced" columns, not deleted (v2 plan)

- **Context:** the first v2 outline said to skip CUPED and mSPRT to save time. Both are already built and validated:
  - CUPED: −43.8% variance on sessions, and 84,177 vs 149,848 users for 80% power ([n80.json](results/validation/n80.json));
  - mSPRT: A/A false-positive rate 0.004 under 28 daily looks, vs 0.173 naive ([peeking.json](results/validation/peeking.json)).

  Both need only the sufficient statistics the SQL engine produces: Σx, Σx², Σxy and per-look sums.
- **Options:**
  - (a) delete both and the code that feeds them;
  - (b) keep both on the headline scorecard, as v1 does;
  - (c) keep both, computed by the existing numpy code from the SQL sums, and show them in an "Advanced" section.
- **Decision:** (c). The headline scorecard is per-variant metrics, CIs and the SRM gate. CUPED-adjusted estimates and always-valid p-values move out of the critical path.
- **Consequence:**
  - Keeping them costs little: no Spark, the same sums, and existing tests.
  - The measured numbers stay reproducible by `make validate`.
  - The D32 caveat still applies: the mSPRT at the default τ has low power, so the dashboard must not present "not significant by mSPRT" as evidence of no effect.
  - The pre-period sums stay in the SQL `unit_metrics` and `suffstats` stages, and so does the D62 "CUPED not applicable" logic.

## D74. Tiered tolerances for SQL vs Spark parity (phase 12 plan)

- **Context:** phase 12 must show that the DuckDB engine and the Spark path produce the same results. Floating-point sums depend on summation order, and the engines don't share one.
  - v1 already measured Spark against itself: reading a stage back from Parquet changed results by up to 9.5e-15 relative in suffstats and 5.4e-10 in p-values (D33, [phase5-pipeline](results/phase5-pipeline/)).
  - Errors grow through the chain sums → variances → statistics → p-values. A tiny p-value's relative error is roughly t² times the statistic's relative error.
- **Options:**
  - (a) one tolerance of 1e-9 relative (or 1e-12 absolute) for every float;
  - (b) tiers by how far a value is from the raw sums;
  - (c) compare only rounded, displayed values.
- **Decision:** (b).
  - Integers match exactly.
  - Sufficient statistics and means: 1e-9 relative.
  - Everything derived (effects, SEs, CIs, Welch df, test statistics, p-values, SRM, CUPED, mSPRT, BH): 1e-7 relative, or 1e-12 absolute near zero.
  - Variances in SQL follow `analysis/stats/moments.py`, including its precision guard, so a disagreement is never hidden by the looser tier.
- **Consequence:**
  - (a) would likely fail on small p-values for reasons that aren't bugs, given D33's 5.4e-10.
  - (c) would hide real differences.
  - 1e-7 still catches any formula error, which shows up at 1e-3 or worse.
  - The phase 12 report lists the largest observed difference per column, so the actual margin is visible, not just "passed". If the observed differences sit far below the tiers, a later phase can tighten them.

## D75. Airflow runs from its own image built on the official image (phase 13 plan)

- **Context:**
  - Airflow must be installed against its constraints file for the pinned version and Python.
  - uv applies constraints to a whole project, not to one dependency group. An `airflow` group in the root `pyproject.toml` would therefore pin numpy, scipy and others for the analysis environment as well.
  - Airflow's dependency tree is large.
- **Options:**
  - (a) a uv dependency group in the root project;
  - (b) a separate uv project for Airflow;
  - (c) an image `FROM` the official `apache/airflow:<version>-python<x.y>` image, with this repo's `pipeline/` and `analysis/` packages installed on top.
- **Decision:** (c). The official image already has Airflow installed with its constraints. On top go the repo's own packages and the runtime dependencies they need (duckdb, numpy, scipy, xxhash), installed under the same constraints.
- **Consequence:**
  - The analysis lockfile stays free of Airflow.
  - `pipeline/` has no Airflow imports, so its unit tests run in the normal `uv` environment.
  - The DagBag import test and `dag.test()` integration test run inside the Airflow image (a `make` target), not on the host.
  - If Airflow's constraints pin a numpy or scipy version different from `uv.lock`, the analysis inside the Airflow image runs on different library versions than the tests do. Phase 13 records both version sets, and the parity fixtures run inside the image too.
  - **Phase 13 outcome:** the constraints for Airflow 3.4.1 / Python 3.12 pin the same duckdb 2.0.1, numpy 2.5.5 and scipy 1.18.1 as `uv.lock`, and xxhash 4.1.0 and pytest 9.2.0 are installed at the lockfile's versions. Only the Python patch release differs: 3.12.16 in the image, 3.12.13 in uv ([airflow-versions.txt](results/v2/airflow-versions.txt)). The Spark parity fixtures were not run in the image, because it has no Spark. Two checks cover it instead: the identical versions, and `pipeline compare` in `make pipeline-demo`, which runs the analysis CLI in the image and compares its output bytes with the DAG's.
- **Phase 14 update:** the image is now built on the official **slim** image (`apache/airflow:slim-3.4.1-python3.12`: Airflow core and the standard provider, without the ~90 providers of the full image). It is 1.85 GB instead of 3.56 GB, and Trivy finds one HIGH instead of seven (D51; [after/airflow-base.txt](results/v2/after/airflow-base.txt)). The slim image lacks the Postgres drivers, so `psycopg2-binary` and `asyncpg` are installed under the same constraints. Airflow 3 opens both a sync and an async engine on its metadata database. The first k3d run without `asyncpg` crash-looped every Airflow pod, so `test_postgres_metadata_drivers` in `make test-airflow` now creates both engines.

## D76. SQL engine: change-day rows instead of a unit × day grid; compensated sums; only the metrics needed (phase 12)

- **Context:** the Spark job builds one row per unit and as-of day (a "grid"), takes a running sum per unit, then aggregates every day. On full Criteo that is about 14M units × the experiment's days. In SQL the same grid would need a window over hundreds of millions of rows. Two further points:
  - The Spark job emits suffstats for all 14 catalogue metrics, even those an experiment doesn't use.
  - DuckDB sums floats in parallel, so a naive `sum` can differ in its last bits between runs. Phase 13 requires re-runs to be byte-identical.
- **Options:**
  - (a) port the grid as is;
  - (b) store a unit only on the days its cumulative value changes, and sum the *changes*;
  - for summation: plain `sum`; `fsum` (compensated); or one thread.
- **Decision:**
  - **(b)** in [`analysis/sql/03_unit_metrics.sql`](../analysis/sql/03_unit_metrics.sql) and [`04_suffstats.sql`](../analysis/sql/04_suffstats.sql).
    - A unit has a row per metric only on its entry day, days with events, and its exit day (when it is seen in a second variant). A unit with no events and no pre-period data for a metric has no rows; it still counts in `n`.
    - Each row's contribution (y, y², b, b², y·b, or 0 once excluded) minus the previous row's is summed per day. The running total over days gives each snapshot's sums.
    - Units enter `n` on their entry day and leave it on their exit day the same way.
  - **Every float sum over units uses `fsum`** (Kahan–Babuška compensated summation). Integer-valued data gives the exact sum, and decimal data (Hillstrom spend) gives the correctly rounded one, independent of thread scheduling.
  - **The SRM χ² sums its few per-variant terms in registry order** (`sum(... ORDER BY variant_ord)`), the order the reference library adds them in. A plain `sum` there made the 3-variant SRM p-value differ in its last bit between runs, about one run in three. The determinism test caught it, and now repeats each run several times.
  - **Suffstats only for the metrics an experiment needs:** its own, plus the mean metric named after each raw input (mSPRT's τ reads their pre-period means, `analysis.results._pre_scale`). The Spark job's extra rows for unused metrics were never read.
- **Consequence:**
  - **Cost:** the work is O(events + units) instead of O(units × days). Runtime: [analysis-bench.txt](results/v2/analysis-bench.txt).
  - **Parity:** results equal the Spark path within 1.7e-12 relative on every case, and are bit-identical on integer-valued datasets ([parity.txt](results/v2/parity.txt)). The SQL sums are slightly more exact: Hillstrom's Σ pre-period spend is 5174105.18 in SQL vs 5174105.179999986 in Spark.
  - **Determinism:**
    - Re-runs with 1 thread and with all 24 give identical rows (`test_sql_engine_is_deterministic`).
    - Kafka-mode and direct-mode Parquet, which split the same events into different files, give bit-identical SQL results on all three datasets: 3,744/3,744 floats ([kafka_vs_direct_*.txt](results/v2/datasets/)).
    - Compensated summation is not formally order-independent in every case. The tests show it here; they do not prove it.
  - **Differences from Spark's outputs:**
    - `suffstats.parquet` from the SQL engine has fewer rows (needed metrics only).
    - The stage tables (`unit_metrics`) have a different shape from Spark's grid. Phase 13 must store the SQL shape when it persists stages.
  - **Readability:** the delta step is less obvious than a grid. Its header comment says why, and `test_sql_stages.py` checks every stage by hand.

## D77. How the SQL engine is run: file lists, parameters, DuckDB threads and memory (phase 12)

- **Context:**
  - DuckDB's `read_parquet` fails on an empty file list or a glob that matches nothing, and an empty day is a valid input.
  - Prepared parameters work in `SELECT` and `CREATE TABLE AS` statements, but not in `CREATE VIEW`.
  - The engine must never build SQL from inputs with string formatting.
  - The machine has 24 threads and 15 GB, and full Criteo must fit.
- **Decision:**
  - **File list:**
    - The runner ([`analysis/sqlengine.py`](../analysis/sqlengine.py)) lists `<data>/<topic>/date=D/hour=H/*.parquet` for D in the read range, the same files the Dagster fingerprint covers. `late/` and `*.tmp` can't match.
    - It passes the list as a bound parameter, and the SQL still filters `date BETWEEN $lo AND $hi`.
    - A statement that reads an empty list is skipped, so the table stays empty. This rule is documented in `01_events.sql`.
  - **Parameters and inputs:**
    - Every stage is `CREATE OR REPLACE TABLE`, so it can take bound parameters.
    - The registry and metric catalogue are loaded with `executemany` into stage 0 tables. `analysis/metrics.py` stays the single source of metric definitions.
  - **DuckDB settings:**
    - `threads` defaults to all cores and `memory_limit` to DuckDB's default (80% of RAM).
    - `ABP_DUCKDB_THREADS`, `ABP_DUCKDB_MEMORY_LIMIT` and `ABP_DUCKDB_TEMP` (the spill directory) override them.
    - `preserve_insertion_order = false` lets DuckDB stream without keeping row order; the runner sorts its outputs explicitly.
  - **Outputs:**
    - Each Parquet output is a directory holding one `part-00000.parquet`, written through DuckDB's Python API and swapped into place with `analysis.store.swap_into_place`.
    - The paths are the Spark path's, and Spark reads the directory unchanged.
    - `datasets check/compare/summary` now read results with DuckDB instead of starting a Spark session.
  - **PySpark import:** `analysis/store.py` imports PySpark only inside the Spark writers, so the SQL path runs without importing PySpark.
- **Consequence:**
  - The SQL engine has no JVM and needs nothing from PySpark. On full Criteo it peaks at 7.7 GiB with the default limit, because DuckDB uses the memory it is given. With `ABP_DUCKDB_MEMORY_LIMIT=2GB` it spills to disk and finishes in a median 19.1 s at a 2.25 GiB peak ([analysis-bench-memlimit.txt](results/v2/analysis-bench-memlimit.txt)); Spark needed an 8 GB driver and peaked at 10.5 GiB. Phase 14 sizes the pod with a memory limit.
  - The empty-list rule is the only place the runner changes which SQL runs, and `test_empty_input` covers it.

## D78. How the Airflow DAGs run the pipeline (phase 13)

- **Context:** D72 maps each Dagster feature onto Airflow 3. Building it raised questions D72 left open: which UTC day a run analyses, how a re-run of a day that already has a scheduled run is started, how warning checks show up without marking results bad, and how Airflow's concurrency rules interact with results that are cumulative per day.
- **Decisions:**
  - **Schedule and run date.** `CronTriggerTimetable("0 2 * * *", timezone="UTC")` with no data interval. The run that fires at D+1 02:00 has run_after = logical date = D+1 02:00 and analyses day D = logical date − 1 day. The two hours after midnight are the sink's settle time, as in the Dagster schedule (D34). Scheduled runs, `airflow backfill create`, manual runs and `dag.test(logical_date=fire_time(D))` all get the same logical date. `conf["run_date"]` overrides it, and a logical date that isn't 02:00 UTC is refused, not guessed.
    - **First tried:** a 26 h data interval [D 00:00, D+1 02:00), with D = the interval start. Airflow then sets a scheduled or backfill run's logical date to the interval start, D 00:00, which is before the DAG's start date (D+1 00:00) for the first configured day. Airflow creates no task instances for such a run and marks it successful, so the first day was never analysed. `make pipeline-demo` showed this: the 11-16 run "succeeded" in 0.0 s. Moving the start date back a day would add a run for the day before the first one. With no interval, the logical date is never before the start date, and the DAG test asserts it.
    - **Other alternatives:** a plain `@daily` (logical date = the day, but no settle time).
  - **Steps.** One task per `pipeline/steps.py` function. Each analysis step opens its own DuckDB connection, re-reads only the events its stage needs, and passes the previous stage's tables on as Parquet under the run directory (`stages/`). The outputs are byte-identical to `python -m analysis --engine sql` (`test_steps.py`). One DuckDB session per run would be faster but would hide which stage failed and could not be retried per task.
  - **Warning checks.** Volume, duplicates, SRM and guardrails run after `load`. A failing check raises `WarningCheckFailed`, so the task is red and the alert is sent, and writes a marker file. `finish` runs with `trigger_rule=all_done` and fails the run only if the load did not happen or a check did not run; a red warning task alone leaves the run and the results successful. SRM sets `results.trust_status` whether or not it fails. The alternative, warnings that always succeed and only log, would make them invisible in the UI.
  - **Late data.** `abplatform_late_data` (every 30 minutes, no catchup) compares the fingerprint of each analysed day's inputs with the latest `pipeline_runs` row (migration 0006) and, for each changed day and every later analysed day, starts `abplatform_daily` through `TriggerDagRunOperator` with `logical_date=None`, `conf={"run_date": D, ...}`, run id `late__D__<fingerprint>` and `skip_when_already_exists`. A logical date can't be reused (Airflow keeps one run per DAG and logical date); the run id stands in for Dagster's run key, so the same change is re-run once. Files modified within `ABP_SETTLE_SECONDS` and days with a running row are skipped (D34).
  - **Concurrency.** `max_active_runs=1` does not cover backfill runs in Airflow 3.4, so a backfill run and a scheduled or triggered run can run at once. Results rows for an as-of day are identical whichever run date computed them, so only the Postgres writes can collide; `load` and the SRM trust update take a transaction-level advisory lock (`analysis.store.RESULTS_LOCK`). A test runs 18 concurrent loads of the same rows, which failed 12 of 18 times without the lock.
  - **Compose.** `airflow standalone` (API server, scheduler, DAG processor, triggerer in one container) with the LocalExecutor, metadata in its own database. Fine for one machine; phase 14 decides the Helm layout.
  - **Ports done alongside.** The quality checks (volume, schema, duplicates) and the simulator's legacy-schema drift file are now DuckDB, not Spark, so `pipeline/` needs no JVM. The Dagster code imports the moved modules until phase 14 deletes it.
- **Consequence:**
  - `dag.test()` cannot execute runs queued by another DAG, so the integration test runs the late DAG with `dag.test()` and then each triggered run with `dag.test(run_conf=...)`; the real scheduler path is exercised by `make pipeline-demo`.
  - Runs started by `dag.test()` are recorded with trigger `manual`.
  - Dagster's asset view (materializations per partition, metadata plots) has no Airflow equivalent; `pipeline_runs` (fingerprint, status, per-check result, input files and bytes) is the queryable record.

## D79. Removing PySpark and Dagster (phase 14)

- **Context:** phase 12 and 13 put the DuckDB SQL engine and Airflow beside the v1 engine and orchestrator, and showed parity (D74) and equal bytes (`pipeline compare`). Phase 14 removes the v1 path. Three questions were open: what keeps the SQL engine pinned once Spark is gone; what the fast path (validation §6) compares with; and what the Helm chart runs instead of Dagster.
- **Options:**
  - **Reference.** (a) Keep the Spark-vs-SQL parity tests behind an optional extra. (b) Freeze Spark's output for every parity case as golden files and compare the SQL engine with them. (c) Rely on the fast path and the stats library only.
  - **Helm.** (a) The official Airflow chart as a subchart. (b) Three Deployments in this chart.
- **Decision:**
  - **Reference: (b).** Before deleting `analysis/jobs/`, the v1 engine wrote its suffstats and results for the seven parity cases (two tiny as-of dates, a simulated experiment with and without an outage, and the three dataset fixtures) to `testdata/golden/analysis/*.json.gz` (112 KB). `analysis/tests/test_sql_golden.py` runs the SQL engine on the same inputs and compares with `parity.compare` under the D74 tiers. The golden suffstats keep only the keys the SQL engine emits (D76), plus a list of the (experiment, variant, date) cells, so a cell that goes missing fails the test. (a) would keep a JRE in CI for one test. (c) would leave the SQL engine checked only against code it shares SQL semantics with.
  - **Fast path (validation §6, `test_fastpath`).** It is compared with the SQL engine now. The fast path computes every metric and the SQL engine only the ones an experiment needs (D76), so the fast rows are filtered to the SQL keys first. Missing keys still fail.
  - **Helm: (b).** A scheduler (LocalExecutor, `/health` on 8974), an API server (`/api/v2/monitor/health`; the execution API that task processes call), and a DAG processor (`airflow jobs check`). There is no triggerer, because no task defers. Each is non-root (uid 50000, gid 0), with a read-only root filesystem, `AIRFLOW_HOME` on an emptyDir, and the shared data volume. Its metadata is in database `airflow` on the chart's Postgres. The setup Job creates and migrates it after the platform migrations, and the pods wait with `airflow db check-migrations`. A generated Secret holds the JWT and API keys, kept across upgrades with `lookup`. (a) would bring a second Postgres, Redis and StatsD defaults to turn off, and a chart larger than this whole one.
  - **Results root on k3d:** `/data/pipeline`, not `/data/runs/pipeline`. The latter was created by the v1 Dagster pods (uid 65532) and is not writable by Airflow's uid 50000. The old directories stay on the volume until it is recreated.
- **Consequence:**
  - `pyproject.toml` lost dagster, dagster-webserver and pyspark, and `uv.lock` went from 101 packages to 43 ([after/deps.txt](results/v2/after/deps.txt)). CI no longer installs a JDK. The pipeline image fell from 2.1 GB to 997 MB, and every image is gated on libraries (D51).
  - The golden files are frozen v1 output. An intended change to the SQL output (a new column, a fixed bug) has to regenerate them deliberately, which needs the v1 engine from git history, or a reviewed edit of the JSON. That is the cost of not keeping Spark.
  - Numbers measured with Spark in earlier phases (validation §6, the phase 11 dataset checks, the phase 7 demo) stay in their files, labelled v1 where the docs quote them. Measured before and after numbers are in [before-after.md](results/v2/before-after.md).

## D80. Metric direction, run provenance and the v2 scorecard (phase 15)

- **Context:** the v1 scorecard coloured a lift by its sign, because the data model had no "which way is good". Guardrails had a separate `harmful` field. The v2 plan makes CUPED and mSPRT "advanced" (D73), and asks the dashboard to say how its numbers were computed.
- **Options:**
  - **Direction:** (a) add `direction` next to `harmful`; (b) replace `harmful` with `direction` and derive the guardrail's harmful side from it.
  - **Catalogue in Postgres:** (a) seed rows in the migration; (b) the migration creates the table and every results load upserts it from `analysis/metrics.py`.
  - **Provenance:** (a) look up the run by `computed_at` in `pipeline_runs`; (b) stamp each results row with the engine, DuckDB version, a hash of `analysis/sql/*.sql`, the run date and the input fingerprint.
  - **Main table:** (a) keep the CUPED toggle; (b) raw estimates only, CUPED in a collapsed section.
- **Decision:** (b) in each case.
  - `direction` is one of `higher_is_better | lower_is_better | neutral`, and `metrics.harmful(m)` derives the guardrail side. A neutral metric cannot be a guardrail (spec validation).
  - The catalogue upsert runs in the same transaction as the results load, so the rows and the directions the API joins to them never disagree, and no SQL file repeats the catalogue.
  - `(run_date, input_fingerprint)` identifies the `pipeline_runs` row that wrote a results row. The CLI loads leave the fingerprint NULL, and rows loaded before migration 0007 have no provenance; the API says so (null) rather than guessing.
  - The API adds `metric_direction`, `verdict` (good, bad, changed, inconclusive) and the provenance fields. It renames nothing: `effect.direction` keeps its v1 meaning (the CI's sign).
  - The scorecard leads with the raw estimate, because that is what the SQL engine computes in closed form and the reference library checks. The decision basis (CUPED where it applies) still drives the guardrail verdict and BH, and is shown under Advanced.
- **Consequence:**
  - A lift is green when it is good, so a latency drop is green and a CTR drop is red. Neutral metrics (pricing's fare per trip, phase 17) show "changed" in blue.
  - The main table and the guardrail badge can disagree in colour when the raw CI includes 0 but the CUPED one does not. The badge is the decision; the table is the raw estimate.
  - `make dashboard-e2e` compares every number on the scorecard of the three real datasets with the `results` table read by `psql` ([v2/dashboard-e2e.txt](results/v2/dashboard-e2e.txt)).


## D81. Monitoring: kube-prometheus-stack beside the chart, alerts only on scraped metrics (phase 16)

- **Context:** phase 7 left `/metrics` endpoints with scrape annotations, but no Prometheus, no alerts and no dashboards (D50). The v2 plan asks for monitoring on k3d with tested alerts and runbooks, without made-up panels.
- **Options:**
  - **Install:** (a) kube-prometheus-stack as a subchart of `abplatform`; (b) its own pinned install (`deploy/monitoring/`), with the app chart shipping only PodMonitors, a PrometheusRule and a dashboard ConfigMap behind flags.
  - **Consumer lag:** (a) the sink's own `abp_sink_consumer_lag` gauge; (b) the broker's view, high watermark minus the group's committed offset, from Redpanda's `/public_metrics`.
  - **Pipeline health:** (a) Airflow metrics (StatsD → exporter, or OpenTelemetry → collector); (b) the `pipeline_runs` table, exported by the results API.
  - **Alert set:** (a) every alert in the original plan; (b) only the ones whose metric is scraped in the cluster.
- **Decision:** (b) in each case.
  - The app chart stays installable without the Prometheus Operator CRDs: all three flags are off by default.
  - The broker keeps counting when the sink is down, and a dead sink exports no gauge, so (a) would go silent exactly when the alert matters.
  - Airflow 3.4 has no Prometheus endpoint, and a StatsD exporter or OTel collector is one more component. `pipeline_runs` is already the record of each run (written by the DAG's `finish` task), and the results API already has the database pool. Its gauges are computed by one query per scrape, with a 5 s timeout. A failed query makes the scrape fail rather than return stale numbers.
  - Four alerts: sink lag growing, dead letters, results stale (> 26 h, running experiments only), newest pipeline run failed. Dropped: SDK dropped exposures (the SDK isn't in the cluster), config push errors (no metric, D50), guardrail job checkpointing (not in the chart).
  - Alertmanager posts to the repo's webhook stub (`pipeline/webhook.py`) in-cluster, so alert payloads can be saved as evidence.
- **Consequence:**
  - `make rules-check` (promtool, in CI) tests every alert's firing and non-firing cases against synthetic series.
  - The freshness SLO's 06:00 deadline has no direct alert: a run that never starts is only caught 26 h later by `ResultsStale` (DESIGN §18). Closing that gap needs Airflow scheduler metrics.
  - Config propagation p99 is still only measured offline (`make bench`).
  - `make k3d-demo` narrows the DAG's window (`airflow.pipelineStart`/`pipelineEnd`) while it runs, because Airflow 3.4 schedules no tasks of a paused DAG and unpausing a catchup DAG creates a run for every day since the start date.

## D82. Public module path, the pricing kit, and `metrics` in the admin API (phase 17)

- **Context:** the Go modules were declared as `abplatform/...` (D10), so nothing outside `go.work` could import the SDK. The v2 plan adds a pricing integration kit: an external service that uses the SDK and the platform's analysis.
- **Options:**
  - **Module path:** (a) keep local paths and vendor the SDK into consumers; (b) `github.com/yluoc/experimentation_platform/<dir>` for every module, with the SDK at `…/sdk/go`.
  - **Where the example lives:** (a) a module in `go.work`; (b) its own module outside `go.work`, with `replace` to the checkout.
  - **Metric list:** (a) pricing metrics in the default set; (b) the admin API's experiment gets the `metrics` column that imported datasets already use (migration 0005).
  - **The sim's truth:** (a) a price-elasticity demand curve, with the true effects from simulation; (b) the conversion effect fixed (−2 pp) and independent of the fare, so every true effect has a closed form.
- **Decision:** (b) in each case.
  - Releases are tagged `proto/vX.Y.Z` and `sdk/go/vX.Y.Z` (`sdk/go/README.md`). No tags exist yet.
  - The example is built with `GOWORK=off`, so it resolves the SDK the way a consumer does. `TestOutsideModuleImport` does the same from a throwaway module.
  - `metrics` must include the primary metric and the guardrails, checked after defaults. It is frozen once the experiment starts, like the guardrails.
  - The demo runs in real time (today, UTC), because the SDK's Kafka records carry the wall clock. Past simulated timestamps would land in `late/`. The 200-seed calibration runs offline: event lines with simulated time, then `replay -mode parquet`.
- **Consequence:**
  - The module rename changed no runtime code. `make bench` is unchanged within noise on one core ([v2/module-path/benchcmp.txt](results/v2/module-path/benchcmp.txt)).
  - The first calibration used `rand.NewPCG(seed, i)` per rider. Consecutive seeds gave correlated streams, so the 200 runs were not independent and looked over-covered. Rider streams are now seeded through SplitMix64 (`RiderRNG`), and the first run is kept, marked superseded.
