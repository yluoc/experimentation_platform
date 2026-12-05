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

