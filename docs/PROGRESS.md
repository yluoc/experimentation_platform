# Progress

## Phase 0: design and scaffold (done)

- `docs/DESIGN.md`, `docs/DECISIONS.md` D1–D11, protos and generated Go code, Postgres DDL (`assignment/migrations/0001_init.sql`), docker compose stack (Postgres 16.16, Redpanda v26.3.1, Console v3.15.0), Go workspace, uv project, Makefile, CI.
- CI passed on the phase 0 push (GitHub Actions run 47032870290).

## Phase 1: assignment service and Go SDK (done)

### What's done
- **Evaluator** `sdk/go/eval` (pure, no I/O): bucketing per DESIGN.md §4, layers, holdouts, targeting (EQ/NEQ/IN/NOT_IN, numeric, semver with pre-release precedence, AND/OR groups), and `Compile` validation of every snapshot. `GetVariant` makes **0 allocations** (pinned by `TestGetVariantZeroAlloc`).
- **Golden vectors** `testdata/bucketing_vectors.json`: 1,000 bucketing cases and 400 full-evaluation cases from an independent Python implementation (`testdata/gen_vectors.py`, `xxhash` package). Go matches every one. `make vectors-check` proves the file is reproducible.
- **Assignment service** `assignment/`:
  - `store`: Postgres via pgx. Every mutation is one transaction under the `config_versions` lock; publishes write an immutable snapshot (checked with the SDK compiler first), an audit row, and `pg_notify`.
  - `ramp`: the safe-change rule. Only adding buckets is allowed while running; everything else is a 409 with the reason.
  - `admin`: JSON API (CRUD for layers, experiments, variants, targeting, holdouts; start/stop/ramp; latest config; audit log).
  - `configstream`: gRPC `WatchConfig` with an in-memory hub, woken by LISTEN/NOTIFY plus a 30 s resync.
  - `cmd/assignment`: the binary.
- **SDK client** `sdk/go/client`: `atomic.Pointer` snapshot, full-jitter reconnect backoff, last-known-good on disconnect, defaults (and no exposures) on cold start, rejected snapshots kept out.
- **Exposure logger** `sdk/go/exposure`: dedupe LRU keyed on (unit, experiment, variant), bounded queue, drop-with-counter, batching; Prometheus counters `abp_sdk_exposures_{emitted,dropped,deduped,failed}_total`. Kafka producer `sdk/go/kafkasink` (franz-go) behind the `exposure.Sink` interface; tests use an in-memory fake.
- **New decisions:** D12–D19 in DECISIONS.md. **New dependency:** `prometheus/client_golang`, approved 2026-12-04 (D15).

### Test results (all pass; seeded / deterministic)
Unit statistics from `go test -v ./sdk/go/eval/` (1M deterministic IDs, α = 0.001):
- Uniformity over 10,000 buckets: χ² = 10165.2, df = 9999, p = 0.1203.
- 20/30/50 variant split: counts [200670 300242 499088], χ² = 4.10, p = 0.1285.
- Independence across layers (2×2): χ² = 0.799, p = 0.3714.
- Mutual exclusion: 200k units, three experiments in one layer, no unit in more than one.
- Ramp stickiness property test (`assignment/ramp`): 200 random sequences, 3,047 changes accepted and 1,953 rejected. The validator matched an independent oracle on every proposal, and no unit ever changed variant or left.
- Integration (`make test-integration`, real Postgres + Redpanda): publish → SDK, ramp keeps every unit's variant, unsafe ramp/split changes return 409 and publish nothing, concurrent publishes give gap-free versions, the SDK keeps serving after the service is killed, and Kafka produce/consume round-trips.

### Benchmarks
Raw output: [`docs/results/phase1-bench.txt`](results/phase1-bench.txt), from `make bench` on an AMD Ryzen 9 7845HX (12 cores / 24 threads), Go 1.27.4, Linux 6.6 (WSL2). Medians of 5 runs:

| Benchmark | Result |
|---|---|
| `GetVariant`, 1 / 10 / 100 running experiments | 53.8 / 50.7 / 54.1 ns/op, 0 allocs/op |
| `EvaluateAll` (every layer), 1 / 10 / 100 experiments | 42.1 / 103.1 / 1009 ns/op, 0 allocs/op |
| Parallel `GetVariant` (100 experiments), evals/s per core | 20.3M (1 goroutine), 15.0M (4), 9.1M (12), 5.7M (24 = all hyperthreads) |
| Aggregate parallel throughput, 24 goroutines | 7.26 ns/op ⇒ ≈138M evals/s for the whole machine |
| `client.GetVariant` incl. exposure dedupe hit | 117.0 ns/op, 0 allocs/op |
| Config propagation, admin POST → SDK installed, 100 publishes | p50 13.99 ms, p90 15.01 ms, p99 15.77 ms, max 24.52 ms |

Notes on the numbers:
- `GetVariant` cost is flat in the number of experiments, because lookup is a map access plus a 10,000-entry owner table. `EvaluateAll` grows with the number of *layers* (10 experiments per layer here).
- Per-core throughput falls as goroutines are added. **The cause hasn't been investigated.** Likely contributors are laptop turbo clocks dropping under all-core load and SMT siblings sharing cores above 12. Don't quote the 1-goroutine figure as "per core under load".
- The ~14 ms propagation time hasn't been broken down (HTTP + Postgres commit vs NOTIFY → listener → gRPC). Postgres runs in Docker on WSL2 with default `synchronous_commit`.
- The bench file's header says `commit: 58781ed-dirty`: it was produced from the uncommitted phase 1 tree on top of the phase 0 commit.

### How to run it
```bash
export PATH=$HOME/.local/opt/go/bin:$HOME/go/bin:$PATH
make up && make migrate
make test               # unit tests (integration tests skip)
make test-integration   # + Postgres/Redpanda tests (needs make up)
make bench              # rewrites docs/results/phase1-bench.txt (needs make up)
make vectors-check      # golden vectors reproducible
make run-assignment     # admin http://localhost:8090, gRPC localhost:9090

# try it
curl -s -XPOST localhost:8090/layers -d '{"key":"home"}'
curl -s -XPOST localhost:8090/experiments -H 'X-Actor: me' -d '{"key":"checkout","layer_id":1,"owner":"me",
  "variants":[{"key":"control","is_control":true,"split":{"start":0,"end":5000}},
              {"key":"treatment","split":{"start":5000,"end":10000},"payload":{"color":"green"}}],
  "allocation":[{"start":0,"end":1000}]}'
curl -s -XPOST localhost:8090/experiments/1/start
curl -s -XPOST localhost:8090/experiments/1/ramp -d '{"allocation":[{"start":0,"end":5000}]}'
curl -s -XPOST localhost:8090/experiments/1/ramp -d '{"allocation":[{"start":0,"end":100}]}'   # 409
```

### What's left / known issues
- CI now has an `integration` job (`make up`, `make migrate`, `make test-integration`). It hasn't run yet; it runs on the next push.
- If the database is reset to a lower version than an SDK holds, that SDK waits for a version higher than its own and won't pick up the reset config until then. Restart SDKs after a database reset.
- There's a race between `exposure.Logger.Close` and a concurrent `Log`: an event enqueued after the final drain is neither sent nor counted. It only matters during shutdown.
- `cmd/assignment` has no tests of its own (wiring only); the e2e tests run the same wiring in-process.
- The admin API has no auth (non-goal); callers set `X-Actor`.

## Phase 2: event pipeline and simulator (done)

### What's done
- **Topics** (`make topics`, `deploy/topics.sh`): `exposures.v1` and `metrics.v1` (6 partitions, keyed by `unit_id`) and `deadletter.v1`, all with `retention.ms=-1` (D20).
- **Sink** `sink/` (Go, franz-go consumer group, parquet-go):
  - Buffers per partition by (late, event date, event hour) and flushes on 200k rows, ~32 MiB or 30 s.
  - Writes `topic-partition-start-end.parquet` via tmp → fsync → rename → dir fsync, and commits only after the rename.
  - Lateness (48h) and clock skew (1h) are judged against the record timestamp, so placement is deterministic. After a crash it replays to the same cut and rewrites the same files (D20).
  - Bad records go to `deadletter.v1`. Prometheus metrics on `:9102`.
  - Packages: `batch` (schema, placement, buffers, atomic writes), `consumer` (loop, recovery, metrics), `datacheck` (scans a data tree). Commands: `cmd/sink`, `cmd/emit` (simulator output), `cmd/pqcheck` (verifies a tree against ground truth), `cmd/pipebench`.
- **Simulator** `simulator/` (Python + numpy):
  - TOML config: users, days, pre-period, layers and experiments, splits, and true effects per (experiment, variant, component), relative or absolute.
  - Lognormal user propensity drives pre-period and in-experiment behavior. Users arrive over both periods.
  - Metrics: sessions, impressions, clicks (CTR), revenue (heavy-tailed, mostly zeros), latency_ms.
  - Exact ground truth from closed-form expectations (D23).
  - Assignment through the real Go evaluator (`sdk/go/cmd/assign`, D21).
  - Fault flags: `--drop-treatment-exposures`, `--duplicate-rate`, `--late-rate`, `--cross-variant-units`.
  - Output to Kafka or directly to Parquet, both through `sink/cmd/emit` (D22).
  - Every run writes `ground_truth.json`, `snapshot.json` and `emit_summary.json`.
- **Dedupe decision (D24):** the sink writes every Kafka record exactly once and does **not** dedupe by `event_id`. Analysis dedupes by `event_id`.
- **New decisions:** D20–D24. **New dependencies:** `numpy` (Python runtime; in the stack), `parquet-go` v0.33.0 (in the stack). No Python Kafka, protobuf or pyarrow packages.

### Test results (all pass)
- **Crash/restart** (`make test-integration`, real Redpanda, `-race`):
  - Failpoints at before-rename (mid-flush: some files of the flush renamed, one only `.tmp`), after-rename (all renamed, uncommitted) and after-commit, each followed by a restart. Every produced (partition, offset) appears exactly once; no `.tmp`, duplicate or misplaced rows. The after-rename case forced a replay, and no file from the crashed run was replaced by a differently named one.
  - `TestSIGKILLMidStream` builds the real binary, SIGKILLs it after 20 files, and restarts it. The recorded run replayed 2 uncommitted files to the same cut, and the final tree held all 60,000 records exactly once.
  - `TestSinkWritesEveryRecordOnce`: late rows land under `late/` and equal the late counter; bad records equal the decode-error counter and arrive in the DLQ with source headers.
- **Simulator** (`uv run pytest`, 20 tests in `simulator/tests/test_simulator.py`):
  - Same seed gives an identical SHA-256 of the full event stream and ground truth; a different seed differs.
  - 15,000 assignments match an independent `xxhash` evaluation. Layers are exclusive, and splits match their weights (chi-square).
  - Effects: 28 (experiment, variant, metric) lifts recovered within 4.5 SE, and every cell's closed-form calibration within 5 SE.
  - Pre/post session correlation > 0.4.
  - Fault counts and rates match their configured values.
  - The direct-Parquet CLI output passes `pqcheck`.
- **`make simulate-e2e`** (90k users, 14 + 14 days, 1% duplicates, 1% late):
  - 3,967,375 events went simulator → Redpanda → sink → Parquet.
  - `pqcheck` OK: rows per topic equal events delivered. Late rows (858 exposures, 19,046 metrics) equal the simulator's late-beyond-window counts and the sink's late counter. Repeated `event_id`s (1,691 and 37,250) equal injected duplicates. Zero repeated offsets, zero misplaced rows, no `.tmp` files.

### Throughput and latency
Raw output: [`docs/results/phase2-pipeline.txt`](results/phase2-pipeline.txt), from `make bench-pipeline` (same machine as phase 1; Redpanda in Docker with `--smp=1 --memory=1G`; ext4 on WSL2).

| Measurement | Result |
|---|---|
| Sink throughput, 2M synthetic events (event times within one hour), 6+6 partitions | 780,851 / 779,354 / 788,999 events/s (3 runs; median 780,851) |
| Producer (franz-go, lz4, acks=all) feeding those runs | ≈1.18M events/s |
| Produce → visible in Parquet, 20k events/s for 30 s, `-max-age 1s` | p50 657 ms, p90 1,117 ms, p99 1,251 ms, max 1,369 ms |
| `make simulate-e2e`: replay of 28 days of history, sink | 3,967,375 rows in 11,897 files, 125.3 s active = 31,667 events/s |
| `make simulate-e2e`: simulator → Kafka (`emit -mode kafka`) | 9.0 s = 440,064 events/s (generation itself 2.0 s) |
| `make simulate` (direct Parquet, no fsync) | 16.6 s = 239,611 events/s, 11,549 files |
| `make simulate SIM_FLAGS=--fsync` (direct, fsync like the sink) | 130.0 s = 30,519 events/s, same 11,549 files |

Notes on the numbers:
- The two sink figures differ by 25× because of **file count, not row count**. A 28-day replay spreads each partition flush over hundreds of event-time hours, so it writes about 12k small files, each fsynced along with its directory. The direct-mode pair shows fsync accounts for 113 s of 130 s on this disk (≈10 ms per file), and the sink's 125 s replay matches that rate. Steady-state streaming, where events are about "now", writes a few files per flush and runs at about 780k events/s. Parallel fsync within a flush is the obvious improvement; it hasn't been tried.
- Latency is dominated by `-max-age` by design (rows wait up to 1 s for their partition's buffer to age, plus the 250 ms poll). It's a tunable trade between freshness and file count, not a pipeline floor.
- Throughput windows run from the first row buffered to the last file renamed (`consumer.Tracker`). They exclude the consumer-group join and the idle wait before the final flush.

### How to run it
```bash
export PATH=$HOME/.local/opt/go/bin:$HOME/go/bin:$PATH
make up && make topics
make test                 # unit tests (+ simulator tests; builds bin/ helpers)
make test-integration     # + Redpanda crash/restart, SIGKILL and DLQ tests
make simulate-e2e         # ~4M events through Kafka into data/e2e, verified against ground truth
make simulate             # fast path: Parquet written directly to data/runs/fast/data, verified
make bench-pipeline       # rewrites docs/results/phase2-pipeline.txt (~6 min)

# simulator directly (both modes; faults are flags)
uv run python -m simulator --config simulator/configs/e2e.toml --mode parquet --out data/runs/x \
    --seed 1 --users 20000 --drop-treatment-exposures 0.02 --duplicate-rate 0.01 \
    --late-rate 0.01 --cross-variant-units 0.001
uv run python -m simulator --config simulator/configs/e2e.toml --mode kafka --out data/runs/y   # sink must be running
bin/pqcheck -data data/runs/x/data -ground-truth data/runs/x/ground_truth.json
make run-sink             # the sink into data/, metrics on :9102
```

### What's left / known issues
- The sink's per-file fsync makes historical replays slow (≈30k events/s here). Fixes: parallel file writes within a flush, or larger buckets for old data. Neither has been tried.
- Recovery walks the topic's whole data tree once per assigned partition. A production sink would keep a manifest.
- If a partition's records up to the forced-cut offset were deleted by retention before a restart, the replay could not reproduce the old cut. With `retention.ms=-1` this can't happen locally.
- `rows_written_total` counts rows again when a replay rewrites a file. It is a work counter, not a count of distinct rows; `pqcheck` is the source of truth.
- The sink's late counter is per processing: after a crash replay it can exceed the number of rows under `late/`. The e2e check runs without crashes.
- Clock-skew placement is unit-tested (`TestPlace`), but the simulator doesn't inject skewed events.
- The simulator runs every experiment over the same window (one start date). Targeting and holdouts aren't simulated, though the evaluator supports them.
- Python's assignment step pipes JSON through the Go CLI: about 1 s per 100k users.

## Phase 3: analysis engine (done)

### What's done
- **Spark layer** (`analysis/jobs/`):
  - Reads the sink's tree: `exposures/` and `metrics/`, `*.parquet` only, never `late/`.
  - Dedupes by `event_id`.
  - Builds the exposure table: first exposure, its variant, and the first exposure in another variant.
  - Sums each metric per unit from first exposure, counting units without events as 0.
  - Takes the pre-period covariate over the 14 days before the start (D9 confirmed), with a no-pre-data indicator.
  - Output: daily cumulative sufficient statistics per (experiment, variant, metric, as-of day).
- **Stats layer** (`analysis/stats/`, pure numpy/scipy; each formula in a docstring with its reference):
  - `compare` (Welch, relative-lift delta method), `ratio` (delta method, plus the naive per-impression variance for comparison).
  - `cuped` (pooled within-variant θ, D25), `srm` (χ², flag at p < 0.001).
  - `msprt` (normal mixture, always-valid p, τ from the pre-period, D26), `multiple` (BH), `guardrail` (PASS/FAIL/INCONCLUSIVE).
- **Results** (`analysis/results.py`): one row per (experiment, variant, metric, as_of_date), with:
  - n, means, absolute and relative effects with CIs, and p-values, raw and CUPED;
  - θ and variance reduction, always-valid p and τ²;
  - BH q-values (secondary metrics only), SRM p and flag, guardrail status, multi-variant and no-pre counts.
  - Written to `results/date=D/{suffstats,results}.parquet` and upserted into Postgres `results` (migration `0002_results.sql`, D27).
- **Inputs and reports:**
  - The experiment registry `experiments.json` (`analysis/spec.py`) is written by the simulator; analysis never reads ground truth.
  - `analysis.report` compares results with `ground_truth.json`.
  - `analysis.checks.delta_vs_bootstrap` produces the ratio-metric comparison.
- New dependencies: pyspark 3.5.10, scipy moved to runtime, and statsmodels as a dev-only reference (D28).

### Test results (all pass)
- `analysis/tests/test_stats.py`, 35 tests. Each function is checked against a reference:
  - **Welch:** p, t, df and CI vs `scipy.stats.ttest_ind`, to 1e-9.
  - **Relative-lift delta method:** a hand-worked example plus numerical differentiation.
  - **Ratio delta method:** equals the linearized variance and the bivariate gradient form, to 1e-9. Within 7% of a 2,000-resample bootstrap SE. A/A coverage > 0.91, while the naive test is < 0.85.
  - **CUPED:** θ and the adjusted difference equal the statsmodels OLS coefficients to 1e-9 (2 and 3 variants); the SE matches OLS-HC2 within 0.2%.
  - **SRM:** vs `scipy.stats.chisquare`.
  - **mSPRT:** Λ vs numerical integration of the mixture (`scipy.integrate.quad`) and vs the ratio of normal densities, to 1e-9.
  - **BH:** vs `statsmodels multipletests`.
  - **Guardrails:** a truth table.
  - **Precision guard:** rejects catastrophic cancellation.
- `test_jobs.py`, 7 tests: Spark on a hand-written dataset written through the sink's own writer. Exact expected sums cover:
  - a unit with events before its exposure;
  - a unit in two variants, excluded from the conflict day on and counted;
  - a unit with no metrics, counted as 0;
  - duplicates counted once;
  - a late event, a `.tmp` file, an event at the stop time and an unregistered experiment, all ignored;
  - pre-period window bounds.
- `test_results.py`, 7 tests: wiring of the stats layer: roles, BH only over secondary metrics, decision basis, always-valid p rebuilt from every look, SRM on analyzed counts, a missing variant.
- `test_e2e.py`, 4 tests: simulator (dups, late events, cross-variant faults) → Parquet → Spark → stats. Every raw and CUPED estimate is within 5 SE of ground truth; the 10% effects are detected; cross-variant units are excluded; CUPED reduces variance by more than 20% on sessions. The Postgres load is idempotent (real Postgres, `make test-integration`).

### Results on simulator output (`make analyze-report` → `docs/results/phase3-analysis.txt`)
Config `simulator/configs/e2e.toml` (90k users, 14-day test, 14-day pre-period), as of 2026-11-29 (last day):
- All 28 raw 95% CIs and all 20 CUPED CIs contain the true effect. |z| ≤ 1.41 for every estimate.
- Example: home_feed `large` (+3% sessions, +15 ms/session latency), n = 28,859 vs 29,940:
  - sessions: true +3.00%; raw +3.59% [+1.31, +5.86]; CUPED +3.50% [+1.77, +5.23]; variance reduction 42.7%;
  - latency per session: true +5.64%; estimate +5.59% [+5.38, +5.81]; guardrail **FAIL** (as injected).
- **CUPED variance reduction:**
  - sessions: 42.7–43.8%;
  - impressions, clicks and latency_ms: 37.7–42.9%;
  - revenue: 0.9–1.0%. Per-user revenue is dominated by rare lognormal purchases that the pre-period does not predict (D9).
- SRM p-values: 0.285, 0.121 and 0.453. No units in two variants (the e2e config injects none; the e2e test does).

### Delta method vs bootstrap (`make delta-bootstrap` → `docs/results/phase3-delta-vs-bootstrap.txt`)
- **SE agreement:** at 500, 2,000 and 10,000 users per arm, the delta-method SE is within 2.3% of the user-level bootstrap SE (B = 2,000; the bootstrap's own Monte Carlo error is ≈1.6%).
- **Coverage of the 95% CI for the CTR difference** (2,000 replications, 2,000 users per arm):

  | Method | Coverage | 95% CI |
  |---|---|---|
  | Delta method | 0.9535 | 0.943–0.962 |
  | Bootstrap percentile (200 replications) | 0.955 | — |
  | Naive per-impression binomial | 0.5685 | — |

  The naive CIs are 0.41× as wide as they should be.

### Runtime
- `make analyze` on the e2e simulator output: 28 days read, 3.77M metric rows, 3 experiments, 14 daily snapshots each.
  - Spark: 25.7–31.0 s on this machine (local[*], 16 shuffle partitions).
  - Stats layer: 0.24 s for 686 results rows.

### How to run it
```bash
export PATH=$HOME/.local/opt/go/bin:$HOME/go/bin:$PATH
make up
make test                  # unit tests incl. Spark job and e2e analysis (Postgres test skipped)
make test-integration      # + Postgres results load
make simulate              # fast simulator output into data/runs/fast (or make simulate-e2e)
make analyze DATE=2026-11-29                 # migrate, Spark + stats, Parquet + Postgres results
make analyze ANALYZE_RUN=data/runs/e2e ANALYZE_DATA=data/e2e DATE=2026-11-29   # the Kafka-path data
make analyze-report        # simulate + analyze + ground-truth table -> docs/results/phase3-analysis.txt
make delta-bootstrap       # -> docs/results/phase3-delta-vs-bootstrap.txt
psql postgres://abp:abp@localhost:5432/abplatform -c "SELECT * FROM results WHERE as_of_date = '2026-11-29' AND NOT is_control"

# directly
uv run python -m analysis --data data/runs/fast/data --registry data/runs/fast/experiments.json \
    --date 2026-11-29 --out data/runs/fast/results [--no-postgres] [--alpha 0.05] [--mde 0.02]
uv run python -m analysis.report --results data/runs/fast/results \
    --ground-truth data/runs/fast/ground_truth.json --date 2026-11-29
```
`data/runs/e2e` was produced before `experiments.json` existed; re-run `make simulate-e2e` to get it.

### What's left / known issues
- No CUPED for ratio metrics (D25). CTR and latency per session use the raw delta method.
- mSPRT validity is approximate for cumulative unit-level sums (D26), and τ is sized for the end of the test. Phase 4 measures both.
- Each run recomputes all snapshots since the start: O(days × units). That's fine at this scale; a long-running experiment would want incremental daily sums.
- Exposures more than 48h late are never analysed. A unit whose only exposure was that late is missing: 0.5% of units in the e2e run, symmetric across arms (D27).
- Read-side partition pruning keeps one extra day before the pre-period. Only events whose clock ran more than a day ahead of ingest could fall outside it.
- `make analyze` writes the compose database's `results` table. There is no per-run isolation beyond the (experiment, variant, metric, as_of_date) key.

## Phase 4: validation suite (done)

### What's done
- **`validation/`** (new package):
  - `sim.py`: one in-memory simulated experiment through the simulator's model, its faults and exact ground truth.
  - `fastpath.py`: a numpy twin of the Spark suffstats job.
  - `suite.py`: the checks, run in parallel with a memory-aware process pool.
  - `stats.py`: Clopper–Pearson rates, mean CIs, sample sizes, SRM power, QQ bands.
  - `plots.py`: matplotlib charts.
  - `e2e.py`: the Kafka-path comparison.
  - `report.py`: `summary.md`, generated from the JSON.
  - CLI: `python -m validation {run,e2e,plots,summary}`.
- **Checks** (DESIGN.md §11):
  1. A/A (2,000 runs × 3 metric types, raw and CUPED).
  2. Coverage, bias and power over 9 cells × 1,000 runs, plus the sample size for 80% power, verified by simulating at that size.
  3. CTR: naive vs delta method.
  4. 28 daily looks: naive vs mSPRT, plus the power cost.
  5. SRM at 0.5/1/2% drops in two modes, with detection vs theory, false alarms, and bias.
  6. Kafka → sink → Spark vs fast path.
- **Simulator:** `faults.drop_mode = "light_users"` (`--drop-mode`), an outcome-dependent exposure loss (D30). The default `uniform` mode is unchanged.
- **Docs:** [VALIDATION.md](VALIDATION.md) with the summary table, the raw outputs in `docs/results/validation/`, and D29–D32.
- **Dependencies:** matplotlib (dev-only, approved; D31).
- **Repo:** the Spark pytest fixture moved to a repo-root `conftest.py`, so `analysis/` and `validation/` tests share it.

### Headline results (`make validate` → `docs/results/validation/summary.md`)
- **A/A false-positive rate,** 2,000 runs: sessions 0.041 / 0.044 (raw / CUPED), revenue 0.053 / 0.054, CTR 0.051. Every 95% CI contains 0.05.
- **Coverage:** raw 0.9497 pooled over 27,000 runs (per cell 0.939–0.960); CUPED 0.9479 over 18,000.
- **CUPED:** variance reduction 43.8% on sessions and 0.9–1.1% on revenue. 80% power for +2% sessions needs 149,848 users raw vs 84,177 with CUPED (44% fewer). Simulated power at those sizes is 0.797 / 0.796.
- **CTR:** delta-method coverage 0.952; the naive per-impression test covers 0.580, with CIs 0.41× as wide.
- **Peeking (28 looks):** naive FPR 0.17–0.29; mSPRT 0.000–0.009. mSPRT power for +5% sessions is 0.17 (τ 2%) / 0.34 (τ 5%) vs 0.74 at a fixed horizon (D32).
- **SRM:** detection matches noncentral-χ² theory in all 6 fault cells (e.g. 2% drop: 0.84–0.87 vs 0.86). False alarms are 0.0007 over 16,300 fault-free runs. A 2% light-user drop biases an A/A sessions lift by +1.18 pp.
- **End to end:** identical counts; max relative difference 9.3e-15 (suffstats) and 3.5e-11 (results).

### Tests (all pass)
- `validation/tests/test_fastpath.py`: Spark and the fast path agree to 1e-12 on sink-written Parquet with duplicates, late events beyond the window, cross-variant units, a 3-variant experiment with unsorted variant keys and a partial last day. The analysis results are equal too, and the last-day-only mode equals the full computation.
- `validation/tests/test_validation.py`:
  - helpers vs statsmodels (Clopper–Pearson, `NormalIndPower`), and SRM power vs a Monte Carlo through `srm_test`;
  - the ground truth of `sim.run`, and the outcome dependence of `light_users`;
  - a smoke run of every check, every chart, the CSV round trip and the summary on a tiny plan.
- Simulator: `drop_mode` validation and the CLI override.

### Runtime
`make validate`: 1,486 s on this machine (24 logical CPUs, 15 GB RAM), of which `validate-sim` is 1,343 s (A/A 18 s, power 381 s, n80 342 s, peeking 235 s, SRM 362 s). The rest is the Kafka replay plus 25 s of analysis and comparison.
A 10k-user, 14-day run takes 0.1 s; a 200k-user run takes 1.4 s and 0.8 GB, so the process pool is sized from available memory.

### How to run it
```bash
export PATH=$HOME/.local/opt/go/bin:$HOME/go/bin:$PATH
make up
make test                          # includes the fast-path-vs-Spark equivalence test
make validate                      # everything, ~25 min -> docs/results/validation + summary.md
make validate-sim VAL_SCALE=0.1    # §1–§5 only, 10x fewer runs (no stack needed)
make validate-kafka                # §6 only (needs the stack)
uv run python -m validation plots  # rebuild charts from the saved runs
uv run python -m validation summary
```
`make validate-sim` writes to `docs/results/validation` and replaces the committed results, so use `--out` for experiments:
```bash
uv run python -m validation run --out /tmp/v --scale 0.05
```

### What's left / known issues
- **mSPRT power (D32):** the default τ = 2% × the 14-day pre-period mean targets effects about half the MDE on 28-day tests, and the mixture test is conservative anyway. The user should decide on (b) horizon-scaled τ or (c) a fixed-horizon headline before phase 6.
- **Revenue relative lift at small n** carries the O(1/n) ratio-estimator bias (+0.5 pp at 5k users, +0.03 pp at 80k). CIs still cover. A bias-corrected relative lift is possible but not needed at platform scale.
- **SRM detection at ~95k units per arm** catches a 1% loss only 15% of the time. That's inherent to a χ² test at α = 0.001, not a bug.
- **Size and runtime:** the per-run CSVs are 9.4 MB gzipped in `docs/results/validation/`. `make validate` takes ~25 min.

## Phase 5: orchestration (done)

### What's done
- **`orchestration/`** (Dagster 1.13; DESIGN.md §13):
  - Assets with daily UTC partitions:
    - `raw_exposures` and `raw_metrics` are observable source assets;
    - `exposure_table → unit_metrics → suffstats → experiment_results` each persist Parquet under `<results_root>/date=D/`;
    - `srm_checks` and `guardrail_checks` are downstream assets.
  - The stages are the same functions the phase 3 CLI chains in memory (`analysis/jobs/suffstats.py`; D33).
  - Every output is written to a temporary path and swapped in (D39).
  - `experiment_results` upserts Postgres `results`; `srm_checks` sets `trust_status`.
- **Data-quality checks** (D36), run in the asset that first reads each topic:
  - blocking: freshness, schema;
  - warning: volume, duplicates, SRM (marks results untrusted), guardrails.
- **Late data and backfills** (D34):
  - Each run records a fingerprint of its inputs.
  - `late_data_sensor` re-runs every partition whose inputs changed. Results are cumulative, so that is every materialized date at or after the date the late data landed in.
  - `make backfill START END` runs the range plus every later materialized date.
- **Schedule:** daily at 02:00 UTC for the day that just closed.
- **Alerts:** every failed check and every failed run (`alert_on_run_failure`) is POSTed to a webhook stub (`python -m orchestration.webhook`, which appends JSON lines to a file).
- **Metrics:** duration and row counts as Dagster metadata (D35).
- **Registry:** from `experiments.json` or `ABP_REGISTRY=postgres` (D38).
- **Migration 0003:** `results.trust_status`, `results.untrusted_reasons`, `experiments.guardrails`.
- **Simulator** (D37):
  - new faults: `--outage-start/--outage-hours` and `--schema-drift-date`;
  - two-pass delivery: `--arrived-before/--arrived-from`, with `emit -first-offset`.
- **Dependencies:** `dagster` and `dagster-webserver`, which are in the stack.

### How to run
```bash
make up
make pipeline-demo      # 14-day simulated run (90k users) through Dagster, with late data (~8 min)
make webhook &          # alert stub on :8765 -> data/alerts.jsonl
make dagster            # UI on :3000 over data/runs/pipeline; schedule and sensors start enabled
make backfill START=2026-11-25 END=2026-11-25   # re-runs 11-25 and every later materialized day
uv run python -m orchestration stale            # partitions whose inputs changed
```
`pipeline-demo` refuses to start if `data/runs/pipeline` exists; delete that directory first, since it is regenerated.

### Measured (`make pipeline-demo` → `docs/results/phase5-pipeline/`)
- **Runs.** 14 partitions materialized end to end, plus 2 re-runs after the late data: 16 runs, 443 s total including simulation.
  - 16–40 s per partition (`backfill-*.json`); 216.8 s for days 1–11.
  - Every raw-data check passed on every partition.
  - The only failed check is the guardrail on `home_feed/large`, which the config makes 15 ms slower per session on purpose: 16 warnings in `alerts.jsonl`.
- **Late data.**
  - Delivery is split at 2026-11-27 02:00. After the rest arrives, exactly 11-25 and 11-26 are stale; 11-24's late events are past the 48 h window.
  - A backfill of 11-25 cascades to 11-26 (63.6 s). Afterwards nothing is stale.
- **Pipeline vs CLI on day 14.**
  - Identical keys, counts and `summary.json`.
  - Max relative difference 9.5e-15 in suffstats and 5.4e-10 in results, from summation order (D33).
- **Re-runs.** Re-running a partition is row-identical in every output (tested). The Parquet bytes differ, because Spark varies part-file names and row order.
- **UI.** `make dagster` serves all 8 assets, with 14 partitions of `experiment_results` materialized and 0 failed (checked over the UI's GraphQL API).

### Tests (all pass; `make test`, plus Postgres in `make test-integration`)
- `orchestration/tests/test_quality.py`:
  - one seeded run per fault (tail outage, lost day, schema drift, 5% duplicates);
  - each fault fails exactly its own check, on both topics where it applies;
  - the clean run passes all 8 raw checks on 4 days.
- `orchestration/tests/test_pipeline.py`:
  - **CLI and idempotency:** one partition equals the CLI, and a re-run is row-identical.
  - **Blocking:** schema drift and a tail outage leave only `exposure_table` materialized, with an `error` alert. Duplicates warn and all 6 assets materialize.
  - **SRM:** results are marked untrusted, in Parquet and in Postgres, where `srm_flag` equals `untrusted` on every row; a clean run is all trusted.
  - **Late-event backfill:** exact stale set, sensor run requests, cascade, and outputs equal to a from-scratch run on complete data.
  - **Schedule:** 02:00 runs yesterday.
  - **Asset graph:** lineage and partitions are pinned.
- `orchestration/tests/test_units.py`:
  - fingerprints change only for run dates that read a new file, and registry changes invalidate every date;
  - stale detection and settle; cascade;
  - output swap and crash leftovers;
  - webhook stub and alert failure handling;
  - registry from Postgres.
- Simulator: outage (exact stream minus the window, duplicate counts), two-pass delivery checked by `pqcheck`, config validation. `emit -first-offset`.

### Known issues / left
- A late event re-runs every later materialized partition: up to 14 Spark runs for a 14-day experiment. Postgres would be correct after re-running only the latest date (D34).
- `trust_status` is NULL between `experiment_results` and `srm_checks`, and when a blocking check stopped the run. The dashboard should read NULL as "checks pending".
- The admin API cannot set `experiments.guardrails` yet; it defaults to `{latency_per_session}`.
- `observable_source_asset` is beta in Dagster 1.13 (warning only).

## Phase 6: results API and dashboard (done)

### What's done
- **Results API** `resultsapi/` (Go, pgx; DESIGN.md §14): `GET /api/experiments`, `/api/experiments/{id}`, `/results?as_of=`, `/timeseries?metric=`, `/health`, reading `results`, `experiments`, `variants`, `layers`. `/api/admin/*` is proxied to the assignment service (D40); `-static` serves the built dashboard. Trust, freshness and the banner rule: D42.
- **Dashboard** `dashboard/` (React 19 + TS + Vite + Recharts):
  - list with status, owner, days running, primary-metric result, trust badge;
  - detail with the red untrusted banner (SRM or stale data), and tabs: scorecard (CUPED toggle with variance reduction, CI forest plot with guardrails apart), time series (cumulative lift + CI, naive vs always-valid p, peeking sentence), health (units per variant per day vs expected split, SRM by day);
  - admin: create experiment (layer, variants, targeting, allocation, guardrails), start / stop, ramp; the API's 409 message is shown as is.
- **Admin API:** `guardrails` on experiments (default `{latency_per_session}`, omitted = unchanged, frozen once running like the primary metric).
- **Simulator:** per-experiment `drop_treatment_exposures` (one experiment with a logging bug, others clean); `simulator/configs/dashboard.toml`; `python -m simulator.register` writes a run's experiments into the config tables with its ids (D41).
- **Make targets:** `dashboard-data`, `run-resultsapi`, `dashboard-install`, `dashboard`, `test-dashboard` (now part of `make test`), `dashboard-truth`, `dashboard-e2e`.
- **Dependencies:** npm packages listed in D44 (all in the stack or named by the phase spec), `@types/node` for the Playwright config. Node 26 LTS installed in `~/.local/opt/node`.

### How to run
```bash
make up
make dashboard-install
make dashboard-data            # simulate 90k users / 14 days (~20 s), register, Dagster job for the last day (52 s here)
make run-assignment &          # admin API :8090 (for the Admin page)
make run-resultsapi &          # results API :8091
make dashboard                 # http://localhost:5173
make dashboard-truth           # API output vs ground truth -> docs/results/phase6-dashboard-truth.txt
make dashboard-e2e             # Playwright: smoke test + screenshots -> docs/screenshots/
```
`dashboard-data` reuses `data/runs/dashboard` if it was simulated from the same config, and refuses otherwise (delete it first).

### What each page shows (with the `dashboard-data` run; `docs/screenshots/`)
- `01-experiment-list.png`: four stopped 14-day experiments. `home_feed` large: sessions +3.60% [+1.88%, +5.33%]; `search_ranking`: clicks +3.59%, struck through, with an `SRM` badge.
- `02-scorecard-home_feed.png`: the scorecard matching ground truth (true sessions effect +3%, shown +3.60% CI [+1.88%, +5.33%]; CUPED variance reduction 42.6%); both latency guardrails FAIL (true +5.64% / +2.00%, shown +5.56% / +2.03%).
- `03-srm-banner-search_ranking.png`: red banner, SRM p = 3.3e-10 (43,804 control vs 41,964 treatment units for a 50/50 split; 2,128 treatment exposures dropped by the fault).
- `04-scorecard-cuped-off-checkout_button.png`: raw estimates, no variance-reduction column.
- `05-timeseries-home_feed.png`: naive p below α on 14 of 14 days from 11-16 (p = 0.046 on day 1); the always-valid p first below α on 11-18.
- `06-health-search_ranking.png`: daily new units per variant, observed 51.07% / 48.93% vs expected 50/50, SRM p by day (already 1.1e-4 on day 1).
- `07-admin-unsafe-ramp.png`: ramping `ramp_demo` from 0-2000 down to 0-1000 is rejected: "409: unsafe change to a running experiment: bucket 1000 would be removed from the allocation (ramp-down); …".

### Measured
- **Ground truth** (`make dashboard-truth` → `docs/results/phase6-dashboard-truth.txt`): every true relative effect lies inside the CI the dashboard shows, 35/35 (4 experiments, all treatment variants and metrics). The SRM experiment's CIs also cover the truth: its drop is uniform (missing at random), so it unbalances the split without biasing the means; the banner is still right to block, since the cause of an SRM is unknown in practice (D32 shows a biased case).

### Tests (all pass)
- `make lint test`: Go (incl. 11 results API tests, which run against Postgres in `make test-integration`), Python 126 passed / 7 skipped without Postgres, dashboard type-check + Vitest 33 tests in 5 files.
- `make test-integration`: Python 133 passed; Go `resultsapi`, `assignment/store` (new `TestGuardrails`, guardrail change rejected while running) ok.
- `make dashboard-e2e`: Playwright 8 passed (smoke test + 7 screenshot tests that assert the content first).
- New: `resultsapi/api_test.go`, `model_test.go`; `simulator/tests/test_register.py` (idempotent, refuses to overwrite real experiments, sequence moved); `test_per_experiment_drop_rate`; Vitest `Banner`, `Scorecard`, `Timeseries`, `Admin`, `App` tests.

### Known issues / left
- `make dashboard-e2e` leaves a running `ramp_demo` experiment in the `dashboard-demo` layer of the local database (created once, reused).
- A running experiment without pipeline runs is marked stale one day after it starts; that is intended (D42), but `ramp_demo` will show it.
- The results API reads Postgres only; no caching. Each list request runs two queries.
- Metric direction (higher is better?) is not in the data model, so the scorecard colours by sign (D43).
- The JS bundle is 722 kB (Recharts); no code splitting.

## Phase 7: deploy, CI and write-up (done; CI not yet run on GitHub)

### What's done
- **Images** (`deploy/docker/`, D46):
  - `go.Dockerfile` has targets `assignment`, `sink` and `resultsapi`. The results API image includes the dashboard, built in a Node stage. They run on distroless/static as uid 65532 and are 27–40 MB.
  - `pipeline.Dockerfile` holds the simulator, PySpark analysis, Dagster and migrations: Python 3.12 + JRE 17, uid 65532, 1.96 GB.
- **`make demo`** (`deploy/demo.sh`, `deploy/demo-pipeline.sh`, compose profile `app`, `simulator/configs/demo.toml`; D45, D47). *Since D68 `make demo` runs only the real datasets; this describes the phase 7 simulated demo, which was removed.* The host needs only Docker, make, bash and curl. Each run:
  1. builds the images and starts the stack;
  2. resets the `abp_demo` database, the topics and the sink volume;
  3. simulates 90k users × 14 days for three experiments (a real effect, an A/A test, an SRM fault) into Kafka;
  4. waits for the sink's committed lag to reach 0, then checks the Parquet against the ground truth with `pqcheck`;
  5. registers the experiments, runs the Dagster job and prints the primary-metric results and URLs.
- **Kubernetes** (`deploy/helm/abplatform`, `deploy/k3d-up.sh`; D48):
  - One chart: assignment, sink, results API + Traefik Ingress, Dagster webserver and daemon, Postgres and Redpanda StatefulSets, a setup Job (topics, migrations) and an optional seed Job (removed in D68).
  - Every pod has probes, requests and limits, runs as non-root (read-only root filesystem for the app pods) and carries Prometheus annotations where it serves metrics.
  - `make k3d-up` creates the cluster, imports the images, installs the chart, waits for the seed Job and checks the dashboard through the ingress.
- **`/metrics`** on the assignment service and the results API (D50).
- **CI** (`.github/workflows/`; D49, D51):
  - `ci.yml`: lint and tests for Go, Python and TypeScript, proto/vector/chart checks, integration tests, and `buf breaking` on PRs.
  - `images.yml`: on main, build → Trivy → push to GHCR → k3d smoke test.
  - `nightly.yml`: `make validate-nightly` (the A/A gate).
- **Validation CLI:** `run --only <checks>` and `check-aa`.
- **Docs:** README rewritten (results table, quick start, design highlights, validation charts, CI, limitations, AI usage, screenshots), `docs/RESUME_BULLETS.md`, DESIGN §15, DECISIONS D45–D51, `docs/results/README.md` index.
- **Dependencies:** none added to the code beyond `prometheus/client_golang` in the `resultsapi` module (approved in D15). Tools installed in `~/.local/bin` with checksums verified: k3d v5.9.0, Helm v4.3.2, Trivy v0.77.0. `golang.org/x/net` was bumped to v0.62.0 (CVE fix).

### Measured
- **`make demo`: 241 s** in a copy of the tree with only the files git would ship and no Go/uv/Node on the PATH ([results/phase7-demo.txt](results/phase7-demo.txt)). The sink drain took 138 s and the Dagster job + checks 70 s. That was with Docker's layer cache warm; the first build of all four images took 92 s.
  - The sink wrote exactly 4,044,470 rows (265,648 exposures + 3,778,822 metric events), and pqcheck passed.
  - `home_feed` +3.31% sessions [+1.93%, +4.70%] (truth +3%), trusted. `checkout_copy` (A/A) revenue +3.97% [−0.87%, +8.81%], p = 0.10, not significant. `search_ranking` SRM p = 3.9e-10, untrusted. Every latency guardrail passes.
- **`make k3d-up`: 278 s** on an existing cluster (creating it took 27 s): all pods Ready, setup Job 14 s, seed Job 4m07s, dashboard and API reachable on :8088, same results as compose ([results/phase7-k3d.txt](results/phase7-k3d.txt)).
- **Trivy** ([results/phase7-trivy.txt](results/phase7-trivy.txt)): the three Go images have no HIGH/CRITICAL findings, and the pipeline image's OS packages have none either. 82 findings (78 HIGH, 4 CRITICAL) remain in jars bundled inside the PySpark 3.5.10 wheel; they are reported, not gated (D51).
- **`make validate-nightly`: 30 s** here; it reproduces the committed `aa.json` exactly ([results/phase7-validate-nightly.txt](results/phase7-validate-nightly.txt)).

### Tests (all pass)
- `make lint test`: Go lint 0 issues; Python 127 passed / 7 skipped; Vitest 33 passed.
- `make test-integration`: Go ok, Python 134 passed.
- `make proto-check vectors-check chart-check` pass. `make proto-breaking PROTO_AGAINST='.git#ref=HEAD~3,subdir=proto'` passes.
- New tests: `TestWithMetrics` (assignment/admin, resultsapi), `test_only_and_check_aa`.

### How to run
```bash
make demo                 # ~4 min after the first build; dashboard http://localhost:8091/, Dagster :3000
make demo-down            # stop the app containers (make down stops Postgres/Redpanda)
make k3d-up               # needs k3d, helm, kubectl; dashboard http://localhost:8088/
make k3d-down
make images scan          # build, Trivy
make validate-nightly     # the nightly A/A gate
make chart-check
```

### Known issues / left
- **CI has not run on GitHub.** The workflows were checked by running each `make` target they call locally; the Actions themselves (GHCR push, trivy-action, the k3d job on a runner) run on the first push to main.
- The Dagster UI shows only the last day's partition as materialized after `make demo` (the job recomputes every daily snapshot, D27/D45). `make pipeline-demo` shows the per-day backfill.
- The k3d seed waits for the sink by polling pqcheck, so a real data mismatch looks like a 15-minute timeout (D47). *The seed Job was removed in D68.*
- The jar CVEs in the PySpark wheel (D51).
- Single node only: one ReadWriteOnce volume shared by the sink, Dagster and the seed Job (D48).
- Go module paths are still `abplatform/...` (D10). External `go get` of the SDK needs the mechanical rename.
- The phase 6 screenshots come from `make dashboard-data` (four experiments), not from the `make demo` data set.

## Phase 10 (extension A): real-time guardrails and auto-kill (done)

### What's done
- **Events:** `MetricEvent.assignments` (field 7; `buf breaking` passes). SDK `client.Track(ctx, unit, metric, value)` tags events from local evaluation without logging an exposure (`sdk/go/track`: bounded queue, drop counter, Prometheus counters; `kafkasink.NewMetrics`).
- **Config:** migration 0004. It adds `guardrails` (defaults: `error_rate`, `crash_rate`, `latency_p99`, `error_rate_max`, `srm`, with per-experiment overrides by name), `auto_kill_enabled` (default false) and `dry_run`, `audit_log.reason`, and the job's tables: `guardrail_status`, `guardrail_windows`, `guardrail_actions`, `guardrail_checkpoints`. Admin routes: `PUT /experiments/{id}/guardrail-settings`, `GET/PUT /experiments/{id}/guardrails`, and `POST /experiments/{id}/stop` with a `{"reason": …}` body.
- **Streaming job** (`guardrails/`, Go, D52):
  - Event-time 1-minute windows, a 2-minute watermark and cumulative state.
  - A bounded untagged-event join (24 h TTL, 2M units, 100k pending).
  - Exactly-once restart: state and offsets checkpointed in one Postgres row (D53).
  - Writes `guardrail_status` and `guardrail_windows`; serves Prometheus metrics on :9103.
- **Detection:** `analysis/stats/sequential.py` is the reference (mSPRT rate test, Dirichlet-multinomial SRM, p99 persistence, absolute max, incident guard). The Go port in `guardrails/detect` is checked against golden vectors (D54, D55).
- **Actions** (`guardrails/actions`, D56):
  - Webhook alerts with a dashboard link.
  - Auto-kill through the admin stop API as `guardrail-bot`, with a reason.
  - Rails: idempotent claim, circuit breaker, cooldowns, only-stop, `dry_run`, auto-kill off by default.
- **Simulator live mode:** `bin/livesim` (real SDK, virtual clock, fault flags), also run as `python -m simulator --realtime …`.
- **Dashboard:** "Live health" tab with the last 60 minutes of per-variant error rate, p99 and exposure split, check badges, and a kill timeline from `guardrail_actions` + `audit_log` (`GET /api/experiments/{id}/live`).
- **Make targets:** `run-guardrails`, `guardrail-demo`, `guardrail-bench`.

### Measured (`make guardrail-bench` → `docs/results/guardrails/`)
- **Time to kill** (20 trials, 1,000 req/s, treatment errors 1% → 5%): fault → first request served control **p50 3,981 ms, p95 6,031 ms**.
  - Stages (p50/p95): detection 3,965/6,011 ms; stop API 14/15 ms; publish → SDK 11/12 ms; SDK → first control request 6/9 ms. The first 1-second bucket back at baseline came at 5,230/7,260 ms.
  - 20/20 killed; 0 requests went to treatment after the SDK dropped the experiment ([ttk.txt](results/guardrails/ttk.txt)).
- **False kills** (1,000 A/A experiments × 24 h, looks every minute): sequential **1/1000 = 0.001 per experiment-day [0.000, 0.006]**; SRM alerts 0.002 [0.000, 0.007]. Naive tests on the same traffic:
  - cumulative z-test 0.318 [0.284, 0.355];
  - with the +0.2 pp threshold 0.103;
  - per-minute window z-test 1.000;
  - χ² SRM 0.544 ([offline.txt](results/guardrails/offline.txt)).
- **Power** (3,000 req/min/arm): median time to detect is 21 min at +0.5 pp, 9 min at +1 pp, 4 min at +2 pp; 200/200 detected at each.
- **Incident guard** (control error rate 8% on 3 experiments): 0 kills, 3 `kill_suppressed`, 1 incident alert; the webhook received exactly 1 `platform_incident` ([incident.txt](results/guardrails/incident.txt)).
- **Join state:** ~170 B heap and ~66 B checkpoint per tracked unit; 2M units = 131 MB checkpoint, 1.5 s to serialize ([state_size.txt](results/guardrails/state_size.txt)).
- `make guardrail-demo`: the experiment was stopped 6 s (wall) after its fault, at 10× event time.

### Tests (all pass)
- Go `guardrails/...` under `-race`:
  - engine semantics (windows, lateness, join, TTL, faults, incident, checkpoint);
  - golden vectors;
  - one test per safety rail;
  - `TestRestartDoesNotDoubleCount` / `TestNoCheckpointWouldDoubleCount`;
  - Postgres integration (load with overrides, checkpoints, idempotent upserts, one-kill index).
- Store and admin integration tests for settings, overrides and stop reasons; the results API `/live` endpoint.
- Python `test_sequential.py`: statsmodels/scipy references and seeded A/A runs.
- Dashboard `LiveHealth.test.tsx` and the route; the simulator `--realtime` flag mapping.

### How to run
```bash
make up migrate topics
make guardrail-demo       # live: fault → kill → recovery; dashboard http://localhost:8091/#/experiments/<id>/live
make guardrail-bench      # ~20 min -> docs/results/guardrails/
make run-guardrails       # the job on its own (:9103/metrics)
uv run python -m simulator --realtime --experiments <key> --speed 10 --fault-start-after 15m --treatment-error-rate 0.05
```

### Known issues / left
- The whole engine state is checkpointed every 5 s; at the 2M-unit cap that is 131 MB (D53). The next step would be an incremental checkpoint.
- Results that depend on cross-partition arrival order (an event near the watermark, a conflicting unit's first variant) can differ between a run and its replay (D53). Counts are never doubled.
- One job instance; the circuit-breaker state is in memory, so a restart closes it (D56).
- Time-to-kill stages come from three processes on one host clock (D58).
- The bench's time-to-kill job raises the circuit breaker out of reach (`-circuit-n 1000`), because 20 kills in ~13 minutes would otherwise open it after the fourth (D58).

## Phase 11 (extension B): real datasets (done)

### What's done
- **Acquisition** (`datasets/`, `make datasets`):
  - kagglehub download into `data/raw/<key>/`; the token comes only from the environment (`.env` loaded by the Makefile).
  - The header is checked against the expected schema, and SHA-256 and row counts are recorded in `datasets/manifest.yaml` and checked on later runs.
  - Without credentials, or when a download fails, it prints manual download steps and continues with the datasets that are present.
  - `--sample 0.05` keeps a deterministic xxHash64 sample of Criteo users.
  - Licenses and citations are in `datasets/README.md`.
- **Profiling:** `docs/datasets/<key>.md` (schema, nulls, arms, SRM, base rates, the pandas/scipy reference table) and `docs/results/datasets/reference_*.json`.
- **Adapters** (`datasets/adapters/`): the existing Exposure/Metric events, no schema fork.
  - Assignment comes from the dataset.
  - Timestamps are seeded and synthetic, with each rule documented. Hillstrom's `history` becomes a pre-period `spend` event, so CUPED has a real covariate.
  - Event ids are deterministic (D60).
  - The metric catalogue gains 6 raw and 7 analysis metrics with display names and types; experiments can list their metrics (migration 0005, D63).
- **Imported experiments:**
  - `python -m datasets register` writes ids 900–902 with `source = 'imported'`, status stopped and the intended split. Criteo uses 85/15, from the source; a first draft used v1's .846.
  - The store and admin API refuse every change (409).
  - The dashboard shows an "imported" badge and catalogue display names, and on Cookie Cats and Criteo it says "CUPED not applicable" (D62).
- **Replay** (`replay/`, Go, D61):
  - Kafka mode: event-time order, key `unit_id`, `-rate`/`-speedup`, checkpoint and resume, at least once.
  - Direct mode: the sink's Parquet layout, through the shared `sink/eventline` writer.
- **Checks:** `datasets check` (pipeline vs reference), `compare` (Kafka vs direct), `summary`, `realchecks` (placebo A/A, semi-synthetic lift, delta vs bootstrap; D65).
- **Demo:** `make demo` runs only on the datasets (Criteo at 5%). The `DEMO_SOURCE=sim` path and the Kubernetes seed Job were removed afterwards; `make k3d-up` deploys the chart without demo data (D68). The simulator remains the source for `make validate` and the guardrail benches (D59).
- **CI fixtures:** `datasets/fixtures/`, 1,000 rows each. Hillstrom is a real sample (Apache-2.0); Cookie Cats and Criteo are synthetic (D64).
- **Make targets:** `datasets`, `datasets-check`, `datasets-kafka`, `datasets-replay-bench`, `datasets-realchecks`, `datasets-fixtures`.

### Measured ([DATASET_RESULTS.md](DATASET_RESULTS.md), raw files in `docs/results/datasets/`)
- **Schemas:** all three match the expected ones.
  - Hillstrom: 64,000 × 12.
  - Cookie Cats: 90,189 × 5.
  - Criteo: v2.1, 13,979,592 × 16.
- **Pipeline vs pandas reference:** 187/187 fields within tolerance: hillstrom 88/88, cookie_cats 33/33, Criteo 5% 33/33, full Criteo 33/33. The largest relative difference is 7.8e-15 for estimates and CIs, and 1.7e-13 for p-values.
- **Kafka vs direct:** bit-identical, 4,449/4,449 floats over four runs, including full Criteo.
- **SRM p** (against the intended split): Hillstrom 0.896, Cookie Cats **0.0086** (above the platform's 0.001 threshold, so not flagged), Criteo 0.999 (full) / 0.36 (5%).
- **Hillstrom CUPED on spend:** variance reduction **0.043% / 0.036%** (mens/womens). The covariate `history` correlates 0.022 with two-week spend.
- **Placebo A/A false-positive rates** (1,000 control splits, α = 0.05):
  - Hillstrom spend 0.035 [0.024, 0.048]; CUPED 0.036; visit 0.053; conversion 0.045; conversion_per_visit 0.046.
  - Cookie Cats active_d7 0.068 [0.053, 0.085]; active_d1 0.042; gamerounds **0.004 [0.001, 0.010]** (one 49,854-round outlier).
  - Criteo 5%: 0.047 / 0.051 / 0.053.
- **Semi-synthetic +5% on Hillstrom spend:** CI coverage 0.936 [0.919, 0.950] raw, 0.935 with CUPED. The mean estimate is +9.6% (ratio-of-means bias); the median is +6.4%.
- **Delta vs bootstrap** (conversion_per_visit): CI width ratio 1.002–1.026.
- **Replay throughput** (full Criteo, 14.68M events):
  - direct mode 516k events/s;
  - Kafka producer 785k events/s;
  - sink 294k rows/s;
  - paced replay: 21.67 days at 30,000× in 62.4 s (62.4 s expected).
- **`make demo`** on the real datasets: 231 s with the images built ([demo.txt](results/datasets/demo.txt)).

### Tests (all pass)
- `datasets/tests/`:
  - download and manual fallback;
  - adapter determinism and faithfulness on the fixtures;
  - fixtures → replay → Spark → equal to the pandas reference (all three datasets);
  - compare;
  - realchecks helpers against scipy;
  - register against Postgres (idempotent, refuses to overwrite native experiments, Postgres registry carries the metric lists).
- `analysis/tests/test_metrics_catalog.py`: the dashboard's labels are current.
- Go:
  - `replay` (resume after a crash, refusing another input's checkpoint, pacing);
  - `assignment/store` `TestImportedExperimentIsReadOnly`;
  - `sink/cmd/emit` on the moved eventline package.
- Dashboard: "CUPED not applicable" note, display names, variance-reduction digits.
- Playwright screenshots 09–11.

### How to run
```bash
make datasets                 # download (KAGGLE_API_TOKEN in .env), verify, adapt, profile
make datasets-check           # direct replay -> Spark vs reference -> docs/results/datasets/check_*.txt
NAMES=criteo_uplift ANALYSIS_FLAGS="--shuffle-partitions 64" ABP_SPARK_DRIVER_MEMORY=8g make datasets-check
make up && make datasets-kafka          # Kafka mode must equal direct mode (wipes local topics)
make datasets-replay-bench    # full Criteo throughput -> docs/results/datasets/replay.txt
make datasets-realchecks      # placebo, semi-synthetic, bootstrap -> realchecks.json
uv run python -m datasets summary
make demo                     # the real datasets (make datasets first)
```

### Known issues / left
- **Always-valid p:** "–" on Cookie Cats and Criteo. The mSPRT prior scale τ comes from the pre-period mean, and they have none. On Hillstrom spend, τ comes from *past-year* spend, about 370 times the two-week control mean; the p-value is still valid but has little power.
- **Freshness relaxed for the dataset demo:** `ABP_FRESHNESS_MAX_LAG_HOURS=360`, because enrollment ends on day 7 and outcomes run to day 21. The general fix is an enrollment end date in the registry (D67).
- **Full Criteo needs more Spark memory:** `ABP_SPARK_DRIVER_MEMORY=8g` and 64 shuffle partitions; Spark took 214 s. The demo and CI use the 5% sample.
- **Placebo tests run the stats library on unit sums**, not Spark 1,000 times. The pipeline's equality with the reference is shown separately (D65).
- **The synthetic calendar is illustrative:** daily time series and intermediate snapshots of imported experiments don't reflect the real tests' timing (D60).
- **Paced replays and the sink's idle exit:** a paced replay must run with a sink idle exit longer than the longest event-time gap divided by the speedup (`SINK_IDLE`).
- **`make datasets` needs uv and Kaggle credentials**, so a clean clone without them falls back to the manual download steps; `make demo` stops until the raw files are there (D68).

## After phase 11: demo and simulator cleanup (D68, D69)

The phase sections above describe the project as it was at the end of each phase. Since then:
- **`make demo` runs only the real datasets** (D68). `DEMO_SOURCE=sim`, `simulator/configs/demo.toml` and the Kubernetes seed Job are gone; `make k3d-up` deploys the chart without demo data.
- **Removed simulator tooling** (D69): `make simulate`, `simulate-e2e`, `analyze`, `analyze-report`, `delta-bootstrap`, `pipeline-demo`, `dashboard-data`, `dashboard-truth`; `analysis/report.py`, `analysis/checks/`, `deploy/{summarize_run.py,pipeline-demo.sh,dashboard-data.sh,dashboard-truth.sh,dashboard_truth.py}`, `simulator/configs/`, screenshots 01–06, and about 1.1 GB of generated runs under `data/`. `make bench-pipeline` now runs only `pipebench`.
- **Kept:** the simulator and `make validate` / `validate-nightly`, `make guardrail-bench` / `guardrail-demo`, every test that uses generated data, and the phase 2–6 results files as records.
- **`make dashboard-e2e`** runs on the `make demo` database (`E2E_DATABASE_URL`, default `abp_demo`).

## Phase 12–18 (v2): done

The project was re-scoped to v2: DuckDB SQL replaces PySpark, Airflow replaces Dagster, PySpark/JRE/Dagster leave the stack, and CUPED/mSPRT become "advanced" columns. The full plan, with each phase's definition of done, is in [PLAN_V2.md](PLAN_V2.md); the decisions are D70–D82. The "before" numbers measured at HEAD `67bd937` are in `results/v2/before/`. All seven phases are done (2026-12-14); each has its own section below.

| Phase | What | How to check it |
|---|---|---|
| 12 | SQL analysis engine (DuckDB) and parity with the reference library and Spark | `make test-py`; `make parity-report`; `make datasets-check` |
| 13 | Airflow replaces Dagster (`pipeline/` + `airflow/dags/`, `pipeline_runs` table) | `make test-airflow`; `make up && make pipeline-demo` |
| 14 | Remove PySpark and Dagster; images, compose, Helm, CI; before/after numbers | `make images scan`; `make up && make demo`; [before-after.md](results/v2/before-after.md) |
| 15 | Results schema, API and dashboard for v2 (metric direction, provenance, Advanced section) | `make test-dashboard`; `make dashboard-e2e` on the demo database |
| 16 | Observability on k3d: Prometheus, Grafana, alert rules, runbooks | `make rules-check`; `make k3d-up monitoring-up k3d-demo alert-drill` |
| 17 | Go module path fix and the pricing integration kit | `make proto-check lint test`; `make up && make pricing-demo`; `make pricing-aa` |
| 18 | README, docs and resume bullets with re-measured numbers | `make docs-check` |

Items moved here from "Notes for later", resolved by the phase named:
- **Phase 17:** rename module paths `abplatform/...` to `github.com/yluoc/experimentation_platform/...` (D10).
- **Phase 15:** metric direction in the data model (phase 6 known issue, D43); the scorecard will colour by direction, not by sign. Screenshot 07 predates the wider CI-chart label column; phase 15 regenerates the screenshots with `make dashboard-e2e`.
- **Phase 12:** the full-Criteo Spark runtime (214 s, phase 11 known issue) has no raw output file; `make bench-analysis` measures it.
- **Phase 14:** the PySpark jar CVEs (D51) and the 1.96 GB `pipeline` image (phase 7 known issues) go away with PySpark; measured before and after.

The open questions found while planning were decided on 2026-12-13; see [PLAN_V2.md](PLAN_V2.md#open-questions-decided-2026-12-13).

## Phase 12 (v2): SQL analysis engine (done)

### What's done
- **`analysis/sql/`**: one file per stage, each with a header saying what it reads and writes.
  - `00_inputs`: parameter tables, loaded from the registry and `analysis/metrics.py`.
  - `01_events`: reads the Parquet, prunes `date=` partitions, never reads `late/` or `*.tmp`, dedupes by `event_id`.
  - `02_exposure_table`: first exposure, variant, first conflicting exposure, entry and exit days.
  - `03_unit_metrics`: per-unit cumulative metrics on change days only, and pre-period covariates (D76).
  - `04_suffstats`: the same columns as the Spark job's `to_rows()`, for the metrics each experiment needs.
  - `05_scorecard`: means, effects, SEs, Welch df, statistics and the SRM χ².
- **`analysis/sqlengine.py`** runs the stages with bound parameters and a file list (D77). Python then applies:
  - scipy's distribution functions (p-values, CI quantiles, the SRM survival function);
  - CUPED, mSPRT, BH and guardrails from `analysis/stats` on the SQL sums (D71).

  It writes `date=D/{suffstats,results}.parquet` and `summary.json` with the same paths and swap as the Spark path. The output rows have exactly `RESULT_COLUMNS`, so `analysis.store` loads them unchanged.
- **Switches:**
  - `python -m analysis --engine spark|sql` (default `spark` until phase 14);
  - `ENGINE=sql` for `make datasets-check` and `make datasets-kafka`, which then write to `docs/results/v2/datasets/` and keep the Spark reports.
- **New make targets:** `parity-report` and `bench-analysis`.
- **Other changes:**
  - `analysis/store.py` no longer imports PySpark at module level.
  - `datasets check/compare/summary` read results with DuckDB.
- **Dependency:** `duckdb==2.0.1` in the main dependencies (in the v2 stack, CLAUDE.md).
- **Decisions:** D76 (change-day rows, compensated and ordered sums, needed metrics only), D77 (how the engine runs).

### Measured
- **Parity with Spark** ([results/v2/parity.txt](results/v2/parity.txt)): 8 cases, all within the D74 tiers.
  - The cases: the hand dataset (two dates), simulator output with faults and with a 72 h outage, three dataset fixtures, and empty input.
  - The largest difference is 1.7e-12 relative (sim, `variance_reduction`); sums are within 2.2e-15.
  - The tiny, Cookie Cats and Criteo cases are bit-identical.
- **Real data vs the pandas reference** ([results/v2/datasets/check_*.txt](results/v2/datasets/)): 187/187 fields with the SQL engine. That is Hillstrom 88/88, Cookie Cats 33/33, Criteo 5% 33/33 and full Criteo 33/33, the same as Spark.
- **Kafka vs direct with the SQL engine** ([kafka_vs_direct_*.txt](results/v2/datasets/)): bit-identical, 3,744/3,744 floats on three datasets.
- **Runtime** ([results/v2/analysis-bench.txt](results/v2/analysis-bench.txt); median of 3 fresh processes, peak RSS of the process tree):

  | Data | Spark | SQL | Speed-up |
  |---|---|---|---|
  | Hillstrom | 18.5 s, 4.05 GiB | 1.9 s, 0.53 GiB | 9.9× |
  | Cookie Cats | 20.9 s, 4.50 GiB | 2.8 s, 1.34 GiB | 7.5× |
  | Criteo 5% | 24.9 s, 6.05 GiB | 2.3 s, 0.93 GiB | 10.9× |
  | Criteo full (14.68M events) | 155.4 s, 10.47 GiB (8 GB driver) | 6.7 s, 7.69 GiB | 23.1× |

  With `ABP_DUCKDB_MEMORY_LIMIT=2GB`, full Criteo takes 19.1 s at a 2.25 GiB peak; DuckDB spills to disk ([analysis-bench-memlimit.txt](results/v2/analysis-bench-memlimit.txt)).
- **`make test`:** 229 s (213 s before phase 12; the parity suite runs Spark).

### Tests (all pass)
- `analysis/tests/test_sql_stages.py` (7 tests): each stage on hand-written Parquet with hand-computed answers. The scorecard is checked against `scipy.stats.ttest_ind_from_stats` and `analysis.stats.ratio`.
- `analysis/tests/test_sql_parity.py` (9 tests): both engines on the cases above, plus a determinism test (1, 3 and all threads, repeated runs, identical rows).
- `analysis/tests/test_jobs.py`: its hand-computed assertions now run on both engines (14 tests).
- `make lint test`: Go ok, Python 192 passed / 9 skipped, Vitest 40 passed.

### How to run
```bash
make test                                         # includes stage, parity and determinism tests
make parity-report                                # -> docs/results/v2/parity.txt
ENGINE=sql make datasets-check                    # add NAMES="... criteo_uplift" for the full dataset
make up && ENGINE=sql make datasets-kafka         # wipes the local topics, like validate-kafka
make bench-analysis                               # ~20 min; needs the Spark direct trees of make datasets-check
uv run python -m analysis --engine sql --data <data> --registry <experiments.json> --date <D> --out <dir> --no-postgres
```

### Known issues / left
- **Not yet the default.** The CLI's default and the Dagster job are still Spark; phase 13 builds Airflow on the SQL engine, and phase 14 removes Spark.
- **Stage tables.** The SQL `unit_metrics` stage has a different shape from Spark's grid (change days, not one row per day). Phase 13 must persist that shape if it stores stages (D76).
- **Fewer suffstats rows.** The SQL engine's `suffstats.parquet` holds only the metrics each experiment needs (D76). Nothing reads the others.
- **Memory.** The SQL engine uses up to DuckDB's default limit (80% of RAM). Pods need `ABP_DUCKDB_MEMORY_LIMIT` (phase 14).
- **Benchmark vintage.** The benchmark ran before the SRM sum was made order-deterministic. That change touches one tiny table per run, and the SQL timings were not re-measured after it.
- **Same machine.** The benchmark was run with Postgres and Redpanda idle in Docker on the same machine.

## Phase 13 (v2): Airflow replaces Dagster (done)

### What's done
- **`pipeline/`**: the pipeline steps as plain functions with no Airflow imports (D72). Each takes a run date and a `Config` (`pipeline/config.py`, from `ABP_*` variables) and is idempotent.
  - Steps in `pipeline/steps.py`: `begin`, the raw checks (`raw_check`: freshness, schema, volume, duplicates), `exposure_table`, `unit_metrics`, `suffstats`, `results`, `load`, `srm_checks`, `guardrail_checks`, `finish`.
  - Each analysis step runs one SQL stage in its own DuckDB session and hands its tables on as Parquet (`stages/`). The output is byte-identical to `python -m analysis --engine sql`.
  - Moved from `orchestration/` with `git mv`: `quality`, `trust`, `fingerprint`, `registry`, `alerts`, `webhook`. The quality checks are now DuckDB, not Spark. `orchestration/` (Dagster) imports them from `pipeline/` until phase 14 removes it.
  - `pipeline/runs.py`: the `pipeline_runs` table (migration `0006_pipeline_runs.sql`; Helm `migrations.latest` updated). Each run records its input fingerprint, engine, start and finish times, status, trigger, read range, input files and bytes, and per-check results. Stale-date detection reads it.
  - `pipeline/dagrun.py`: run-date semantics, re-run requests and failure alerts. CLI: `python -m pipeline run|stale|last-analysed|compare`.
- **`airflow/dags/`** (Airflow 3.4.1):
  - `abplatform_daily`: one task per step, daily at 02:00 UTC, `catchup=True`, `max_active_runs=1`, first and last day from `ABP_PIPELINE_START`/`ABP_PIPELINE_END`.
    - **Which day a run analyses:** the run that fires at D+1 02:00 UTC (run_after = logical date) analyses the closed UTC day D. Late-data re-runs carry `conf["run_date"]`.
    - **Blocking checks:** freshness and schema fail their task, and nothing downstream runs.
    - **Warning checks:** volume, duplicates, SRM and guardrails run after `load` and are red when they fail. `finish` runs with `trigger_rule=all_done` and keeps the run (and the results) successful. SRM always sets `results.trust_status`.
  - `abplatform_late_data`: every 30 minutes. It compares each analysed day's input fingerprint with `pipeline_runs`, then triggers `abplatform_daily` for every changed day and every later analysed day. The triggered runs have no logical date, `conf.run_date`, and run id `late__D__<fingerprint>`, so each change is re-run once (D78).
  - **Alerts:** the phase 5 webhook payloads. Check alerts come from the check steps. A task failure callback sends "abplatform_daily failed for D" for unexpected errors; a failed check has already alerted.
- **Image and compose** (D75): `deploy/docker/airflow.Dockerfile` is built `FROM apache/airflow:3.4.1-python3.12`, plus duckdb, xxhash and pytest under Airflow's constraints, the repo's packages, and the `emit`/`assign` binaries.
  - The compose `airflow` service runs `airflow standalone` with the LocalExecutor on :8080, its metadata in its own Postgres database (`airflow`, created on first start).
  - Redpanda Console moved to :8081.
- **Make targets:**
  - `airflow`;
  - `backfill START= END=`: `airflow backfill create --reprocess-behavior completed`, cascading to the newest analysed day unless `NO_CASCADE=1` (`deploy/airflow-backfill.sh`);
  - `pipeline-demo`: restored with `simulator/configs/pipeline.toml`;
  - `test-airflow`, now part of `make test`.

  The Dagster backfill is now `make dagster-backfill`.
- **`make demo`** registers the datasets and runs `abplatform_daily` for 2026-11-22 through Airflow instead of Dagster (`deploy/demo.sh`); the Airflow container joins the sink's group to read its output.
- **Other fixes and ports:**
  - Loads and the SRM trust update take a Postgres advisory lock (`analysis.store.RESULTS_LOCK`), because Airflow runs backfill runs next to scheduled ones (D78).
  - The simulator's schema-drift file is written with DuckDB instead of Spark.
- **Decisions:** D78. D75 now records the library versions in the image.

### Measured
- **`make pipeline-demo`** ([v2/airflow-pipeline/](results/v2/airflow-pipeline/); 432 s in all, including simulation):
  - **Runs:** 14 days analysed by the real scheduler, plus 2 late-data re-runs and 1 repeat backfill: 17 runs, every one successful with all 13 tasks. 15.2–24.5 s per run (`backfill-*.json`). Days 1–11 took 188.3 s; v1 Dagster/Spark took 216.8 s for the same days ([phase5-pipeline](results/phase5-pipeline/)).
  - **Late data:** delivery is split at 2026-11-27 02:00. After the rest arrives, exactly 11-25 and 11-26 are stale. One run of the late-data DAG re-runs both, then catchup runs 11-27..11-29. Afterwards nothing is stale.
  - **DAG vs CLI on day 14:** `suffstats.parquet` and `results.parquet` are byte-identical to `python -m analysis --engine sql` on the full data, and `summary.json` differs only in timings.
  - **Re-run:** `make backfill` of 11-29 again gives the same `results.parquet` sha256 and the same Postgres rows apart from `computed_at` (md5 over all other columns).
  - **Alerts:** 17 guardrail warnings (`home_feed` both arms in every run, `checkout_button` in 4), the same failing set as phase 5. No raw check failed.
- **`make demo`:** 152 s on the real datasets, with the Airflow run for 2026-11-22 taking 20.4 s and the same results as before. Its volume warning on 11-22 is also in the v1 demo. Not saved as a results file: phase 14 re-measures the demo ("after" numbers).
- **Library versions:** the image's duckdb, numpy, scipy, xxhash and pytest equal `uv.lock` ([v2/airflow-versions.txt](results/v2/airflow-versions.txt)).
- **`make lint test`:** 305 s; Go ok, Python 203 passed / 13 skipped, Vitest 40 passed, Airflow image 8 passed. `make test-integration` (Postgres + Redpanda): Python 216 passed.

### Mapping: Dagster → Airflow → covering test

| Dagster (v1) | Airflow (v2) | Covered by |
|---|---|---|
| Daily UTC partitions; schedule at 02:00 for the closed day | `CronTriggerTimetable("0 2 * * *", UTC)`; logical date D+1 02:00 analyses D; `catchup=True` | `test_dags.py::test_daily_schedule`, `test_dagrun.py`, `make pipeline-demo` |
| Assets `exposure_table → unit_metrics → suffstats → experiment_results → srm/guardrail_checks` | One task per `pipeline/steps.py` function, same order | `test_dags.py::test_daily_tasks_and_dependencies`, `test_steps.py::test_date_equals_cli_and_rerun_is_identical` |
| In-process executor, one run at a time | `max_active_runs=1`, LocalExecutor; advisory lock for backfill runs alongside | `test_steps.py::test_concurrent_loads_of_the_same_rows` |
| Blocking asset checks (freshness, schema) | The check task raises; downstream `upstream_failed` | `test_integration.py::test_trigger_rules_and_alerts[drift]`, `test_steps.py::test_blocking_check_stops_downstream`, `::test_freshness_blocks_the_last_day` |
| WARN checks (volume, duplicates, SRM, guardrails) | Tasks after `load`; `finish` on `all_done`; SRM sets `trust_status` | `test_integration.py::test_trigger_rules_and_alerts[srm]`, `test_steps.py::test_warning_checks_do_not_block`, `::test_srm_marks_results_untrusted` |
| `inputs.json` fingerprint + `late_data_sensor` (settle, run key) | `pipeline_runs` + `abplatform_late_data` → `TriggerDagRunOperator` (run id per fingerprint, `skip_when_already_exists`) | `test_integration.py::test_daily_then_late_data`, `test_runs.py::test_late_events_rerun_requests`, `::test_stale_compares_latest_finished_run_and_waits_to_settle`, `test_dags.py::test_late_data_dag` |
| `make backfill` with cascade | `make backfill` over `airflow backfill create`, same cascade | `make pipeline-demo` (backfill-1, backfill-3) |
| Re-run is row-identical | Byte-identical files; rows identical apart from `computed_at` | `test_steps.py::test_rerun_rows_identical_but_computed_at`, `make pipeline-demo` |
| `alert_on_run_failure` + check alerts | Failure callback (unexpected errors only) + check steps | `test_integration.py::test_unexpected_error_alerts_from_the_failure_callback`, `test_dagrun.py::test_failure_alert_only_for_unexpected_errors` |
| Dagster metadata (durations, row counts) | `pipeline_runs` rows, `summary.json`, task logs | `test_steps.py::test_srm_trust_status_and_runs_in_postgres` |

### Not ported exactly
- **`dag.test()` cannot run queued runs.** The integration test runs the late-data DAG, checks the runs it queued (conf, run id, run_after), then executes each with `dag.test(run_conf=...)`. The real scheduler path is covered by `make pipeline-demo`.
- **Backfill runs ignore `max_active_runs`.** A backfill run and a scheduled catchup run can run at once (seen in the demo for the first day). Both write identical rows, and the advisory lock serialises the writes.
- **No asset view.** Airflow shows task runs, not per-partition materialisations and metadata plots; `pipeline_runs` is the queryable record.
- **Warning tasks show as failed (red)** in the UI while the run is successful.
- **Runs started by `dag.test()`** are recorded with trigger `manual`.
- **Checks are per check, not per asset.** Each raw check is one task covering both topics, where Dagster attached the checks to the asset that first read each topic.

### Tests (all pass)
- **`pipeline/tests/`** (no Airflow):
  - `test_steps.py` (9): CLI equality and re-run identity, a date before any experiment, blocking and freshness stops, warnings don't block, SRM untrusted (files and Postgres), rows identical apart from `computed_at`, concurrent loads.
  - `test_runs.py`: stale detection, settle, late-event re-run requests against Postgres.
  - `test_dagrun.py`: run-date semantics, bounds, trigger names, failure alerts.
  - Moved: `test_quality.py` and `test_units.py`.
- **`airflow/tests/`** (in the image, `make test-airflow`):
  - DagBag imports, task graph, trigger rules, callbacks, schedule (the first run's logical date is not before the start date), late-data DAG.
  - With Postgres: the two-date + late-file integration test, the SRM and drift trigger-rule cases, and the failure callback.
- **`orchestration/tests/`** still pass against the moved modules. The sensor tests moved to `test_sensors.py`.

### How to run
```bash
make up
make test-airflow                         # DAG + integration tests in the Airflow image
make pipeline-demo                        # ~7 min -> docs/results/v2/airflow-pipeline/ (refuses if data/runs/airflow-pipeline exists)
make airflow                              # UI on http://localhost:8080 over ABP_AIRFLOW_* (defaults: the pipeline-demo run)
make backfill START=2026-11-25 END=2026-11-25   # re-runs 11-25 and every later analysed day (NO_CASCADE=1: only 11-25)
docker compose -f deploy/docker-compose.yml exec airflow python -m pipeline stale
make demo                                 # the real datasets through Kafka + Airflow
```

### Known issues / left
- **Helm**, the Airflow image in `make images`/`make scan`, and DESIGN §13 / README: done in phase 14.
- **First-day bug found by the demo:** with a 26 h data interval, the logical date of the first scheduled run fell before the DAG's start date, and Airflow marked it successful with no tasks. The schedule now has no data interval, and `deploy/airflow_runs.py` fails a run with zero tasks (D78).

## Phase 14 (v2): PySpark, the JRE and Dagster removed (done)

### What's done
- **SQL is the only engine (D79).** Removed: `--engine` and `--shuffle-partitions` (`python -m analysis` runs the SQL engine), `analysis/jobs/`, the Spark half of `analysis/store.py` (`store.read_rows` reads result files with DuckDB), and the Spark-vs-SQL parity tests.
  - **Golden files:** before the deletion, the v1 engine wrote its rows for the seven parity cases to `testdata/golden/analysis/*.json.gz`. `analysis/tests/test_sql_golden.py` pins the SQL engine to them under the D74 tiers, and `make parity-report` writes [v2/parity-golden.txt](results/v2/parity-golden.txt).
  - `analysis/stats` stays the reference library with its tests.
- **Dagster removed:** `orchestration/`, `deploy/dagster.yaml`, the compose `dagster` service, and the Makefile's Dagster targets. `pyproject.toml` lost dagster, dagster-webserver and pyspark; `uv.lock` went from 101 packages to 43.
- **Updated callers:**
  - `validation/`: §6 and `test_fastpath.py` compare the fast path with the SQL engine; the fast rows are filtered to the metrics the engine emits.
  - `datasets/` and the `deploy/*.sh` scripts: no `ENGINE` switch; outputs go to `docs/results/v2/datasets`.
  - `conftest.py` (no `spark` fixture), `.gitignore`, `bench-analysis` (SQL only, `v2/analysis-bench-sql.txt`).
- **Images.**
  - `pipeline` has no JRE (997 MB, 0 findings).
  - `airflow` is built on the official slim image plus psycopg2 and asyncpg (1.85 GB).
  - `make images` and `make scan` cover all five images. Trivy gates OS packages and libraries everywhere, and one accepted finding is in `.trivyignore` (D51).
- **Helm.**
  - `templates/airflow.yaml`: scheduler, API server and DAG processor; LocalExecutor; metadata in database `airflow` on the chart's Postgres. Probes, requests and limits, non-root, read-only root fs, the shared volume, and a generated Secret.
  - The setup Job runs topics, then platform migrations, then creates and migrates the Airflow database.
  - `deploy/k3d-up.sh` puts each image's ID in the pod templates, so a rebuilt `:dev` image rolls its pods.
  - `deploy/k3d-airflow-check.sh` checks the DAG imports and triggers a run inside the scheduler pod.
- **CI.** No setup-java. `make test-airflow` (the DAG import test) runs in the integration job. `images.yml` builds and scans five images with `vuln-type: os,library`, drops the free-disk and report-only steps, and the k3d smoke job runs the Airflow check.
- **Docs:** DESIGN §13 rewritten for Airflow. README, CLAUDE.md, VALIDATION §6, DATASET_RESULTS and RESUME_BULLETS describe the current system and label v1-measured numbers. Decisions: D79, plus updates to D46, D51 and D75.

### Measured ([v2/before-after.md](results/v2/before-after.md), raw files in `results/v2/after/`)
- **`pipeline` image:** 2.1 GB → **997 MB** (content 660.7 → 240.9 MB). Library findings 83 → **0**, now gated. A `--no-cache` v1 rebuild on the same day: 2.24 GB, 0 OS findings.
- **New `airflow` image:** 1.85 GB, 0 gated findings, 1 accepted. On the full base it would be 3.56 GB with 7 HIGH ([after/airflow-base.txt](results/v2/after/airflow-base.txt)).
- **`make demo`:** 218 s → **147 s**. The analysis step (register + run) went 95 s → 28 s, and the printed results are identical.
- **`make test`:** 213 s → **129 s**, now including the Airflow image tests. Python 183 passed / 11 skipped in 65 s (was 169 / 9 in 174 s).
- **Validation §6 on the SQL engine:** max relative difference 8.3e-15 (suffstats) and 2.9e-11 (results) ([v2/validation/](results/v2/validation/)).
- **k3d:** `make chart-check` and `make k3d-up` pass (70 s as an upgrade), and the triggered `abplatform_daily` run succeeds ([v2/k3d.txt](results/v2/k3d.txt)).
- **`make bench-analysis` (SQL only):** full Criteo 8.9 s median, 7.68 GiB ([v2/analysis-bench-sql.txt](results/v2/analysis-bench-sql.txt)). Phase 12 measured 6.7 s with the same engine code; today's run had the demo stack running beside it.
- **CI:** the last v1 durations are in [v2/before/ci.txt](results/v2/before/ci.txt): `ci.yml` 14 min 12 s, `images.yml` 10 min 59 s. The "after" run needs a push.

### Tests (all pass)
- `make lint`; `make test` (Go, Python 183 passed / 11 skipped, Vitest 40, Airflow image 9 passed); `make test-integration` (Go, Python 194 passed).
- `analysis/tests/test_sql_golden.py` (9): the seven golden cases, empty input, determinism.
- `airflow/tests/test_dags.py::test_postgres_metadata_drivers`: new, after k3d found the slim image without `asyncpg`.

### How to run
```bash
make lint test test-integration          # needs `make up` for the integration tests
make parity-report                       # SQL engine vs golden files -> docs/results/v2/parity-golden.txt
make images scan                         # five images; Trivy gates OS packages and libraries
make demo                                # real datasets through Kafka + Airflow (make datasets first)
make validate-kafka VAL_OUT=docs/results/v2/validation
make chart-check k3d-up && deploy/k3d-airflow-check.sh
bash docs/results/v2/after/measure_after.sh   # re-measure make test and make demo
```

### Known issues / left
- **The k3d volume still holds v1 output** (`/data/dagster`, `/data/runs/pipeline`, owned by uid 65532). Airflow writes to `/data/pipeline`. A fresh cluster doesn't have the old directories.
- **The golden files are frozen v1 output.** An intended change to the SQL output means editing them deliberately (D79).
- **One accepted Trivy finding** in the `airflow` image (CVE-2025-47273, D51).
- **CI hasn't run on this tree:** nothing is committed or pushed.
- **Remaining `spark|dagster|jre|jdk` hits** outside DECISIONS, PROGRESS, PLAN_V2, AI_USAGE and earlier results are v1 labels next to v1-measured numbers (README, DESIGN, VALIDATION, DATASET_RESULTS, RESUME_BULLETS, CLAUDE.md). Code, configs, scripts and workflows have none.

## Phase 15 (v2): results schema, API and dashboard (done)

### What's done
- **Metric direction (D80):** `direction` (`higher_is_better | lower_is_better | neutral`) replaces `harmful` in `analysis/metrics.py`. Guardrails derive their harmful side from it (`metrics.harmful`), and a neutral metric can't be a guardrail. `dashboard/src/metrics.json` carries it too.
- **Migration 0007** (`0007_metric_catalog.sql`; Helm `migrations.latest` updated):
  - the `metric_catalog` table, upserted from `analysis/metrics.py` in the same transaction as every results load;
  - provenance columns on `results`: `engine`, `engine_version`, `sql_version` (a hash of `analysis/sql/*.sql`), `run_date` and `input_fingerprint`. The pipeline's `load` stamps the run's fingerprint; the CLI leaves it NULL.
- **Results API:**
  - Every row adds `metric_direction`, `verdict` (good, bad, changed, inconclusive) and the provenance fields; headlines add `effect.verdict`.
  - `GET …/results` adds a `provenance` block: the as-of window, engine and SQL version, the `pipeline_runs` row that wrote the rows, the newest pipeline run, and the SQL link (`SQLFilesURL`).
  - Nothing is renamed: `effect.direction` is still the CI's sign.
- **Dashboard:**
  - The scorecard leads with control mean, treatment mean, relative lift, CI with a CI bar, and p (raw estimate), coloured by direction (↑/↓ marks the metric's direction).
  - A collapsed Advanced section holds the CUPED lift, CI and p, the variance reduction, always-valid p, BH-adjusted p and the decision basis. It still says "CUPED not applicable" (D62).
  - A collapsed "How this was computed" panel. The SRM banner still blocks. The list colours the headline lift by verdict, and the forest plot uses the same colours.
- **Playwright** `e2e/data.spec.ts`: for the three real datasets it reads the `results` table with `psql` and the page, and compares every number shown (means, lift, CI, p).

### Measured
- **`make dashboard-e2e`** on the `make demo` database: 7 passed, 1 skipped (the auto-kill screenshot needs `make guardrail-demo`). The scorecard numbers equal the table: Hillstrom 8 rows / 40 numbers, Cookie Cats 3 / 15, Criteo 3 / 15 ([v2/dashboard-e2e.txt](results/v2/dashboard-e2e.txt)).
- **`make demo`:** 158 s, with provenance on every row (engine `sql`, `duckdb 2.0.1`, SQL version `833c0fa99692`, run date 2026-11-22, the run's fingerprint) and 14 catalogue rows.

### Screenshots (new)
- `docs/screenshots/12-v2-scorecard-direction.png`: Hillstrom, direction colours and CI bars.
- `docs/screenshots/13-v2-advanced-section.png`: the Advanced section open.
- `docs/screenshots/14-v2-how-computed.png`: Criteo with the provenance panel open.
- Regenerated: `09`, `10`, `11` (Cookie Cats now opens Advanced to show "CUPED not applicable").

### Tests (all pass)
- `make test`: Python 186 passed / 11 skipped, Vitest 51 (`Scorecard.test.tsx`: direction colouring, API direction over the catalogue, the Advanced section, CUPED n/a; `Provenance.test.tsx`), Airflow image 9.
- `make test-integration`: Python 197 passed; Go `resultsapi` `TestDirectionAndProvenance` (every new field, the producing and newest runs, rows without provenance) and `TestVerdict`; `analysis/tests/test_e2e.py` checks the provenance and the catalogue in Postgres.

### How to run
```bash
make up && make demo          # loads the datasets with provenance
make dashboard-e2e            # smoke, number check, screenshots -> docs/screenshots/
curl -s localhost:8091/api/experiments/900/results | jq '.provenance, .rows[0].metric_direction, .rows[0].verdict'
```

### Known issues / left
- Rows loaded before migration 0007 have no provenance; the panel says so.
- The main table shows the raw estimate while the guardrail badge uses the decision basis (CUPED where it applies), so their colours can differ (D80).

## Phase 16 (v2): observability on k3d (done)

### What's done
- **Monitoring stack** (`deploy/monitoring/`, `make monitoring-up` / `monitoring-down`): kube-prometheus-stack 96.2.1 (Prometheus v3.17.0, Grafana 13.4.0, Alertmanager v0.35.1) in the `monitoring` namespace, with laptop-sized limits. The k3s components without endpoints, node-exporter, kube-state-metrics and the default rules are off. Alertmanager posts to an in-cluster `alert-receiver` (the repo's `pipeline/webhook.py`). It is separate from the abplatform chart (D81).
- **Chart** (`templates/monitoring.yaml`, flags off by default; the scrape annotations are unchanged):
  - PodMonitors for assignment, results API, sink and Redpanda's `/public_metrics` (`metrics.serviceMonitor.enabled`);
  - a PrometheusRule from `files/alerts.yaml` (`metrics.prometheusRule.enabled`);
  - a Grafana dashboard ConfigMap for the sidecar (`metrics.grafanaDashboard.enabled`).

  Airflow 3.4 has no Prometheus endpoint and isn't scraped. `MONITORING=1 make k3d-up` keeps the flags on. A new value, `airflow.pipelineEnd`, bounds the DAG's window.
- **Results API metrics** (`resultsapi/pipelinemetrics.go`): `abp_results_latest_run_timestamp_seconds{experiment,status}`, `abp_pipeline_last_run_success`, `abp_pipeline_last_run_timestamp_seconds` and `abp_pipeline_runs{status}`, read from `results` ⋈ `pipeline_runs` once per scrape.
- **Sink:** the per-topic error counters (dead-lettered, decode errors, late, clock skew) now start at 0. Before, a healthy sink exported no such series, so the dashboard showed "no data". It also meant `increase()` in `SinkDeadLetters` couldn't see the first dead letter.
- **Alerts:** `SinkConsumerLagGrowing` (broker-side lag), `SinkDeadLetters`, `ResultsStale` (> 26 h, running experiments), `PipelineRunFailed`. Each has a runbook in [`docs/runbooks/`](runbooks/README.md), which also lists the alerts dropped and why.
- **promtool tests:** `deploy/monitoring/tests/alerts_test.yaml`, run by `make rules-check` (in CI).
- **Grafana dashboard** (10 panels): Kafka in, lag (broker vs sink), Parquet writes, dead letters/late, HTTP rate and p99, results age, newest run and its age, runs by status.
- **Demo on k3d** (`make k3d-demo`): Hillstrom and Cookie Cats replayed into the cluster's Redpanda from a work pod, sink, then `abplatform_daily` for 2026-11-22. Criteo (3.1 GB raw) is left out.
- **Alert drill** (`make alert-drill`): fires `PipelineRunFailed` with a run for a day with no data, then resolves it with a successful run, and saves everything to `docs/results/v2/alerts/`.
- **Docs:** DESIGN §18 (monitoring and the SLOs: results by 06:00 UTC, config propagation p99 < 100 ms, and how each is measured), D81.

### Measured
- **Alert drill** ([v2/alerts/timeline.txt](results/v2/alerts/timeline.txt), [drill.txt](results/v2/alerts/drill.txt), payloads in [receiver-alerts.jsonl](results/v2/alerts/receiver-alerts.jsonl)): run marked failed at 10:14:42Z.

  | Step | Time after the failure |
  |---|---|
  | Metric showed 0 | +10 s |
  | Alert firing | +25 s |
  | Alertmanager payload received by the webhook | +41 s |
  | Resolved notification | 47 s after the successful re-run finished (+220 s) |

  The scrape and rule-evaluation intervals are 30 s and `group_wait` is 10 s, so about 1 minute is the expected worst case.
- **Every dashboard query returns data** over the last hour of the demo: 14/14 queries ([v2/grafana/panels.txt](results/v2/grafana/panels.txt), `deploy/monitoring/check_panels.py`).
- **k3d demo** ([v2/monitoring/k3d-demo.txt](results/v2/monitoring/k3d-demo.txt)):
  - 154,189 exposures and 919,324 metric events replayed;
  - the sink drained them (lag 0);
  - the DAG run for 2026-11-22 took 35 s from `begin` to `finish` (`pipeline_runs`), and 53 s from trigger to the end of the Airflow run;
  - the Hillstrom and Cookie Cats lifts, CIs, p-values and SRM p equal `make demo`'s ([v2/after/demo.txt](results/v2/after/demo.txt)).

  The first attempt is in the file too: its DAG run hung because the script paused the DAG.

### Screenshots (new)
- `docs/screenshots/15-grafana-abplatform.png`: the dashboard after the demo. The replay burst at 09:41, broker lag of ~1 M draining, rows to Parquet, HTTP traffic, results age, the newest run.
- `docs/screenshots/16-grafana-alert-firing.png`: `PipelineRunFailed` firing in Grafana's alert list.
- `docs/screenshots/17-grafana-pipeline-failed.png`: the dashboard during the drill ("FAILED").

### Tests (all pass)
- `make rules-check`: `promtool check rules` (5 rules) and `promtool test rules` (firing and non-firing cases for all four alerts).
- Go: `TestPipelineCollector` (Postgres) and `TestInitTopicsExportsZeroCounters`.
- `make chart-check` with the monitoring flags on and off.

### How to run
```bash
make k3d-up && make monitoring-up      # cluster + kube-prometheus-stack, chart flags on
make k3d-demo                          # needs make datasets (Hillstrom, Cookie Cats)
make alert-drill                       # -> docs/results/v2/alerts/
kubectl -n monitoring port-forward svc/kps-grafana 3000:80    # http://localhost:3000/d/abplatform (admin / abp)
python3 deploy/monitoring/check_panels.py    # with Prometheus port-forwarded to :19090
make rules-check                       # promtool, no cluster needed
```

### Known issues / left
- **Freshness SLO gap:** the 06:00 UTC deadline has no direct alert. A run that never starts (scheduler down, DAG paused) is caught only by `ResultsStale`, 26 h later. That needs Airflow scheduler metrics (OpenTelemetry → collector).
- **Config propagation** p99 is still only measured offline (`make bench`, D50).
- **`make k3d-demo` and catchup:** to run one day, it narrows the DAG window with a `helm upgrade`, which restarts Airflow. Catchup then also creates the scheduled runs between the last scheduled run and the window. Those outside the window end at once with no tasks.
  - A run in flight during such a restart can be left `running` in `pipeline_runs`: its `finish` task dies with it. That happened once during the first attempt, and the row was set to failed by hand (noted in k3d-demo.txt).
  - `pipeline_runs` rows stuck in `running` aren't alerted on (`abp_pipeline_runs{status="running"}` shows them on the dashboard).
- **Alert labels:** during a results API rollout both pods report the pipeline gauges, so an alert can briefly carry two `pod` labels. The dashboard aggregates them away; the alerts don't.

## Phase 17 (v2): public module path and the pricing integration kit (done)

### What's done
- **Module path (D10, D82):** every Go module is now `github.com/yluoc/experimentation_platform/<dir>`, and the SDK is at `…/sdk/go`. The rename covers module declarations, imports, `go.work`, `buf.gen.yaml` `go_package` (regenerated `proto/gen`), the Dockerfiles and the lint config. No runtime code changed.
  - `sdk/go/outside_test.go` (`TestOutsideModuleImport`): writes a throwaway module outside the workspace with `replace` lines to `proto` and `sdk/go`, then runs it with `GOWORK=off`. It compiles a snapshot, calls `GetVariant` and `client.New`, and must print the same assignments as the same code in the module.
  - `sdk/go/README.md`: the `go get` line, a usage example, and the tag scheme (`proto/vX.Y.Z`, `sdk/go/vX.Y.Z`). No tags are pushed yet.
- **Admin API `metrics`:** `POST /experiments` and `PUT /experiments/{id}` accept `metrics`, the analysis metric list that imported experiments already had (migration 0005). It must include the primary metric and the guardrails, and is frozen once the experiment starts.
- **Pricing metrics** (`analysis/metrics.py`):

  | Metric | Kind | Direction |
  |---|---|---|
  | `booking_conversion` | bookings/quotes | higher is better |
  | `fare_per_trip` | fare/trips | neutral |
  | `revenue_per_rider` | mean | higher is better, heavy-tailed |
  | `cancellation_rate` | cancellations/bookings | lower is better (the guardrail) |

  `analysis/tests/test_pricing_metrics.py` runs the SQL engine on 600 seeded riders. It checks the Welch and delta-method results against scipy and `analysis.stats`, plus the directions and roles.
- **[docs/INTEGRATION_PRICING.md](INTEGRATION_PRICING.md):** the contract for `surge_rule_v1`. It covers the unit (`rider_id`), the layer, the payload schema (`schema_version`, rule, base fare, per km, surge cap, uplift), when to call `GetVariant` (at fare quote, before pricing) and the metric events. It also gives the no-config fallback (today's rule, no exposure) and how to read the scorecard.
- **[examples/pricing-sim](../examples/pricing-sim/)**: its own module, built with `GOWORK=off` as a consumer would.
  - **Kafka mode:** the real `client`, `kafkasink` and `track`.
  - **Lines mode:** a local snapshot that writes event lines for `replay -mode parquet`.
  - **Demand model:** seeded, with closed-form true effects. Treatment fares are ×1.08, and booking probability is −2 pp independent of the fare. The true effects are +8% fare per trip, −2 pp conversion, +0.80% revenue per rider and 0 on cancellation. `model_test.go` checks them by Monte Carlo over 400k riders.
- **`make pricing-demo`** (`deploy/pricing-demo.sh`):
  1. Creates a fresh `abp_pricing` database, with `surge_rule_v1` and an A/A experiment `surge_rule_aa` in a second layer, through the admin API.
  2. Runs the sim with 40,000 riders through the SDK and Kafka.
  3. Waits for sink lag 0, then triggers the DAG for today.
  4. Checks every CI against the true effect, and SRM.
- **`make pricing-aa`** (`validation/pricing_aa.py`): N seeds of sim → `replay -mode parquet` → SQL engine. It reports the A/A false-positive rate and the A/B CI coverage, each with an exact CI. `validation/pricing_delta_check.py` is an independent numpy check of the same model.

### Measured
- **Bench after the rename** ([v2/module-path/benchcmp.txt](results/v2/module-path/benchcmp.txt), raw [bench.txt](results/v2/module-path/bench.txt)), against [phase1-bench.txt](results/phase1-bench.txt):
  - one-core benchmarks within −3.1% to +3.1% (`GetVariant` at 100 experiments 54.06 → 55.75 ns);
  - propagation p50 14.58 ms, p99 17.47 ms (was 13.99 / 15.77).

  The parallel benchmarks were 20–44% faster in the new run. The code is identical, so that is machine state between the two days, not the rename.
- **`make pricing-demo`** ([v2/pricing/demo.txt](results/v2/pricing/demo.txt)), 40,000 riders, SRM p = 0.347, all checks passed:

  | Metric | True | Measured | 95% CI |
  |---|---|---|---|
  | `booking_conversion` | −2.00 pp | −2.15 pp | [−2.72, −1.57] pp |
  | `fare_per_trip` | +8.00% | +8.43% | [+7.07%, +9.78%] |
  | `revenue_per_rider` | +0.80% | +0.48% | [−2.18%, +3.14%] |
  | `cancellation_rate` | 0 | −0.28 pp | [−0.90, +0.34] pp |

  The A/A experiment's four CIs all contain 0 (SRM p = 0.726).
- **Calibration, seeds 1–200** ([aa_fpr.txt](results/v2/pricing/aa_fpr.txt), per-run rows in [aa_runs.csv](results/v2/pricing/aa_runs.csv)), 10,000 riders per run, 339 s:

  | Metric | A/A false-positive rate | A/B CI coverage |
  |---|---|---|
  | `revenue_per_rider` | 0.060 [0.031, 0.102] | 0.945 [0.904, 0.972] |
  | `booking_conversion` | 0.070 [0.039, 0.115] | 0.910 [0.861, 0.946] |
  | `fare_per_trip` | 0.060 [0.031, 0.102] | 0.950 [0.910, 0.976] |
  | `cancellation_rate` | 0.055 [0.028, 0.096] | 0.945 [0.904, 0.972] |

  SRM failures: 0.005 [0.000, 0.028]. Every false-positive-rate CI contains 0.05.
- **Calibration, 400 fresh seeds 201–600** ([seeds-201-600/aa_fpr.txt](results/v2/pricing/seeds-201-600/aa_fpr.txt)), 676 s. It was run because seeds 1–200 put booking conversion's coverage CI below 0.95.

  | Metric | A/A false-positive rate | A/B CI coverage |
  |---|---|---|
  | `revenue_per_rider` | 0.062 [0.041, 0.091] | 0.940 [0.912, 0.961] |
  | `booking_conversion` | 0.058 [0.037, 0.085] | 0.948 [0.921, 0.967] |
  | `fare_per_trip` | 0.035 [0.019, 0.058] | 0.960 [0.936, 0.977] |
  | `cancellation_rate` | 0.048 [0.029, 0.073] | 0.953 [0.927, 0.971] |

  SRM failures: 0.003 [0.000, 0.014]. Every false-positive-rate CI contains 0.05, and every coverage CI contains 0.95.
- **Independent check of the delta method** ([delta-check.txt](results/v2/pricing/delta-check.txt)): numpy only, the same demand model, 3,000 replications of 5,000 riders per arm. Conversion: SD/SE 1.016, coverage 0.944 [0.936, 0.952]. Cancellation: SD/SE 0.980, coverage 0.956 [0.948, 0.963].
- **Superseded:** the first 200-seed run had correlated seeds ([aa_fpr_correlated_seeds.txt](results/v2/pricing/aa_fpr_correlated_seeds.txt); see Known issues).

### Tests (all pass)
- `TestOutsideModuleImport` (sdk/go), `TestMetrics` (assignment/store, Postgres), `examples/pricing-sim` (`go test -race`, in `make test-go`; lint in `make lint-go`).
- `analysis/tests/test_pricing_metrics.py` (6 tests); `test_sql_stages.py` with the new `write_topic` keywords.
- `make proto-check`, `make lint` and `make test` (Go; Python 192 passed, 11 skipped; Vitest 51; Airflow 9).

### How to run
```bash
make up && make pricing-demo                 # -> docs/results/v2/pricing/demo.txt, dashboard on :8091
make pricing-aa                              # 200 seeds -> docs/results/v2/pricing/aa_fpr.txt (~6 min)
uv run python -m validation.pricing_delta_check   # independent numpy check
cd examples/pricing-sim && GOWORK=off go test ./...
make bench                                   # compare: python3 deploy/benchcmp.py docs/results/phase1-bench.txt <new>
```

### Known issues / left
- **No release tags yet.** `go get` from outside the repo resolves a pseudo-version of the default branch until `sdk/go/v0.1.0` and `proto/v0.1.0` are tagged. Tagging is an outward-facing step, left to the owner.
- **The Kafka demo runs on today's date.** The SDK's Kafka records carry the wall clock, and the sink files events more than 48 h older than that into `late/`. A historical demo would need an event-time option in the SDK's producer.
- **A calibration mistake, caught.** The first 200-seed run seeded rider `i` of run `s` with `rand.NewPCG(s, i)`. Consecutive seeds gave correlated streams, so the runs were not independent: the spread of the estimates was 5–14% below the reported SE, and cancellation looked conservative (FPR 1.5%). An independent numpy simulation of the same model showed the engine was right and the sim was wrong ([delta-check.txt](results/v2/pricing/delta-check.txt): SD/SE 1.016 and 0.980, CI coverage 0.944 and 0.956 over 3,000 replications). Riders are now seeded through SplitMix64 (`RiderRNG`), and the old output is kept, marked superseded.
- **One calibration CI missed on seeds 1–200.** Booking conversion's coverage was 0.910 [0.861, 0.946]. The 400 fresh seeds (0.948) and the numpy check (0.944) both put it at 95%, so this is read as chance: eight CIs are reported per run, and one missing is not rare. `make pricing-aa` still reproduces the 200-seed file as the phase asked.
- **The pricing calibration isn't in the nightly job.** It needs Go to build the sim and replay; the nightly job runs the Python A/A suite only.

## Phase 18 (v2): docs refresh (done)

### What's done
- **README:** rewritten for v2.
  - The summary, and the mermaid diagram with DuckDB SQL, Airflow and Prometheus/Grafana/Alertmanager.
  - Results tables, every row linked to its raw file: platform (v2), the pricing kit's true vs measured effects and calibration, and the simulator's statistics validation. The v2 numbers include Spark vs SQL runtime, image size and findings before/after, demo time, SQL vs pandas parity, pricing, and alert timing.
  - Quick start with `make pricing-demo`, the SDK's `go get` line, k3d with monitoring, and design highlights (metric direction, monitoring).
  - Known limitations. Dropped the local module path, which v2 fixed. The image limitation now covers only what is left (the 1.85 GB Airflow image). The README at the start of phase 18 no longer listed metric direction or the 1.96 GB image, because phases 14–15 had already removed those. Added the new ones: no direct alert for the 06:00 SLO, the SQL engine's memory, no SDK tags yet, the synthetic demand model, and small calibration runs.
- **`make docs-check`** (`deploy/docs_check.py`, in CI): every number in the README's results tables must appear in a file its row links to, at the precision shown. `k`/`M`/`%` scale the value, and a sum or ratio computed by hand fails. The tests (`validation/tests/test_docs_check.py`) cover rounding, suffixes, units such as "MB", a derived sum, a broken link, and a changed number. A README with 155.4 s edited to 154.9 s fails the check.
- **DESIGN §9:** the v2 implementation (the six SQL stages, what Python adds, the metric catalogue, how it is checked), then the v1 PySpark engine as history, with why it was replaced and what was given up.
- **DESIGN §13:** heading made version-neutral, with monitoring hooks and measured run times added, then Dagster kept as history.
- **AI_USAGE:** the phase 17 entry, and a summary entry for v2 phases 12–18.
- **RESUME_BULLETS:** three versions of one bullet (SDK first, SQL/correctness first, operations first), every number from the README tables.

### Measured
- `make docs-check`: `docs-check: README.md: 140 numbers in 26 rows`, `docs-check: ok`.

  While writing the README it caught three numbers no file contains:
  - "187/187", a sum over four files, now quoted per file;
  - "7 cases", not stated in the file;
  - "47 s", a difference of two timestamps.

  The number of rows and numbers counted changes whenever the README does.

### Tests (all pass)
- `validation/tests/test_docs_check.py` (14 tests); `make lint test`.

### How to run
```bash
make docs-check
```

### Known issues / left
- `docs-check` checks only the README's results tables. Numbers in prose, in DESIGN and in RESUME_BULLETS are checked by hand against the same files.
- A number that rounds to a value in the file passes even if it came from another line of the same file. The check proves the number exists in the linked output, not that it is the right line.
- Prompt 9 (connecting the pricing kit to the user's other projects) was deferred by the owner and is not part of v2.

## Notes for later
- Freshness uses the newest hour partition (D36); a sink watermark ("hour H complete") is still not implemented.
- The Playwright smoke test could run in CI against `make demo`'s stack.
- An outcome-dependent SRM example (`drop_mode = "light_users"` on one experiment) would show a biased "win" behind the banner; per-experiment `drop_mode` is not supported yet (only the rate).
- Model an enrollment end date per experiment, so the freshness check can expect no new exposures after it (replaces the dataset demo's `ABP_FRESHNESS_MAX_LAG_HOURS`, D67).
- Derive the mSPRT prior scale τ from something other than the pre-period mean when there is none (e.g. the first look's control mean), so imported experiments get always-valid p-values.
