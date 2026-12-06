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

## Notes for later
- Freshness uses the newest hour partition (D36); a sink watermark ("hour H complete") is still not implemented.
- Rename module paths `abplatform/...` to `github.com/yluoc/experimentation_platform/...` (D10).
- The Playwright smoke test could run in CI against `make demo`'s stack.
- An outcome-dependent SRM example (`drop_mode = "light_users"` on one experiment) would show a biased "win" behind the banner; per-experiment `drop_mode` is not supported yet (only the rate).
- Model an enrollment end date per experiment, so the freshness check can expect no new exposures after it (replaces the dataset demo's `ABP_FRESHNESS_MAX_LAG_HOURS`, D67).
- Derive the mSPRT prior scale τ from something other than the pre-period mean when there is none (e.g. the first look's control mean), so imported experiments get always-valid p-values.
- The simulator screenshots 01–07 predate the wider CI-chart label column; `make dashboard-e2e` regenerates them.
