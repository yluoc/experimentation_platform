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

## Notes for later
- **Phase 3:** read only `data/{exposures,metrics}/date=*/hour=*/*.parquet` (never `late/`, never `*.tmp`). Dedupe by `event_id` (D24). Timestamps are Parquet `TIMESTAMP(MICROS, UTC)`, written by parquet-go v0.33; Spark 3.5 reading them hasn't been checked yet.
- **Phase 3/4:** `ground_truth.json` → `experiments[].true_effects[variant][metric]` has `relative`, `absolute`, `control_mean` and `variant_mean` for sessions, impressions, clicks, revenue, latency_ms, ctr and latency_per_session. Pre-period data starts `pre_days` before `experiment_start` (D9 window).
- **Phase 4:** for thousands of runs, call `simulator.simulate.simulate()` in-process and aggregate the event arrays directly (no Parquet). The e2e consistency check (§11.6) can compare that with Spark on `make simulate` output from the same seed.
- **Phase 5:** the sink's watermark for "hour H is complete" isn't implemented. Freshness can use `abp_sink_consumer_lag` plus the newest `ingest_ts` per hour.
- **Phase 3:** PySpark 3.5 officially supports Java 8/11/17. This machine has OpenJDK 21. Check compatibility or install JDK 17.
- **Phase 6:** Node.js isn't installed on this machine. The results API can reuse the `store` error-mapping pattern in `assignment/admin`.
- **Phase 7:** rename module paths `abplatform/...` to `github.com/yluoc/experimentation_platform/...` (D10). Dockerfile for `cmd/assignment`.
