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

## Notes for later
- **Phase 2:** the simulator must assign units the same way. Either call a Go CLI or port the evaluator to Python; `testdata/gen_vectors.py` already contains a reference evaluator for layers, holdouts and EQ/IN/NUM_GTE targeting, and the golden vectors can check a full port.
- **Phase 2:** Python needs Protobuf codegen if the simulator produces Protobuf to Kafka (`buf.build/protocolbuffers/python` remote plugin or `grpcio-tools`). That's an extra dependency, so ask first.
- **Phase 2:** the exposure topic name `exposures.v1` is the default in `sdk/go/kafkasink`; `make topics` should create it with 6 partitions.
- **Phase 3:** PySpark 3.5 officially supports Java 8/11/17. This machine has OpenJDK 21. Check compatibility or install JDK 17.
- **Phase 6:** Node.js isn't installed on this machine. The results API can reuse the `store` error-mapping pattern in `assignment/admin`.
- **Phase 7:** rename module paths `abplatform/...` to `github.com/yluoc/experimentation_platform/...` (D10). Dockerfile for `cmd/assignment`.
