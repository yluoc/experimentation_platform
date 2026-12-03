# Progress

## Phase 0: design and scaffold (done)

### What's done
- `docs/DESIGN.md`: goals and non-goals, data model, bucketing spec and ramping rule, config propagation, exposure semantics, event schemas, storage layout, analysis formulas, failure-mode table, validation plan.
- `docs/DECISIONS.md`: D1–D11.
- Protobuf: `proto/abplatform/v1/events.proto` (ExposureEvent, MetricEvent) and `config.proto` (ConfigService.WatchConfig plus the snapshot model). Go code is generated into `proto/gen/go` and committed.
- Postgres DDL: `assignment/migrations/0001_init.sql` (layers, experiments, variants, allocations, targeting_rules, holdouts, holdout_experiments, config_versions, audit_log), applied by `deploy/migrate.sh`.
- Local stack: `deploy/docker-compose.yml` with Postgres 16.16, Redpanda v26.3.1 and Redpanda Console v3.15.0 (http://localhost:8080). All have health checks.
- Go workspace (`go.work`) with modules proto, sdk/go, assignment, sink, resultsapi (placeholder packages). Python uv project with packages simulator, analysis (stats/, jobs/), orchestration (placeholders).
- Makefile targets: `help tools up down migrate psql proto proto-check test lint`.
- CI: `.github/workflows/ci.yml` runs `make tools`, `make proto-check`, `make lint test`.

### How to run it
```bash
# one-time: Go toolchain on PATH, then pinned tools
export PATH=$HOME/.local/opt/go/bin:$HOME/go/bin:$PATH
make tools
uv sync

make up            # Postgres :5432, Redpanda :19092, Console :8080
make migrate       # idempotent
make psql          # then \dt
make proto         # buf lint + generate
make lint test
make down
```

### What's left / known issues
- CI hasn't run: the repo has no GitHub remote yet. The local steps it runs all pass.
- Schema constraints were checked by hand (see AI_USAGE.md). Automated DB tests come with the phase 1 integration tests.
- The Go placeholder packages (sdk, assignment, sink, resultsapi) have no tests yet, because they contain no code.

## Notes for later
- **Phase 1:** when `sdk/go` and `assignment` import `abplatform/proto`, add `replace abplatform/proto => ../proto` (or `../../proto`) to their go.mod so `go mod tidy` works outside the workspace (D10).
- **Phase 1:** freed buckets need a reallocation cooldown (DESIGN.md §4, default 7 days). This isn't in the schema yet; it can be enforced in the admin API by checking `released_at`.
- **Phase 1:** the ramp API must also reject targeting changes and variant add/remove while running (D6, DESIGN.md §4).
- **Phase 1/2:** Python needs `xxhash` (golden vectors) and Python protobuf codegen if the simulator produces Protobuf to Kafka. Add a `buf.build/protocolbuffers/python` plugin or `grpcio-tools`; this is an extra dependency, so ask first.
- **Phase 3:** PySpark 3.5 officially supports Java 8/11/17. This machine has OpenJDK 21. Check compatibility or install a JDK 17.
- **Phase 6:** Node.js isn't installed on this machine. The dashboard needs it.
- **Phase 7:** module paths `abplatform/...` should be renamed to the real GitHub path once the repo has a remote (D10).
