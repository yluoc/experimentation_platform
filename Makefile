# abplatform: top-level developer entry points. Run `make help` for a list.
SHELL := /bin/bash
.DEFAULT_GOAL := help

GO_MODULES := proto sdk/go assignment sink resultsapi guardrails replay
COMPOSE    := docker compose -f deploy/docker-compose.yml
GOBIN      ?= $(shell go env GOPATH 2>/dev/null)/bin
export PATH := $(GOBIN):$(PATH)

# Pinned tool versions (installed by `make tools`).
BUF_VERSION                := v1.75.0
PROTOC_GEN_GO_VERSION      := v1.36.12
PROTOC_GEN_GO_GRPC_VERSION := v1.6.2
GOLANGCI_LINT_VERSION      := v2.15.0

.PHONY: help
help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

.PHONY: tools
tools: ## Install pinned Go tools (buf, protoc plugins, golangci-lint) into GOBIN
	go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

.PHONY: up
up: ## Start Postgres + Redpanda (+ Console on :8080) and wait until healthy
	$(COMPOSE) up -d --wait

.PHONY: down
down: ## Stop the local stack (data volumes are kept)
	$(COMPOSE) down

.PHONY: migrate
migrate: ## Apply assignment/migrations/*.sql to the compose Postgres
	deploy/migrate.sh

.PHONY: psql
psql: ## Open psql in the compose Postgres
	$(COMPOSE) exec postgres psql -U abp -d abplatform

.PHONY: proto
proto: ## Lint protos and regenerate Go code into proto/gen/go
	cd proto && buf lint && buf generate

.PHONY: proto-check
proto-check: proto ## Fail if generated code is out of date with the .proto files
	git diff --exit-code -- proto/gen
	@test -z "$$(git ls-files --others --exclude-standard proto/gen)" || { echo "untracked generated files in proto/gen"; exit 1; }

GO_PKGS := ./proto/... ./sdk/go/... ./assignment/... ./sink/... ./resultsapi/... ./guardrails/... ./replay/...

# Integration tests use the compose stack (`make up`). Each test creates and
# drops its own database, so they never touch the abplatform database.
TEST_DATABASE_URL ?= postgres://abp:abp@localhost:5432/abplatform
TEST_KAFKA_BROKERS ?= localhost:19092

.PHONY: test
test: test-go test-py test-dashboard ## Run all unit tests (integration tests skip without the stack)

.PHONY: test-go
test-go:
	go test -race $(GO_PKGS)

.PHONY: test-integration
test-integration: bins ## Run Go and Python tests including Postgres/Redpanda integration tests (needs `make up`)
	ABP_TEST_DATABASE_URL=$(TEST_DATABASE_URL) ABP_TEST_KAFKA_BROKERS=$(TEST_KAFKA_BROKERS) \
		go test -race -count=1 $(GO_PKGS)
	ABP_TEST_DATABASE_URL=$(TEST_DATABASE_URL) uv run pytest

BENCH_OUT := docs/results/phase1-bench.txt

.PHONY: bench
bench: ## Phase 1 benchmarks + config propagation latency -> docs/results/phase1-bench.txt (needs `make up`)
	@mkdir -p docs/results
	@{ echo "# Phase 1 benchmarks, produced by: make bench"; \
	   echo "# date: $$(date -u +%Y-%m-%dT%H:%M:%SZ)  commit: $$(git rev-parse --short HEAD)$$(git diff --quiet || echo '-dirty')"; \
	   echo "# $$(go version)"; \
	   echo "# cpu: $$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')"; \
	   echo "# logical cpus: $$(nproc)  physical cores: $$(lscpu -p=Core,Socket | grep -v '^#' | sort -u | wc -l)"; \
	   echo "# os: $$(uname -sr)"; echo; } > $(BENCH_OUT)
	@echo '$$ go test ./sdk/go/eval/ -run "^$$" -bench "GetVariant$$|EvaluateAll" -benchmem -count 5 -cpu 1' | tee -a $(BENCH_OUT)
	go test ./sdk/go/eval/ -run '^$$' -bench 'GetVariant$$|EvaluateAll' -benchmem -count 5 -cpu 1 | tee -a $(BENCH_OUT)
	@echo '$$ go test ./sdk/go/eval/ -run "^$$" -bench GetVariantParallel -benchmem -count 5 -cpu 1,4,12,$$(nproc)' | tee -a $(BENCH_OUT)
	go test ./sdk/go/eval/ -run '^$$' -bench GetVariantParallel -benchmem -count 5 -cpu 1,4,12,$$(nproc) | tee -a $(BENCH_OUT)
	@echo '$$ go test ./sdk/go/client/ ./sdk/go/exposure/ -run "^$$" -bench . -benchmem -count 5 -cpu 1' | tee -a $(BENCH_OUT)
	go test ./sdk/go/client/ ./sdk/go/exposure/ -run '^$$' -bench . -benchmem -count 5 -cpu 1 | tee -a $(BENCH_OUT)
	@echo '$$ ABP_BENCH_OUT=$(BENCH_OUT) go test ./assignment/e2e/ -run TestPropagationLatency -count=1' | tee -a $(BENCH_OUT)
	ABP_TEST_DATABASE_URL=$(TEST_DATABASE_URL) ABP_BENCH_OUT=$(abspath $(BENCH_OUT)) \
		go test ./assignment/e2e/ -run TestPropagationLatency -count=1 -v | grep -E 'PASS|FAIL|ok'
	@echo "wrote $(BENCH_OUT)"

.PHONY: vectors
vectors: ## Regenerate golden test vectors in testdata/ (Python reference implementation)
	uv run python testdata/gen_vectors.py
	uv run python testdata/gen_guardrail_vectors.py

.PHONY: vectors-check
vectors-check: vectors ## Fail if committed golden vectors differ from a fresh generation
	git diff --exit-code -- testdata

# ---- phase 2: event pipeline and simulator ----

.PHONY: bins
bins: ## Build Go binaries into bin/ (assign, emit, pqcheck, sink, pipebench, guardrails, livesim, gbench, replay, servers)
	@mkdir -p bin
	go build -o bin/assign ./sdk/go/cmd/assign
	go build -o bin/assignment-server ./assignment/cmd/assignment
	go build -o bin/resultsapi ./resultsapi/cmd/resultsapi
	go build -o bin/guardrails ./guardrails/cmd/guardrails
	go build -o bin/livesim ./guardrails/cmd/livesim
	go build -o bin/gbench ./guardrails/cmd/gbench
	go build -o bin/emit ./sink/cmd/emit
	go build -o bin/pqcheck ./sink/cmd/pqcheck
	go build -o bin/sink ./sink/cmd/sink
	go build -o bin/pipebench ./sink/cmd/pipebench
	go build -o bin/replay ./replay/cmd/replay

.PHONY: topics
topics: ## Create Kafka topics exposures.v1, metrics.v1 (6 partitions) and deadletter.v1 (needs `make up`)
	deploy/topics.sh

.PHONY: run-sink
run-sink: bins ## Run the Kafka -> Parquet sink into data/ (metrics on :9102)
	bin/sink -out data

BENCH_PIPE_OUT := docs/results/phase2-pipeline.txt

.PHONY: bench-pipeline
bench-pipeline: bins ## Sink throughput + produce->Parquet latency -> docs/results/phase2-pipeline.txt (needs `make up`)
	@mkdir -p docs/results
	@{ echo "# Phase 2 pipeline measurements, produced by: make bench-pipeline"; \
	   echo "# date: $$(date -u +%Y-%m-%dT%H:%M:%SZ)  commit: $$(git rev-parse --short HEAD)$$(git diff --quiet || echo '-dirty')"; \
	   echo "# $$(go version)"; \
	   echo "# cpu: $$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')  logical cpus: $$(nproc)"; \
	   echo "# os: $$(uname -sr); Redpanda in Docker (--smp=1 --memory=1G), single node"; \
	   echo "# filesystem: /tmp (pipebench output) $$(df -T /tmp | tail -1 | awk '{print $$2}')"; \
	   echo; } > $(BENCH_PIPE_OUT)
	@echo '$$ bin/pipebench -events 2000000 -runs 3 -latency-rate 20000 -latency-duration 30s -max-age 1s' | tee -a $(BENCH_PIPE_OUT)
	bin/pipebench -events 2000000 -runs 3 -latency-rate 20000 -latency-duration 30s -max-age 1s | tee -a $(BENCH_PIPE_OUT)
	@echo "wrote $(BENCH_PIPE_OUT)"

# ---- phase 4: validation suite ----

VAL_OUT      := docs/results/validation
VAL_SCALE    ?= 1
VAL_E2E_RUN  := data/runs/validation-e2e
VAL_E2E_DATA := data/validation-e2e

.PHONY: validate
validate: ## Whole validation suite: simulated runs + Kafka end-to-end check -> docs/results/validation (needs `make up`)
	@start=$$(date +%s); \
	$(MAKE) --no-print-directory validate-sim && \
	$(MAKE) --no-print-directory validate-kafka && \
	uv run python -m validation summary --out $(VAL_OUT) && \
	echo "make validate: $$(( $$(date +%s) - start )) s"

.PHONY: validate-sim
validate-sim: ## Validation §1-§5: thousands of simulated experiments in memory (no stack needed)
	uv run python -m validation run --out $(VAL_OUT) --scale $(VAL_SCALE)

.PHONY: validate-kafka
validate-kafka: bins ## Validation §6: one experiment via Kafka -> sink -> Spark vs the fast path, same seed (needs `make up`)
	CONFIG=validation/configs/e2e.toml RUN=$(VAL_E2E_RUN) DATA=$(VAL_E2E_DATA) GROUP=abp-sink-validation \
		deploy/simulate-e2e.sh
	uv run python -m validation e2e --run $(VAL_E2E_RUN) --data $(VAL_E2E_DATA) \
		--config validation/configs/e2e.toml --out $(VAL_OUT)

# ---- phase 5: orchestration (Dagster) ----

DAGSTER_DIR := $(abspath data/dagster)
PIPE_RUN    ?= data/runs/pipeline
PIPE_DB     ?= $(TEST_DATABASE_URL)
PIPE_ENV     = DAGSTER_HOME=$(DAGSTER_DIR) ABP_DATA_ROOT=$(PIPE_RUN)/data \
	ABP_REGISTRY=$(PIPE_RUN)/experiments.json ABP_RESULTS_ROOT=$(PIPE_RUN)/pipeline \
	ABP_DATABASE_URL=$(PIPE_DB) ABP_ALERT_WEBHOOK=http://127.0.0.1:8765/

.PHONY: dagster-home
dagster-home:
	@mkdir -p $(DAGSTER_DIR) && cp deploy/dagster.yaml $(DAGSTER_DIR)/dagster.yaml

.PHONY: dagster
dagster: dagster-home migrate ## Dagster UI on :3000 over PIPE_RUN=<run dir with data/ and experiments.json> (needs `make up`)
	$(PIPE_ENV) uv run dagster dev -m orchestration.definitions -p 3000

.PHONY: webhook
webhook: ## Alert webhook stub on :8765, appending alerts to data/alerts.jsonl
	uv run python -m orchestration.webhook --port 8765 --out data/alerts.jsonl

.PHONY: backfill
backfill: dagster-home migrate ## Run the daily job for START..END plus every later materialized day (needs `make up`)
	@test -n "$(START)" -a -n "$(END)" || { echo "usage: make backfill START=YYYY-MM-DD END=YYYY-MM-DD"; exit 1; }
	$(PIPE_ENV) uv run python -m orchestration backfill --start $(START) --end $(END)

.PHONY: run-assignment
run-assignment: ## Run the assignment service against the compose Postgres (admin :8090, gRPC :9090)
	DATABASE_URL=$(TEST_DATABASE_URL) go run ./assignment/cmd/assignment

# ---------------------------------------------------------------- phase 6: results API + dashboard
NODE_BIN ?= $(HOME)/.local/opt/node/bin
NPM       = PATH=$(NODE_BIN):$$PATH npm --prefix dashboard

.PHONY: run-resultsapi
run-resultsapi: ## Results API on :8091 (proxies /admin/ to the assignment service on :8090)
	DATABASE_URL=$(TEST_DATABASE_URL) go run ./resultsapi/cmd/resultsapi -http :8091 -admin http://127.0.0.1:8090

.PHONY: dashboard-install
dashboard-install: ## npm ci for the dashboard (Node from $(NODE_BIN))
	$(NPM) ci

.PHONY: dashboard
dashboard: ## Dashboard dev server on :5173 (run `make run-resultsapi` and `make run-assignment` too)
	$(NPM) run dev

.PHONY: test-dashboard
test-dashboard: ## Type-check and run the dashboard component tests (Vitest)
	@test -d dashboard/node_modules || $(NPM) ci
	$(NPM) run typecheck
	$(NPM) test

E2E_DATABASE_URL ?= postgres://abp:abp@localhost:5432/abp_demo

.PHONY: dashboard-e2e
dashboard-e2e: ## Playwright smoke test + screenshots -> docs/screenshots/ (on the `make demo` database)
	go build -o bin/resultsapi ./resultsapi/cmd/resultsapi
	go build -o bin/assignment-server ./assignment/cmd/assignment
	$(NPM) run build
	@mkdir -p docs/screenshots
	PATH=$(NODE_BIN):$$PATH DATABASE_URL=$(E2E_DATABASE_URL) npm --prefix dashboard run e2e

.PHONY: test-py
test-py: bins
	uv run pytest

.PHONY: lint
lint: lint-go lint-py ## Run golangci-lint, buf lint and ruff

.PHONY: lint-go
lint-go:
	@set -e; for m in $(GO_MODULES); do echo "golangci-lint: $$m"; (cd $$m && golangci-lint run ./...); done
	cd proto && buf lint

.PHONY: lint-py
lint-py:
	uv run ruff check .
	uv run ruff format --check .

# ---------------------------------------------------------------- phase 7: demo, images, Kubernetes, CI
IMAGES      := assignment sink resultsapi pipeline
TRIVY_ARGS  ?= --severity HIGH,CRITICAL --ignore-unfixed --exit-code 1 --no-progress
NIGHTLY_OUT := data/validation-nightly

.PHONY: demo
demo: ## Whole platform on docker compose: the 3 real datasets (make datasets first) through Kafka + Dagster, print the dashboard URL
	deploy/demo.sh

.PHONY: demo-down
demo-down: ## Stop the demo's app containers (Postgres/Redpanda keep running; `make down` stops them)
	$(COMPOSE) --profile app stop assignment sink resultsapi dagster

.PHONY: images
images: ## Build the service images abplatform/{assignment,sink,resultsapi,pipeline}:dev
	$(COMPOSE) --profile app build

.PHONY: scan
scan: ## Trivy scan of the images (fixable HIGH/CRITICAL fail; pipeline image: OS packages only, D51)
	@fail=0; for i in assignment sink resultsapi; do echo "== trivy: abplatform/$$i:dev"; \
		trivy image $(TRIVY_ARGS) abplatform/$$i:dev || fail=1; done; \
	echo "== trivy: abplatform/pipeline:dev, OS packages (gating)"; \
	trivy image $(TRIVY_ARGS) --pkg-types os abplatform/pipeline:dev || fail=1; \
	echo "== trivy: abplatform/pipeline:dev, libraries (report only: jars bundled in the PySpark wheel, D51)"; \
	trivy image $(TRIVY_ARGS) --pkg-types library --exit-code 0 abplatform/pipeline:dev; \
	exit $$fail

.PHONY: k3d-up
k3d-up: ## k3d cluster + Helm chart (deploy/helm/abplatform), no demo data; dashboard on http://localhost:8088
	deploy/k3d-up.sh

.PHONY: k3d-down
k3d-down: ## Delete the k3d cluster
	k3d cluster delete abplatform

.PHONY: chart-check
chart-check: ## helm lint + the chart's migrations.latest is the newest migration
	helm lint deploy/helm/abplatform
	@latest=$$(ls assignment/migrations/*.sql | sort | tail -1 | xargs basename | sed 's/\.sql$$//'); \
	grep -q "^  latest: $$latest$$" deploy/helm/abplatform/values.yaml || \
	{ echo "values.yaml migrations.latest is not $$latest"; exit 1; }

PROTO_AGAINST ?= .git\#branch=main,subdir=proto

.PHONY: proto-breaking
proto-breaking: ## buf breaking: protos vs PROTO_AGAINST (default: the main branch)
	buf breaking proto --against '$(PROTO_AGAINST)'

.PHONY: validate-nightly
validate-nightly: ## Reduced validation: the A/A check only (2,000 runs); fails if an FPR CI misses 0.05
	uv run python -m validation run --only aa --out $(NIGHTLY_OUT)
	uv run python -m validation check-aa --out $(NIGHTLY_OUT)

# ---------------------------------------------------------------- phase 10: real-time guardrails and auto-kill
GUARD_OUT ?= docs/results/guardrails

.PHONY: run-guardrails
run-guardrails: bins migrate ## Streaming guardrail job (Kafka -> engine -> Postgres + auto-kill; metrics on :9103; needs `make up`)
	bin/guardrails -db $(TEST_DATABASE_URL) -webhook http://127.0.0.1:8765/

.PHONY: guardrail-bench
guardrail-bench: bins migrate topics ## False-kill rate, power, time to kill (TRIALS=20) and incident guard -> docs/results/guardrails (needs `make up`)
	DATABASE_URL=$(TEST_DATABASE_URL) OUT=$(GUARD_OUT) deploy/guardrail-bench.sh

.PHONY: guardrail-demo
guardrail-demo: bins migrate topics ## Live demo: a treatment starts failing, the guardrail kills it; dashboard on :8091 (needs `make up`)
	DATABASE_URL=$(TEST_DATABASE_URL) deploy/guardrail-demo.sh

# ---------------------------------------------------------------- phase 11: real datasets
DATASET_KEYS ?= hillstrom cookie_cats criteo_uplift

.PHONY: datasets
datasets: ## Download (kagglehub; KAGGLE_API_TOKEN or ~/.kaggle) + verify SHA-256, adapt, profile; prints manual steps if no credentials
	@# Credentials stay in the environment: .env (gitignored) is loaded if present.
	set -a; [[ ! -f .env ]] || . ./.env; set +a; uv run python -m datasets download $(DATASET_KEYS)
	uv run python -m datasets adapt $(DATASET_KEYS)
	uv run python -m datasets adapt criteo_uplift --sample 0.05
	uv run python -m datasets profile $(DATASET_KEYS)
	uv run python -m datasets profile criteo_uplift --sample 0.05

.PHONY: datasets-check
datasets-check: bins ## Direct-mode replay -> Spark analysis vs the pandas reference, per dataset -> docs/results/datasets/check_*.txt
	deploy/datasets-check.sh

.PHONY: datasets-kafka
datasets-kafka: bins topics ## Kafka-mode replay -> sink -> analysis; must equal direct mode -> docs/results/datasets/kafka_vs_direct_*.txt (needs `make up`)
	deploy/datasets-kafka.sh

.PHONY: datasets-replay-bench
datasets-replay-bench: bins topics ## Replay + sink throughput on the full Criteo dataset -> docs/results/datasets/replay.txt (needs `make up`)
	deploy/datasets-replay-bench.sh

.PHONY: datasets-realchecks
datasets-realchecks: ## Placebo A/A, semi-synthetic lift recovery, delta vs bootstrap -> docs/results/datasets/realchecks.json
	uv run python -m datasets realchecks

.PHONY: datasets-fixtures
datasets-fixtures: ## Regenerate the ~1,000-row CI fixtures in datasets/fixtures/ (Hillstrom: real sample; others synthetic)
	uv run python -m datasets fixtures
