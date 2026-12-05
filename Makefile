# abplatform: top-level developer entry points. Run `make help` for a list.
SHELL := /bin/bash
.DEFAULT_GOAL := help

GO_MODULES := proto sdk/go assignment sink resultsapi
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

GO_PKGS := ./proto/... ./sdk/go/... ./assignment/... ./sink/... ./resultsapi/...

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

.PHONY: vectors-check
vectors-check: vectors ## Fail if committed golden vectors differ from a fresh generation
	git diff --exit-code -- testdata

# ---- phase 2: event pipeline and simulator ----

.PHONY: bins
bins: ## Build Go helper binaries into bin/ (assign, emit, pqcheck, sink, pipebench)
	@mkdir -p bin
	go build -o bin/assign ./sdk/go/cmd/assign
	go build -o bin/emit ./sink/cmd/emit
	go build -o bin/pqcheck ./sink/cmd/pqcheck
	go build -o bin/sink ./sink/cmd/sink
	go build -o bin/pipebench ./sink/cmd/pipebench

.PHONY: topics
topics: ## Create Kafka topics exposures.v1, metrics.v1 (6 partitions) and deadletter.v1 (needs `make up`)
	deploy/topics.sh

.PHONY: run-sink
run-sink: bins ## Run the Kafka -> Parquet sink into data/ (metrics on :9102)
	bin/sink -out data

SIM_CONFIG ?= simulator/configs/e2e.toml
FAST_RUN   := data/runs/fast

.PHONY: simulate
simulate: bins ## Simulator fast path: Parquet written directly (no Kafka) to data/runs/fast/data, then verified
	rm -rf -- $(FAST_RUN)
	uv run python -m simulator --config $(SIM_CONFIG) --mode parquet --out $(FAST_RUN) $(SIM_FLAGS)
	bin/pqcheck -data $(FAST_RUN)/data -ground-truth $(FAST_RUN)/ground_truth.json > $(FAST_RUN)/pqcheck.json
	@echo "pqcheck OK ($(FAST_RUN)/pqcheck.json)"

.PHONY: simulate-e2e
simulate-e2e: bins ## Simulator -> Kafka -> sink -> Parquet in data/e2e, verified against ground truth (needs `make up`)
	CONFIG=$(SIM_CONFIG) deploy/simulate-e2e.sh

PIPE_OUT := docs/results/phase2-pipeline.txt

.PHONY: bench-pipeline
bench-pipeline: bins ## Sink throughput + produce->Parquet latency + e2e/direct runs -> docs/results/phase2-pipeline.txt (needs `make up`)
	@mkdir -p docs/results
	@{ echo "# Phase 2 pipeline measurements, produced by: make bench-pipeline"; \
	   echo "# date: $$(date -u +%Y-%m-%dT%H:%M:%SZ)  commit: $$(git rev-parse --short HEAD)$$(git diff --quiet || echo '-dirty')"; \
	   echo "# $$(go version)"; \
	   echo "# cpu: $$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')  logical cpus: $$(nproc)"; \
	   echo "# os: $$(uname -sr); Redpanda in Docker (--smp=1 --memory=1G), single node"; \
	   echo "# filesystems: /tmp (pipebench output) $$(df -T /tmp | tail -1 | awk '{print $$2}'), repo (e2e/direct output) $$(df -T . | tail -1 | awk '{print $$2}')"; \
	   echo; } > $(PIPE_OUT)
	@echo '$$ bin/pipebench -events 2000000 -runs 3 -latency-rate 20000 -latency-duration 30s -max-age 1s' | tee -a $(PIPE_OUT)
	bin/pipebench -events 2000000 -runs 3 -latency-rate 20000 -latency-duration 30s -max-age 1s | tee -a $(PIPE_OUT)
	@echo | tee -a $(PIPE_OUT)
	@echo '$$ make simulate-e2e   # e2e.toml: 90k users, 28 days of history replayed through Kafka' | tee -a $(PIPE_OUT)
	$(MAKE) --no-print-directory simulate-e2e
	@uv run python deploy/summarize_run.py data/runs/e2e | tee -a $(PIPE_OUT)
	@echo | tee -a $(PIPE_OUT)
	@echo '$$ make simulate   # same config, Parquet written directly (no Kafka, no fsync)' | tee -a $(PIPE_OUT)
	$(MAKE) --no-print-directory simulate
	@uv run python deploy/summarize_run.py $(FAST_RUN) | tee -a $(PIPE_OUT)
	@echo | tee -a $(PIPE_OUT)
	@echo '$$ make simulate SIM_FLAGS=--fsync   # same, but fsync every file and directory like the sink does' | tee -a $(PIPE_OUT)
	$(MAKE) --no-print-directory simulate SIM_FLAGS=--fsync
	@uv run python deploy/summarize_run.py $(FAST_RUN) | tee -a $(PIPE_OUT)
	@echo "wrote $(PIPE_OUT)"

# ---- phase 3: analysis engine ----

DATE         ?= 2026-11-29
ANALYZE_RUN  ?= $(FAST_RUN)
ANALYZE_DATA ?= $(ANALYZE_RUN)/data

.PHONY: analyze
analyze: migrate ## Spark suffstats + stats for DATE -> <run>/results and Postgres `results` (needs `make up`, simulator output)
	DATABASE_URL=$(TEST_DATABASE_URL) uv run python -m analysis --data $(ANALYZE_DATA) \
		--registry $(ANALYZE_RUN)/experiments.json --date $(DATE) --out $(ANALYZE_RUN)/results

DELTA_OUT   := docs/results/phase3-delta-vs-bootstrap.txt
ANALYSIS_OUT := docs/results/phase3-analysis.txt

.PHONY: delta-bootstrap
delta-bootstrap: ## Ratio metric: delta method vs bootstrap, naive per-impression coverage -> docs/results/phase3-delta-vs-bootstrap.txt
	@mkdir -p docs/results
	@{ echo "# Phase 3: delta method vs bootstrap, produced by: make delta-bootstrap"; \
	   echo "# date: $$(date -u +%Y-%m-%dT%H:%M:%SZ)  commit: $$(git rev-parse --short HEAD)$$(git diff --quiet || echo '-dirty')"; \
	   echo '$$ uv run python -m analysis.checks.delta_vs_bootstrap'; echo; } > $(DELTA_OUT)
	uv run python -m analysis.checks.delta_vs_bootstrap | tee -a $(DELTA_OUT)

.PHONY: analyze-report
analyze-report: bins ## make simulate + make analyze + comparison with ground truth -> docs/results/phase3-analysis.txt (needs `make up`)
	$(MAKE) --no-print-directory simulate
	$(MAKE) --no-print-directory analyze ANALYZE_RUN=$(FAST_RUN) DATE=$(DATE)
	@mkdir -p docs/results
	@{ echo "# Phase 3: analysis of simulator output vs ground truth, produced by: make analyze-report"; \
	   echo "# date: $$(date -u +%Y-%m-%dT%H:%M:%SZ)  commit: $$(git rev-parse --short HEAD)$$(git diff --quiet || echo '-dirty')"; \
	   echo "# config: $(SIM_CONFIG); as-of date $(DATE); estimates are relative lifts (treatment/control − 1)"; \
	   echo "# z = (estimate − truth)/SE; cov = 95% CI contains the true effect; var.red = CUPED variance reduction"; \
	   echo; \
	   echo '$$ cat $(FAST_RUN)/results/date=$(DATE)/summary.json'; cat $(FAST_RUN)/results/date=$(DATE)/summary.json; echo; \
	   echo '$$ uv run python -m analysis.report --results $(FAST_RUN)/results --ground-truth $(FAST_RUN)/ground_truth.json --date $(DATE)'; \
	 } > $(ANALYSIS_OUT)
	uv run python -m analysis.report --results $(FAST_RUN)/results --ground-truth $(FAST_RUN)/ground_truth.json --date $(DATE) | tee -a $(ANALYSIS_OUT)
	@echo "wrote $(ANALYSIS_OUT)"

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
PIPE_OUT    := docs/results/phase5-pipeline

.PHONY: dagster-home
dagster-home:
	@mkdir -p $(DAGSTER_DIR) && cp deploy/dagster.yaml $(DAGSTER_DIR)/dagster.yaml

.PHONY: dagster
dagster: dagster-home migrate ## Dagster UI on :3000 over PIPE_RUN (default data/runs/pipeline; needs `make up`)
	$(PIPE_ENV) uv run dagster dev -m orchestration.definitions -p 3000

.PHONY: webhook
webhook: ## Alert webhook stub on :8765, appending alerts to data/alerts.jsonl
	uv run python -m orchestration.webhook --port 8765 --out data/alerts.jsonl

.PHONY: backfill
backfill: dagster-home migrate ## Run the daily job for START..END plus every later materialized day (needs `make up`)
	@test -n "$(START)" -a -n "$(END)" || { echo "usage: make backfill START=YYYY-MM-DD END=YYYY-MM-DD"; exit 1; }
	$(PIPE_ENV) uv run python -m orchestration backfill --start $(START) --end $(END)

.PHONY: pipeline-demo
pipeline-demo: bins dagster-home migrate ## 14-day simulated run through Dagster, with late data -> docs/results/phase5-pipeline/ (needs `make up`)
	@mkdir -p $(PIPE_OUT)
	@{ echo "# Phase 5 pipeline demo, produced by: make pipeline-demo (deploy/pipeline-demo.sh)"; \
	   echo "# date: $$(date -u +%Y-%m-%dT%H:%M:%SZ)  commit: $$(git rev-parse --short HEAD)$$(git diff --quiet || echo '-dirty')"; \
	   echo "# cpu: $$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')  logical cpus: $$(nproc)"; \
	   echo "# results also loaded into $(PIPE_DB)"; \
	 } > $(PIPE_OUT)/run.txt
	set -o pipefail; $(PIPE_ENV) RUN=$(PIPE_RUN) OUT=$(PIPE_OUT) deploy/pipeline-demo.sh 2>&1 | tee -a $(PIPE_OUT)/run.txt

.PHONY: run-assignment
run-assignment: ## Run the assignment service against the compose Postgres (admin :8090, gRPC :9090)
	DATABASE_URL=$(TEST_DATABASE_URL) go run ./assignment/cmd/assignment

# ---------------------------------------------------------------- phase 6: results API + dashboard
DASH_RUN ?= data/runs/dashboard
NODE_BIN ?= $(HOME)/.local/opt/node/bin
NPM       = PATH=$(NODE_BIN):$$PATH npm --prefix dashboard

.PHONY: dashboard-data
dashboard-data: bins dagster-home migrate ## Simulated run (phase 5 + an SRM-faulted experiment) -> Postgres results (needs `make up`)
	DAGSTER_HOME=$(DAGSTER_DIR) ABP_DATABASE_URL=$(TEST_DATABASE_URL) RUN=$(DASH_RUN) deploy/dashboard-data.sh

.PHONY: run-resultsapi
run-resultsapi: ## Results API on :8091 (proxies /admin/ to the assignment service on :8090)
	DATABASE_URL=$(TEST_DATABASE_URL) go run ./resultsapi/cmd/resultsapi -http :8091 -admin http://127.0.0.1:8090

.PHONY: dashboard-truth
dashboard-truth: ## Results API output vs simulator ground truth -> docs/results/phase6-dashboard-truth.txt (needs `make dashboard-data`)
	go build -o bin/resultsapi ./resultsapi/cmd/resultsapi
	@mkdir -p docs/results
	set -o pipefail; DATABASE_URL=$(TEST_DATABASE_URL) RUN=$(DASH_RUN) deploy/dashboard-truth.sh | tee docs/results/phase6-dashboard-truth.txt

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

.PHONY: dashboard-e2e
dashboard-e2e: migrate ## Playwright smoke test + screenshots -> docs/screenshots/ (needs `make up` and `make dashboard-data`)
	go build -o bin/resultsapi ./resultsapi/cmd/resultsapi
	go build -o bin/assignment-server ./assignment/cmd/assignment
	$(NPM) run build
	@mkdir -p docs/screenshots
	PATH=$(NODE_BIN):$$PATH DATABASE_URL=$(TEST_DATABASE_URL) npm --prefix dashboard run e2e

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
demo: ## Whole platform on docker compose: build, 3 experiments x 14 days through Kafka + Dagster, print the dashboard URL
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
k3d-up: ## k3d cluster + Helm chart (deploy/helm/abplatform) + seed data; dashboard on http://localhost:8088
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
