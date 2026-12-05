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
test: test-go test-py ## Run all unit tests (integration tests skip without the stack)

.PHONY: test-go
test-go:
	go test -race $(GO_PKGS)

.PHONY: test-integration
test-integration: ## Run Go tests including Postgres/Redpanda integration tests (needs `make up`)
	ABP_TEST_DATABASE_URL=$(TEST_DATABASE_URL) ABP_TEST_KAFKA_BROKERS=$(TEST_KAFKA_BROKERS) \
		go test -race -count=1 $(GO_PKGS)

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

.PHONY: run-assignment
run-assignment: ## Run the assignment service against the compose Postgres (admin :8090, gRPC :9090)
	DATABASE_URL=$(TEST_DATABASE_URL) go run ./assignment/cmd/assignment

.PHONY: test-py
test-py:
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
