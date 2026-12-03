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

.PHONY: test
test: test-go test-py ## Run all unit tests

.PHONY: test-go
test-go:
	go test ./proto/... ./sdk/go/... ./assignment/... ./sink/... ./resultsapi/...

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
