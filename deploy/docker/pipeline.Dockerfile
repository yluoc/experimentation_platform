# syntax=docker/dockerfile:1
# Python image: simulator, dataset adapters (phase 11), analysis (PySpark, local mode), Dagster webserver /
# daemon / CLI, migrations. Build context: repo root.
#   docker build -f deploy/docker/pipeline.Dockerfile -t abplatform/pipeline .
# Not small (PySpark wheel + a JRE are most of it); see DECISIONS.md D46.

FROM golang:1.27.4 AS gobuild
WORKDIR /src
ENV CGO_ENABLED=0 GOFLAGS=-trimpath
COPY go.work ./
COPY proto/go.mod proto/go.sum proto/
COPY sdk/go/go.mod sdk/go/go.sum sdk/go/
COPY assignment/go.mod assignment/go.sum assignment/
COPY sink/go.mod sink/go.sum sink/
COPY resultsapi/go.mod resultsapi/go.sum resultsapi/
# Every module in go.work must be present, even the ones not built here.
COPY guardrails/go.mod guardrails/go.sum guardrails/
COPY replay/go.mod replay/go.sum replay/
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY proto proto
COPY sdk sdk
COPY sink sink
COPY assignment assignment
COPY resultsapi resultsapi
COPY replay replay
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -ldflags="-s -w" -o /out/emit ./sink/cmd/emit && \
    go build -ldflags="-s -w" -o /out/pqcheck ./sink/cmd/pqcheck && \
    go build -ldflags="-s -w" -o /out/assign ./sdk/go/cmd/assign && \
    go build -ldflags="-s -w" -o /out/replay ./replay/cmd/replay

FROM python:3.12-slim-bookworm
# Java 17 for PySpark 3.5; psql for migrations and simulator.register.
# upgrade: pick up Debian security fixes newer than the base image.
RUN apt-get update && apt-get upgrade -y && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless postgresql-client && \
    rm -rf /var/lib/apt/lists/*
COPY --from=ghcr.io/astral-sh/uv:0.11.29 /uv /usr/local/bin/uv
RUN groupadd -g 65532 abp && useradd -u 65532 -g 65532 -m -d /home/abp abp && \
    mkdir -p /app /data && chown abp:abp /data
WORKDIR /app
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never PATH=/opt/venv/bin:$PATH PYTHONPATH=/app \
    ABP_BIN_DIR=/app/bin DAGSTER_HOME=/data/dagster
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-dev --no-install-project
COPY --from=gobuild /out/ /app/bin/
COPY simulator simulator
COPY analysis analysis
COPY orchestration orchestration
COPY validation validation
COPY datasets datasets
COPY assignment/migrations assignment/migrations
COPY deploy/migrate.sh deploy/demo-pipeline.sh deploy/dagster.yaml deploy/
USER 65532:65532
EXPOSE 3000
CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-m", "orchestration.definitions"]
