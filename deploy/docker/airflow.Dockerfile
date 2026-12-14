# syntax=docker/dockerfile:1
# Airflow image (phase 13, DECISIONS.md D75, D79): the official apache/airflow *slim*
# image for the pinned version (Airflow core and the standard provider, none of the
# ~90 providers of the full image), plus psycopg2 and asyncpg for the metadata database
# (Airflow 3 opens a sync and an async engine on it; the slim image has neither), and this
# repo's pipeline/ and analysis/ packages (and the simulator,
# for the DAG integration test and `make pipeline-demo`). Build context: repo root.
#   docker build -f deploy/docker/airflow.Dockerfile -t abplatform/airflow:dev .
# Extra Python packages are installed against Airflow's constraints file for this
# version and Python, so nothing Airflow depends on moves. That file pins psycopg2, asyncpg,
# duckdb, numpy and scipy too (the uv.lock versions: duckdb 2.0.1, numpy 2.5.5, scipy
# 1.18.1); xxhash and pytest are not in it and are pinned to the uv.lock versions.
ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12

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
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -ldflags="-s -w" -o /out/emit ./sink/cmd/emit && \
    go build -ldflags="-s -w" -o /out/assign ./sdk/go/cmd/assign

FROM apache/airflow:slim-${AIRFLOW_VERSION}-python${PYTHON_VERSION}
ARG AIRFLOW_VERSION
ARG PYTHON_VERSION
USER airflow
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" psycopg2-binary asyncpg duckdb==2.0.1 numpy scipy \
      xxhash==4.1.0 pytest==9.2.0 \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
# The repo's packages live in /opt/abplatform (on PYTHONPATH, and the working directory,
# so the relative ABP_* defaults such as data/runs/pipeline resolve against the data/
# mount). The DAG files go to Airflow's dags folder; the repo's airflow/ directory is
# never put on sys.path, where it would shadow the airflow package.
ENV ABP_HOME=/opt/abplatform PYTHONPATH=/opt/abplatform ABP_BIN_DIR=/opt/abplatform/bin
WORKDIR /opt/abplatform
COPY --from=gobuild /out/ bin/
COPY analysis analysis
COPY pipeline pipeline
COPY simulator simulator
COPY assignment/migrations assignment/migrations
COPY deploy/airflow-start.sh deploy/
COPY airflow/dags /opt/airflow/dags
COPY airflow/tests /opt/airflow/tests
