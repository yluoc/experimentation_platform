-- Phase 13 (v2): one row per pipeline run of one date (an Airflow run of the
-- abplatform_daily DAG), with a fingerprint of the input files it read
-- (pipeline/fingerprint.py). The late-data DAG compares the fingerprint of
-- each date's latest finished run with the files on disk now and re-runs the
-- dates whose inputs changed (DECISIONS.md D34, D78). Replaces the v1
-- inputs.json beside the outputs.
CREATE TABLE pipeline_runs (
    id                bigserial PRIMARY KEY,
    run_date          date        NOT NULL,           -- the UTC day analysed
    input_fingerprint text        NOT NULL,
    engine            text        NOT NULL,           -- 'sql' (analysis/sqlengine.py)
    started_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz,
    status            text        NOT NULL DEFAULT 'running'
                      CHECK (status IN ('running', 'success', 'failed')),
    run_id            text        NOT NULL,           -- Airflow dag run id
    trigger           text        NOT NULL,           -- scheduled, backfill, late_data, manual, ...
    read_from         date,                           -- date= partitions read (NULL: none)
    read_to           date,
    input_files       integer     NOT NULL,
    input_bytes       bigint      NOT NULL,
    checks            jsonb       NOT NULL DEFAULT '{}', -- check name -> passed / warning / failed
    error             text
);

CREATE INDEX pipeline_runs_run_date ON pipeline_runs (run_date, id DESC);
