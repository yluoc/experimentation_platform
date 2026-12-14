-- Phase 15 (v2): the metric catalogue in Postgres, and run provenance on results.
--
-- metric_catalog mirrors analysis/metrics.py, the one source: every results
-- load (analysis/store.py) upserts all of it in the same transaction, so the
-- results API can serve a metric's direction (which way is good) next to its
-- rows. Nothing else writes it.
CREATE TABLE metric_catalog (
    metric      text PRIMARY KEY,
    kind        text NOT NULL CHECK (kind IN ('mean', 'ratio')),
    numerator   text NOT NULL,
    denominator text,
    direction   text NOT NULL CHECK (direction IN ('higher_is_better', 'lower_is_better', 'neutral')),
    tolerance   double precision NOT NULL,   -- guardrail non-inferiority margin (relative)
    display     text NOT NULL,
    type        text NOT NULL CHECK (type IN ('count', 'proportion', 'heavy_tailed', 'ratio')),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- Which code and which run produced a results row. NULL for rows loaded
-- before phase 15. run_date + input_fingerprint identify the pipeline_runs
-- row (migration 0006) when the row came from the Airflow pipeline; the
-- analysis CLI leaves input_fingerprint NULL.
ALTER TABLE results
    ADD COLUMN engine            text,  -- 'sql'
    ADD COLUMN engine_version    text,  -- e.g. 'duckdb 2.0.1'
    ADD COLUMN sql_version       text,  -- sha256 prefix of analysis/sql/*.sql
    ADD COLUMN run_date          date,  -- the run that wrote the row
    ADD COLUMN input_fingerprint text;
