-- Stage 0: the parameter tables.
--
-- In:  nothing. analysis/sqlengine.py fills these tables with bound
--      parameters (never string formatting) from the experiment registry
--      (analysis/spec.py) and the metric catalogue (analysis/metrics.py, the
--      single source of truth for metric definitions).
-- Out: spec_experiments, spec_variants, spec_metrics, metric_catalog,
--      raw_metrics.
--
-- Every timestamp in the engine is a UTC TIMESTAMP (no time zone), and every
-- date is a UTC calendar day, like the sink's date= partitions.

-- One row per experiment with at least one snapshot on or before the run date.
CREATE OR REPLACE TABLE spec_experiments (
    experiment_id BIGINT PRIMARY KEY,
    unit_type     VARCHAR NOT NULL,
    started_at    TIMESTAMP NOT NULL,  -- start of the analysis window
    end_ts        TIMESTAMP NOT NULL,  -- exclusive end of the last snapshot's window
    pre_start     TIMESTAMP NOT NULL,  -- start of the pre-period [pre_start, started_at)
    last_as_of    DATE NOT NULL,       -- last snapshot day (run date, or the day before the stop)
    ord           INTEGER NOT NULL     -- registry order
);

CREATE OR REPLACE TABLE spec_variants (
    experiment_id BIGINT NOT NULL,
    variant       VARCHAR NOT NULL,
    weight        DOUBLE NOT NULL,     -- configured split share (not normalized)
    is_control    BOOLEAN NOT NULL,
    ord           INTEGER NOT NULL,    -- registry order
    PRIMARY KEY (experiment_id, variant)
);

-- The analysis metrics each experiment reports, in registry order.
CREATE OR REPLACE TABLE spec_metrics (
    experiment_id BIGINT NOT NULL,
    metric        VARCHAR NOT NULL,
    ord           INTEGER NOT NULL,
    PRIMARY KEY (experiment_id, metric)
);

-- analysis.metrics.METRICS: mean metric = per-unit sum of `numerator`;
-- ratio metric = Σ numerator / Σ denominator over units.
CREATE OR REPLACE TABLE metric_catalog (
    metric      VARCHAR PRIMARY KEY,
    kind        VARCHAR NOT NULL CHECK (kind IN ('mean', 'ratio')),
    numerator   VARCHAR NOT NULL,
    denominator VARCHAR,
    ord         INTEGER NOT NULL
);

-- analysis.metrics.RAW_METRICS: metric_name values the analysis reads.
CREATE OR REPLACE TABLE raw_metrics (name VARCHAR PRIMARY KEY);
