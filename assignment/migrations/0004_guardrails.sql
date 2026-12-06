-- 0004_guardrails: real-time guardrails and auto-kill (extension A).
-- See docs/DESIGN.md §16 and DECISIONS.md D52-D58.

-- Per-experiment safety switches. Auto-kill is opt-in; dry_run logs what the
-- guardrail bot would do and takes no action. Neither is part of the
-- published config (SDKs never see them), so changing them publishes nothing.
ALTER TABLE experiments
    ADD COLUMN auto_kill_enabled boolean NOT NULL DEFAULT false,
    ADD COLUMN dry_run           boolean NOT NULL DEFAULT false;

-- Structured reason for an action (e.g. why the guardrail bot stopped an
-- experiment: check, numbers, thresholds).
ALTER TABLE audit_log ADD COLUMN reason jsonb;

-- Guardrail checks. experiment_id NULL rows are the defaults applied to every
-- experiment; a row for an experiment with the same name overrides the
-- default (or disables it with enabled = false).
--
-- type and the meaning of threshold:
--   rate_increase     metric rate (per request) treatment - control > threshold
--                     (absolute, e.g. 0.002 = +0.2 pp) and always-valid p < alpha
--   percentile_ratio  p99(treatment) / p99(control) > threshold in
--                     persistence_windows consecutive 1-minute windows
--   absolute_max      treatment rate over the last persistence_windows windows
--                     > threshold (no statistics)
--   srm               anytime-valid Dirichlet-multinomial test of new units
--                     per variant against the split, p < alpha
-- min_sample: requests per arm (rate_increase: cumulative; percentile_ratio:
-- per window; absolute_max: over the windows), or new units (srm).
CREATE TABLE guardrails (
    id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    experiment_id       bigint REFERENCES experiments (id) ON DELETE CASCADE,
    name                text NOT NULL CHECK (name ~ '^[a-z0-9][a-z0-9_.-]{0,62}$'),
    metric              text NOT NULL CHECK (metric IN ('error', 'crash', 'latency_ms', 'exposure')),
    type                text NOT NULL
                        CHECK (type IN ('rate_increase', 'percentile_ratio', 'absolute_max', 'srm')),
    threshold           double precision NOT NULL DEFAULT 0 CHECK (threshold >= 0),
    alpha               double precision NOT NULL DEFAULT 0.01 CHECK (alpha > 0 AND alpha < 1),
    min_sample          bigint NOT NULL DEFAULT 0 CHECK (min_sample >= 0),
    persistence_windows int NOT NULL DEFAULT 1 CHECK (persistence_windows BETWEEN 1 AND 60),
    action              text NOT NULL CHECK (action IN ('alert', 'auto_kill')),
    enabled             boolean NOT NULL DEFAULT true,
    UNIQUE NULLS NOT DISTINCT (experiment_id, name)
);

INSERT INTO guardrails (experiment_id, name, metric, type, threshold, alpha, min_sample, persistence_windows, action) VALUES
    (NULL, 'error_rate',     'error',      'rate_increase',    0.002, 0.01,  1000, 1, 'auto_kill'),
    (NULL, 'crash_rate',     'crash',      'rate_increase',    0.001, 0.01,  1000, 1, 'auto_kill'),
    (NULL, 'latency_p99',    'latency_ms', 'percentile_ratio', 1.5,   0.01,   200, 3, 'auto_kill'),
    (NULL, 'error_rate_max', 'error',      'absolute_max',     0.05,  0.01,   500, 5, 'auto_kill'),
    (NULL, 'srm',            'exposure',   'srm',              0,     0.001,  100, 1, 'alert');

-- One row per (experiment, check) per event-time minute, written by the
-- guardrail job (upserted, so a replay after a restart rewrites the same rows).
CREATE TABLE guardrail_status (
    experiment_id bigint NOT NULL REFERENCES experiments (id) ON DELETE CASCADE,
    check_name    text NOT NULL,
    window_start  timestamptz NOT NULL,
    status        text NOT NULL CHECK (status IN ('ok', 'insufficient_data', 'triggered', 'incident')),
    value         double precision,
    p_value       double precision,
    detail        jsonb NOT NULL DEFAULT '{}'::jsonb,
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (experiment_id, check_name, window_start)
);

-- Closed 1-minute windows per (experiment, variant), for the live panel.
CREATE TABLE guardrail_windows (
    experiment_id  bigint NOT NULL REFERENCES experiments (id) ON DELETE CASCADE,
    variant        text NOT NULL,
    window_start   timestamptz NOT NULL,
    new_units      bigint NOT NULL,
    requests       bigint NOT NULL,
    errors         bigint NOT NULL,
    crashes        bigint NOT NULL,
    latency_p99_ms double precision,
    PRIMARY KEY (experiment_id, variant, window_start)
);

-- What the guardrail bot did. A kill row is inserted before the stop call
-- (stop_status 'pending'), so a crash between the two is retried on restart
-- and the unique index makes repeated triggers produce one kill.
CREATE TABLE guardrail_actions (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    experiment_id     bigint REFERENCES experiments (id) ON DELETE CASCADE,
    check_name        text NOT NULL,
    action            text NOT NULL
                      CHECK (action IN ('alert', 'kill', 'would_kill', 'kill_suppressed', 'incident_alert', 'circuit_open')),
    detected_at       timestamptz NOT NULL DEFAULT now(),
    event_time        timestamptz,
    detail            jsonb NOT NULL DEFAULT '{}'::jsonb,
    stop_status       text CHECK (stop_status IN ('pending', 'done', 'failed')),
    stop_requested_at timestamptz,
    stop_completed_at timestamptz,
    config_version    bigint,
    error             text
);
CREATE UNIQUE INDEX guardrail_actions_one_kill_idx ON guardrail_actions (experiment_id) WHERE action = 'kill';
CREATE INDEX guardrail_actions_experiment_idx ON guardrail_actions (experiment_id, detected_at);

-- The guardrail job's state and the Kafka offsets it covers, written in one
-- transaction, so a restart resumes exactly where the state left off.
CREATE TABLE guardrail_checkpoints (
    job        text PRIMARY KEY,
    offsets    jsonb NOT NULL,
    state      bytea NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
