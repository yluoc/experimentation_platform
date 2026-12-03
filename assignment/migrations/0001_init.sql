-- 0001_init: core config schema. See docs/DESIGN.md "Data model".
-- Applied by deploy/migrate.sh inside a single transaction.

-- Needed for EXCLUDE constraints that mix equality (=) and range overlap (&&).
CREATE EXTENSION IF NOT EXISTS btree_gist;

-- Bucket ranges are half-open [start, end) within [0, 10000).
CREATE DOMAIN bucket_range AS int4range
    CHECK (
        NOT isempty(VALUE)
        AND lower_inc(VALUE) AND NOT upper_inc(VALUE)
        AND lower(VALUE) >= 0 AND upper(VALUE) <= 10000
    );

-- A layer is one hash space. Experiments in the same layer are mutually
-- exclusive; experiments in different layers are independent.
CREATE TABLE layers (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    key         text NOT NULL UNIQUE CHECK (key ~ '^[a-z0-9][a-z0-9_.-]{0,62}$'),
    -- Random, immutable. bucket = xxhash64(salt || ':' || unit_id) % 10000
    salt        text NOT NULL UNIQUE,
    description text NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE experiments (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    key            text NOT NULL UNIQUE CHECK (key ~ '^[a-z0-9][a-z0-9_.-]{0,62}$'),
    layer_id       bigint NOT NULL REFERENCES layers (id),
    -- Random, immutable, never reused. Variant split hash:
    -- xxhash64(salt || ':' || unit_id) % 10000
    salt           text NOT NULL UNIQUE,
    unit_type      text NOT NULL DEFAULT 'user_id',
    -- draft -> running -> stopped. A stopped experiment is never restarted;
    -- re-running means a new experiment with a new salt.
    status         text NOT NULL DEFAULT 'draft'
                   CHECK (status IN ('draft', 'running', 'stopped')),
    owner          text NOT NULL,
    description    text NOT NULL DEFAULT '',
    hypothesis     text NOT NULL DEFAULT '',
    primary_metric text,
    started_at     timestamptz,
    stopped_at     timestamptz,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    CHECK ((status = 'draft') = (started_at IS NULL)),
    CHECK ((status = 'stopped') = (stopped_at IS NOT NULL)),
    -- Target for the composite FK from allocations.
    UNIQUE (id, layer_id)
);
CREATE INDEX experiments_layer_status_idx ON experiments (layer_id, status);

-- Variants split the experiment hash space. The ranges of one experiment's
-- variants must be disjoint (enforced here) and cover [0, 10000) (checked by
-- the admin API at start, since a constraint cannot express full coverage).
-- Splits are frozen once the experiment is running.
CREATE TABLE variants (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    experiment_id bigint NOT NULL REFERENCES experiments (id) ON DELETE CASCADE,
    key           text NOT NULL CHECK (key ~ '^[a-z0-9][a-z0-9_.-]{0,62}$'),
    is_control    boolean NOT NULL DEFAULT false,
    split         bucket_range NOT NULL,
    -- Flag parameters returned to the caller.
    payload       jsonb NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (experiment_id, key),
    EXCLUDE USING gist (experiment_id WITH =, split WITH &&)
);
CREATE UNIQUE INDEX variants_one_control_idx ON variants (experiment_id) WHERE is_control;

-- Allocations: the layer buckets an experiment owns. Ramping up adds rows;
-- rows are never shrunk or deleted while the experiment runs. When the
-- experiment stops, released_at is set and the buckets become free again.
-- layer_id is denormalised so the EXCLUDE constraint can guarantee that no
-- two live allocations in one layer overlap (= mutual exclusion).
CREATE TABLE allocations (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    experiment_id bigint NOT NULL,
    layer_id      bigint NOT NULL,
    buckets       bucket_range NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    released_at   timestamptz,
    FOREIGN KEY (experiment_id, layer_id)
        REFERENCES experiments (id, layer_id) ON DELETE CASCADE,
    EXCLUDE USING gist (layer_id WITH =, buckets WITH &&) WHERE (released_at IS NULL)
);
CREATE INDEX allocations_experiment_idx ON allocations (experiment_id);

-- One targeting rule tree per experiment, stored as the protojson form of
-- abplatform.v1.TargetingGroup. No row means "everyone eligible".
-- Frozen once the experiment is running (see DECISIONS.md).
CREATE TABLE targeting_rules (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    experiment_id bigint NOT NULL UNIQUE REFERENCES experiments (id) ON DELETE CASCADE,
    rule          jsonb NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

-- A holdout is a fixed slice of units, chosen by its own hash, that receives
-- the default experience for every experiment it covers.
CREATE TABLE holdouts (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    key         text NOT NULL UNIQUE CHECK (key ~ '^[a-z0-9][a-z0-9_.-]{0,62}$'),
    salt        text NOT NULL UNIQUE,
    unit_type   text NOT NULL DEFAULT 'user_id',
    -- Units with xxhash64(salt || ':' || unit_id) % 10000 in this range are held out.
    buckets     bucket_range NOT NULL,
    description text NOT NULL DEFAULT '',
    active      boolean NOT NULL DEFAULT true,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE holdout_experiments (
    holdout_id    bigint NOT NULL REFERENCES holdouts (id) ON DELETE CASCADE,
    experiment_id bigint NOT NULL REFERENCES experiments (id) ON DELETE CASCADE,
    PRIMARY KEY (holdout_id, experiment_id)
);
CREATE INDEX holdout_experiments_experiment_idx ON holdout_experiments (experiment_id);

-- Every publish writes one immutable snapshot. version is assigned as
-- max(version) + 1 while holding an exclusive lock on this table, so versions
-- are gap-free and commit in version order (a sequence would allow a later
-- version to commit before an earlier one, and a watcher could skip it).
CREATE TABLE config_versions (
    version         bigint PRIMARY KEY CHECK (version > 0),
    -- Serialized abplatform.v1.ConfigSnapshot, exactly as sent to SDKs.
    snapshot        bytea NOT NULL,
    snapshot_sha256 bytea NOT NULL CHECK (length(snapshot_sha256) = 32),
    published_at    timestamptz NOT NULL DEFAULT now(),
    published_by    text NOT NULL,
    summary         text NOT NULL DEFAULT ''
);

CREATE FUNCTION config_versions_immutable() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'config_versions is append-only (attempted % on version %)',
        TG_OP, OLD.version;
END;
$$;

CREATE TRIGGER config_versions_no_update_delete
    BEFORE UPDATE OR DELETE ON config_versions
    FOR EACH ROW EXECUTE FUNCTION config_versions_immutable();

-- Who changed what. Written in the same transaction as the change and the
-- snapshot it produced.
CREATE TABLE audit_log (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ts             timestamptz NOT NULL DEFAULT now(),
    actor          text NOT NULL,
    action         text NOT NULL,
    entity_type    text NOT NULL,
    entity_id      bigint,
    before         jsonb,
    after          jsonb,
    config_version bigint REFERENCES config_versions (version)
);
CREATE INDEX audit_log_entity_idx ON audit_log (entity_type, entity_id, ts);
