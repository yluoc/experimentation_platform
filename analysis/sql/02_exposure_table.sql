-- Stage 2: the exposure table, one row per (experiment, unit).
--
-- In:  exposures (stage 1), spec_experiments, spec_variants (stage 0).
-- Out: exposure_table(experiment_id, unit_type, unit_id, variant, t0,
--      t_conflict, entry_day, exit_day).
--
-- Only exposures inside the experiment's window [started_at, end_ts), for a
-- registered experiment, unit type and variant, count.
-- - t0 / variant: the first exposure. A tie at the first timestamp is broken
--   by the smaller variant key, so the result is deterministic.
-- - t_conflict: the first exposure in any *other* variant. A unit seen in two
--   variants is counted under its first variant and excluded from every
--   snapshot whose window contains t_conflict, i.e. from exit_day on.
--   A tie at t0 between two variants sets t_conflict = t0: excluded from the
--   start.
-- - entry_day: the first snapshot day that includes the unit (UTC day of t0).

CREATE OR REPLACE TABLE exposure_table AS
WITH in_window AS (
    SELECT x.experiment_id, x.unit_type, x.unit_id, x.ts, x.variant
    FROM exposures AS x
    JOIN spec_experiments AS s USING (experiment_id, unit_type)
    JOIN spec_variants AS v USING (experiment_id, variant)
    WHERE x.ts >= s.started_at AND x.ts < s.end_ts
),
first_exposure AS (
    SELECT experiment_id, unit_type, unit_id, ts AS t0, variant
    FROM in_window
    QUALIFY row_number() OVER (
        PARTITION BY experiment_id, unit_type, unit_id ORDER BY ts, variant
    ) = 1
),
conflict AS (
    SELECT e.experiment_id, e.unit_type, e.unit_id, min(e.ts) AS t_conflict
    FROM in_window AS e
    JOIN first_exposure AS f USING (experiment_id, unit_type, unit_id)
    WHERE e.variant <> f.variant
    GROUP BY ALL
)
SELECT f.experiment_id, f.unit_type, f.unit_id, f.variant, f.t0, c.t_conflict,
       CAST(f.t0 AS DATE) AS entry_day,
       CAST(c.t_conflict AS DATE) AS exit_day
FROM first_exposure AS f
LEFT JOIN conflict AS c USING (experiment_id, unit_type, unit_id);
