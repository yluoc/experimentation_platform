-- Stage 3: per-unit metric values, stored only on the days they change.
--
-- In:  metrics (stage 1), exposure_table (stage 2), spec_experiments,
--      spec_metrics, metric_catalog, raw_metrics (stage 0).
-- Out: analysis_metrics(experiment_id, metric): the metrics to compute;
--      unit_pre(experiment_id, unit_type, unit_id): units with pre-period data;
--      unit_metrics(experiment_id, unit_type, unit_id, variant, metric, kind,
--                   day, y, b, included).
--
-- A unit's value of a metric at snapshot day d is cumulative: the sum of its
-- events with t0 <= ts < min(d + 1, end_ts). It only changes on days with
-- events, so instead of one row per unit and day (a grid, as v1 had) this stage
-- keeps one row per unit, metric and *change day*:
--   - y: the cumulative numerator (the metric itself for mean metrics);
--   - b: for mean metrics the pre-period covariate X (the same raw metric
--     summed over [pre_start, started_at), 0 if none; DESIGN.md §9, D9),
--     for ratio metrics the cumulative denominator;
--   - included: false from the unit's exit_day on (seen in two variants).
-- Change days are the entry day, every day with an event, and the exit day.
-- A unit with neither events nor pre-period data for a metric contributes 0
-- to every sum and has no rows; it is still counted in n (stage 4).
-- A value holds until the unit's next change day.

-- The metrics each experiment needs: its own, plus the mean metric named
-- after every raw input of them. mSPRT's τ (analysis.results._pre_scale)
-- reads the pre-period means of those.
CREATE OR REPLACE TABLE analysis_metrics AS
SELECT DISTINCT experiment_id, metric FROM (
    SELECT experiment_id, metric FROM spec_metrics
    UNION ALL
    SELECT sm.experiment_id, c.numerator FROM spec_metrics AS sm JOIN metric_catalog AS c USING (metric)
    UNION ALL
    SELECT sm.experiment_id, c.denominator FROM spec_metrics AS sm JOIN metric_catalog AS c USING (metric)
    WHERE c.denominator IS NOT NULL
);

-- Which raw metric feeds each side of each metric: 'y' numerator, 'd' denominator.
CREATE OR REPLACE TABLE metric_inputs AS
SELECT am.experiment_id, am.metric, c.kind, c.numerator AS raw, 'y' AS side
FROM analysis_metrics AS am JOIN metric_catalog AS c USING (metric)
UNION ALL
SELECT am.experiment_id, am.metric, c.kind, c.denominator, 'd'
FROM analysis_metrics AS am JOIN metric_catalog AS c USING (metric)
WHERE c.kind = 'ratio';

-- Metric events of exposed units, with the experiment's windows.
CREATE OR REPLACE TABLE unit_events AS
SELECT u.experiment_id, u.unit_type, u.unit_id, m.metric_name AS raw, m.ts, m.value,
       u.t0, s.started_at, s.pre_start, s.end_ts
FROM metrics AS m
JOIN exposure_table AS u USING (unit_type, unit_id)
JOIN spec_experiments AS s USING (experiment_id)
WHERE m.metric_name IN (SELECT name FROM raw_metrics);

-- Units with any raw metric event in the pre-period (has_pre; drives n_no_pre).
CREATE OR REPLACE TABLE unit_pre AS
SELECT DISTINCT experiment_id, unit_type, unit_id
FROM unit_events
WHERE ts >= pre_start AND ts < started_at;

-- Pre-period covariate X of each mean metric.
CREATE OR REPLACE TABLE unit_covariates AS
SELECT e.experiment_id, e.unit_type, e.unit_id, i.metric, fsum(e.value) AS x
FROM unit_events AS e
JOIN metric_inputs AS i ON i.experiment_id = e.experiment_id AND i.raw = e.raw
WHERE i.kind = 'mean' AND i.side = 'y' AND e.ts >= e.pre_start AND e.ts < e.started_at
GROUP BY ALL;

-- Daily sums after first exposure, per metric side.
CREATE OR REPLACE TABLE unit_metric_days AS
SELECT e.experiment_id, e.unit_type, e.unit_id, i.metric, CAST(e.ts AS DATE) AS day,
       fsum(e.value) FILTER (WHERE i.side = 'y') AS dy,
       fsum(e.value) FILTER (WHERE i.side = 'd') AS dd
FROM unit_events AS e
JOIN metric_inputs AS i ON i.experiment_id = e.experiment_id AND i.raw = e.raw
WHERE e.ts >= e.t0 AND e.ts < e.end_ts
GROUP BY ALL;

CREATE OR REPLACE TABLE unit_metrics AS
WITH active AS (  -- (unit, metric) pairs with any data
    SELECT experiment_id, unit_type, unit_id, metric FROM unit_metric_days
    UNION
    SELECT experiment_id, unit_type, unit_id, metric FROM unit_covariates
),
change_days AS (
    SELECT experiment_id, unit_type, unit_id, metric, day, dy, dd FROM unit_metric_days
    UNION ALL
    SELECT a.experiment_id, a.unit_type, a.unit_id, a.metric, u.entry_day, NULL, NULL
    FROM active AS a JOIN exposure_table AS u USING (experiment_id, unit_type, unit_id)
    UNION ALL
    SELECT a.experiment_id, a.unit_type, a.unit_id, a.metric, u.exit_day, NULL, NULL
    FROM active AS a JOIN exposure_table AS u USING (experiment_id, unit_type, unit_id)
    WHERE u.exit_day IS NOT NULL
),
per_day AS (
    SELECT experiment_id, unit_type, unit_id, metric, day,
           fsum(coalesce(dy, 0.0)) AS dy, fsum(coalesce(dd, 0.0)) AS dd
    FROM change_days
    GROUP BY ALL
)
SELECT d.experiment_id, d.unit_type, d.unit_id, u.variant, d.metric, c.kind, d.day,
       fsum(d.dy) OVER w AS y,
       CASE c.kind WHEN 'mean' THEN coalesce(x.x, 0.0) ELSE fsum(d.dd) OVER w END AS b,
       (u.exit_day IS NULL OR d.day < u.exit_day) AS included
FROM per_day AS d
JOIN exposure_table AS u USING (experiment_id, unit_type, unit_id)
JOIN metric_catalog AS c USING (metric)
LEFT JOIN unit_covariates AS x USING (experiment_id, unit_type, unit_id, metric)
WINDOW w AS (
    PARTITION BY d.experiment_id, d.unit_type, d.unit_id, d.metric
    ORDER BY d.day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
);
