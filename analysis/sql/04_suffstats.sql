-- Stage 4: sufficient statistics per (experiment, variant, metric, as-of day).
--
-- In:  exposure_table, unit_pre, unit_metrics, analysis_metrics (stages 2-3),
--      spec_experiments, metric_catalog (stage 0).
-- Out: suffstats (the columns the v1 engine had, so validation/fastpath.py matches):
--      experiment_id, variant, metric, kind, as_of_date, n, n_multi_variant,
--      n_no_pre, sum_y, sum_y2, sum_x, sum_x2, sum_xy, sum_d, sum_d2, sum_yd.
--
-- Over the units included in snapshot d (first exposure on or before d, not
-- yet seen in a second variant):
--   n                 units
--   n_no_pre          of them, units without pre-period data
--   n_multi_variant   units excluded because they were seen in two variants
--   mean metrics:     Σy, Σy², Σx, Σx², Σxy  (x = pre-period covariate)
--   ratio metrics:    Σy, Σy², Σd, Σd², Σyd  (y/d = numerator/denominator)
-- A snapshot whose units are all excluded has n = 0 and NULL sums.
--
-- Method: each unit adds, on each of its change days, the difference between
-- its new and its previous contribution (0 before entry and after exit). The
-- sums at day d are the running totals of those differences up to d. Float
-- sums use fsum (compensated summation), so the result barely depends on the
-- order DuckDB's threads add rows in (D76).

CREATE OR REPLACE TABLE suffstats AS
WITH grid AS (  -- every snapshot day of each (experiment, variant) that has units
    SELECT r.experiment_id, r.variant, CAST(t.d AS DATE) AS as_of_date
    FROM (
        SELECT u.experiment_id, u.variant, min(u.entry_day) AS first_day, any_value(s.last_as_of) AS last_day
        FROM exposure_table AS u
        JOIN spec_experiments AS s USING (experiment_id)
        GROUP BY u.experiment_id, u.variant
    ) AS r,
    generate_series(CAST(r.first_day AS TIMESTAMP), CAST(r.last_day AS TIMESTAMP), INTERVAL 1 DAY) AS t(d)
),
unit_flags AS (
    SELECT u.experiment_id, u.variant, u.entry_day, u.exit_day,
           CASE WHEN p.unit_id IS NULL THEN 1 ELSE 0 END AS no_pre
    FROM exposure_table AS u
    LEFT JOIN unit_pre AS p USING (experiment_id, unit_type, unit_id)
),
count_changes AS (
    SELECT experiment_id, variant, entry_day AS day, 1 AS dn, no_pre AS dno_pre, 0 AS dmulti
    FROM unit_flags
    UNION ALL
    SELECT experiment_id, variant, exit_day, -1, -no_pre, 1
    FROM unit_flags WHERE exit_day IS NOT NULL
),
counts AS (
    SELECT g.experiment_id, g.variant, g.as_of_date,
           sum(coalesce(c.dn, 0)) OVER w AS n,
           sum(coalesce(c.dno_pre, 0)) OVER w AS n_no_pre,
           sum(coalesce(c.dmulti, 0)) OVER w AS n_multi_variant
    FROM grid AS g
    LEFT JOIN (
        SELECT experiment_id, variant, day, sum(dn) AS dn, sum(dno_pre) AS dno_pre, sum(dmulti) AS dmulti
        FROM count_changes GROUP BY ALL
    ) AS c ON c.experiment_id = g.experiment_id AND c.variant = g.variant AND c.day = g.as_of_date
    WINDOW w AS (PARTITION BY g.experiment_id, g.variant ORDER BY g.as_of_date
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
),
contributions AS (
    SELECT experiment_id, unit_type, unit_id, variant, metric, day,
           CASE WHEN included THEN y ELSE 0.0 END AS cy,
           CASE WHEN included THEN y * y ELSE 0.0 END AS cy2,
           CASE WHEN included THEN b ELSE 0.0 END AS cb,
           CASE WHEN included THEN b * b ELSE 0.0 END AS cb2,
           CASE WHEN included THEN y * b ELSE 0.0 END AS cyb
    FROM unit_metrics
),
unit_deltas AS (
    SELECT experiment_id, variant, metric, day,
           cy  - lag(cy,  1, 0.0) OVER u AS dy,
           cy2 - lag(cy2, 1, 0.0) OVER u AS dy2,
           cb  - lag(cb,  1, 0.0) OVER u AS db,
           cb2 - lag(cb2, 1, 0.0) OVER u AS db2,
           cyb - lag(cyb, 1, 0.0) OVER u AS dyb
    FROM contributions
    WINDOW u AS (PARTITION BY experiment_id, unit_type, unit_id, metric ORDER BY day)
),
daily AS (
    SELECT experiment_id, variant, metric, day,
           fsum(dy) AS dy, fsum(dy2) AS dy2, fsum(db) AS db, fsum(db2) AS db2, fsum(dyb) AS dyb
    FROM unit_deltas GROUP BY ALL
),
sums AS (
    SELECT g.experiment_id, g.variant, am.metric, g.as_of_date,
           fsum(coalesce(d.dy,  0.0)) OVER w AS sy,
           fsum(coalesce(d.dy2, 0.0)) OVER w AS sy2,
           fsum(coalesce(d.db,  0.0)) OVER w AS sb,
           fsum(coalesce(d.db2, 0.0)) OVER w AS sb2,
           fsum(coalesce(d.dyb, 0.0)) OVER w AS syb
    FROM grid AS g
    JOIN analysis_metrics AS am USING (experiment_id)
    LEFT JOIN daily AS d
      ON d.experiment_id = g.experiment_id AND d.variant = g.variant
     AND d.metric = am.metric AND d.day = g.as_of_date
    WINDOW w AS (PARTITION BY g.experiment_id, g.variant, am.metric ORDER BY g.as_of_date
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
)
SELECT s.experiment_id, s.variant, s.metric, c.kind, s.as_of_date,
       CAST(k.n AS BIGINT) AS n,
       CAST(k.n_multi_variant AS BIGINT) AS n_multi_variant,
       CAST(k.n_no_pre AS BIGINT) AS n_no_pre,
       CASE WHEN k.n > 0 THEN s.sy END AS sum_y,
       CASE WHEN k.n > 0 THEN s.sy2 END AS sum_y2,
       CASE WHEN k.n > 0 AND c.kind = 'mean' THEN s.sb END AS sum_x,
       CASE WHEN k.n > 0 AND c.kind = 'mean' THEN s.sb2 END AS sum_x2,
       CASE WHEN k.n > 0 AND c.kind = 'mean' THEN s.syb END AS sum_xy,
       CASE WHEN k.n > 0 AND c.kind = 'ratio' THEN s.sb END AS sum_d,
       CASE WHEN k.n > 0 AND c.kind = 'ratio' THEN s.sb2 END AS sum_d2,
       CASE WHEN k.n > 0 AND c.kind = 'ratio' THEN s.syb END AS sum_yd
FROM sums AS s
JOIN counts AS k USING (experiment_id, variant, as_of_date)
JOIN metric_catalog AS c USING (metric);
