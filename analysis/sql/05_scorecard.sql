-- Stage 5: the scorecard, every variant against control.
--
-- In:  suffstats (stage 4), spec_variants, spec_metrics, metric_catalog (stage 0).
-- Out: scorecard, one row per (experiment, as-of day, reported metric,
--      variant), with the closed-form arithmetic of DESIGN.md §9:
--        n, control_n, n_multi_variant, n_no_pre     unit counts
--        group_n                                     the variant's suffstats n (NULL: no row)
--        mean, control_mean                          per-unit mean, or ratio Σy/Σd
--        abs_effect, se, df, stat                    Δ, SE(Δ), Welch df (NULL = normal), Δ/SE
--        rel_effect, rel_se                          relative lift and its delta-method SE
--        srm_chi2, srm_df                            χ² goodness of fit of the unit counts
-- Distribution functions (p-values, quantiles for the CIs, the
-- χ² survival function) are not in DuckDB; analysis/sqlengine.py applies
-- them with scipy (D71). CUPED, mSPRT and BH are computed there too, by
-- analysis/stats, from the suffstats sums.
--
-- The formulas follow analysis/stats, the reference this SQL is tested
-- against, down to the order of operations:
--   mean metrics (Welch):  s² = max(Σy² − Σy·ȳ, 0)/(n − 1),  v = s²/n
--   ratio metrics (delta): R = Σy/Σd,
--                          v = max((s_y² − 2R·s_yd + R²·s_d²) / (n·d̄²), 0)
--   both:  Δ = m_t − m_c,  SE = √(v_t + v_c),
--          L = m_t/m_c − 1,  SE(L) = √(v_t/m_c² + m_t²·v_c/m_c⁴)
--   Welch df = (v_t + v_c)² / (v_t²/(n_t − 1) + v_c²/(n_c − 1)); NULL if the
--   denominator is 0. Ratio metrics use the normal distribution (df NULL).
-- A comparison exists only when both groups can be estimated: n >= 2 for
-- mean metrics; for ratio metrics n >= 2 and Σd ≠ 0.

CREATE OR REPLACE TABLE scorecard_cells AS
WITH looks AS (  -- snapshot days with any suffstats row
    SELECT DISTINCT experiment_id, as_of_date FROM suffstats
),
cells AS (
    SELECT l.experiment_id, l.as_of_date, sm.metric, sm.ord AS metric_ord, c.kind,
           v.variant, v.ord AS variant_ord, v.is_control, v.weight
    FROM looks AS l
    JOIN spec_metrics AS sm USING (experiment_id)
    JOIN metric_catalog AS c USING (metric)
    JOIN spec_variants AS v USING (experiment_id)
),
units AS (  -- unit counts are the same on every metric's row
    SELECT DISTINCT experiment_id, variant, as_of_date, n, n_multi_variant, n_no_pre FROM suffstats
),
moments AS (
    SELECT c.*,
           coalesce(u.n, 0) AS n_units,
           coalesce(u.n_multi_variant, 0) AS n_multi_variant,
           coalesce(u.n_no_pre, 0) AS n_no_pre,
           s.n AS group_n,
           CASE WHEN s.n > 0 THEN s.sum_y / s.n END AS mean_y,
           CASE WHEN s.n >= 2 THEN greatest(s.sum_y2 - s.sum_y * (s.sum_y / s.n), 0.0) / (s.n - 1) END AS var_y,
           CASE WHEN s.n > 0 THEN s.sum_d / s.n END AS mean_d,
           CASE WHEN s.n >= 2 THEN greatest(s.sum_d2 - s.sum_d * (s.sum_d / s.n), 0.0) / (s.n - 1) END AS var_d,
           CASE WHEN s.n >= 2 THEN (s.sum_yd - s.sum_d * s.sum_y / s.n) / (s.n - 1) END AS cov_yd,
           CASE WHEN s.n >= 2 AND s.sum_d <> 0 THEN s.sum_y / s.sum_d END AS ratio,
           s.sum_d
    FROM cells AS c
    LEFT JOIN units AS u USING (experiment_id, variant, as_of_date)
    LEFT JOIN suffstats AS s USING (experiment_id, variant, as_of_date, metric)
),
estimates AS (  -- the estimate m and its sampling variance v of each variant
    SELECT *,
           CASE kind
               WHEN 'mean' THEN CASE WHEN group_n >= 2 THEN mean_y END
               ELSE ratio
           END AS m,
           CASE kind
               WHEN 'mean' THEN CASE WHEN group_n >= 2 THEN var_y / group_n END
               ELSE CASE WHEN ratio IS NOT NULL
                         THEN greatest((var_y - 2 * ratio * cov_yd + ratio * ratio * var_d)
                                       / (group_n * mean_d ** 2), 0.0) END
           END AS v
    FROM moments
),
paired AS (
    SELECT t.*,
           c.group_n AS c_group_n, c.mean_y AS c_mean_y, c.ratio AS c_ratio,
           c.m AS m_c, c.v AS v_c, c.n_units AS control_n,
           NOT t.is_control AND t.v IS NOT NULL AND c.v IS NOT NULL AS has_comparison
    FROM estimates AS t
    JOIN estimates AS c
      ON c.experiment_id = t.experiment_id AND c.as_of_date = t.as_of_date
     AND c.metric = t.metric AND c.is_control
),
compared AS (
    SELECT *,
           CASE WHEN has_comparison THEN m - m_c END AS abs_effect,
           CASE WHEN has_comparison THEN sqrt(v + v_c) END AS se,
           CASE WHEN has_comparison AND kind = 'mean'
                     AND v * v / (group_n - 1) + v_c * v_c / (c_group_n - 1) <> 0
                THEN (v + v_c) ** 2 / (v * v / (group_n - 1) + v_c * v_c / (c_group_n - 1))
           END AS df,
           CASE WHEN has_comparison AND m_c <> 0 THEN m / m_c - 1 END AS rel_effect,
           CASE WHEN has_comparison AND m_c <> 0
                THEN sqrt(v / m_c ** 2 + m ** 2 * v_c / m_c ** 4) END AS rel_se
    FROM paired
)
SELECT experiment_id, as_of_date, metric, metric_ord, kind, variant, variant_ord, is_control, weight,
       n_units AS n, control_n, n_multi_variant, n_no_pre, group_n,
       CASE kind
           WHEN 'mean' THEN mean_y
           ELSE CASE WHEN group_n > 0 THEN ratio END
       END AS mean,
       CASE kind
           WHEN 'mean' THEN CASE WHEN group_n > 0 AND c_group_n >= 2 THEN c_mean_y END
           ELSE CASE WHEN c_group_n > 0 THEN c_ratio END
       END AS control_mean,
       abs_effect, se, df,
       CASE WHEN se > 0 THEN abs_effect / se END AS stat,
       rel_effect, rel_se
FROM compared;

-- SRM (DESIGN.md §9): E_k = N·w_k/Σw, χ² = Σ (O_k − E_k)²/E_k, df = K − 1,
-- over the analysed unit counts of the registered variants. NULL when N = 0.
-- The float sums are ordered by the registry's variant order, so the result
-- does not depend on how DuckDB's threads split the rows (D76).
CREATE OR REPLACE TABLE srm AS
WITH counts AS (
    SELECT DISTINCT experiment_id, as_of_date, variant, variant_ord, weight, n FROM scorecard_cells
),
totals AS (
    SELECT experiment_id, as_of_date, sum(n) AS total,
           sum(weight ORDER BY variant_ord) AS total_w, count(*) AS k
    FROM counts GROUP BY ALL
)
SELECT experiment_id, as_of_date,
       CASE WHEN any_value(t.total) > 0
            THEN sum((c.n - t.total * c.weight / t.total_w) ** 2 / (t.total * c.weight / t.total_w)
                     ORDER BY c.variant_ord)
       END AS srm_chi2,
       any_value(t.k) - 1 AS srm_df
FROM counts AS c JOIN totals AS t USING (experiment_id, as_of_date)
GROUP BY experiment_id, as_of_date;

CREATE OR REPLACE TABLE scorecard AS
SELECT c.*, s.srm_chi2, s.srm_df
FROM scorecard_cells AS c JOIN srm AS s USING (experiment_id, as_of_date);
