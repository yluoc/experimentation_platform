-- 0002_results: analysis results, one row per (experiment, variant, metric,
-- as_of_date). Written by the analysis engine (analysis/store.py), read by the
-- results API. Columns mirror analysis/results.py RESULT_COLUMNS; see
-- docs/DESIGN.md §9 for the definitions.
--
-- experiment_id is deliberately not a foreign key: simulated experiments
-- (phase 2/4) are analysed without being registered in this database.

CREATE TABLE results (
    experiment_id      bigint NOT NULL,
    experiment_key     text NOT NULL,
    variant            text NOT NULL,
    is_control         boolean NOT NULL,
    metric             text NOT NULL,
    metric_kind        text NOT NULL CHECK (metric_kind IN ('mean', 'ratio')),
    metric_role        text NOT NULL CHECK (metric_role IN ('primary', 'secondary', 'guardrail')),
    as_of_date         date NOT NULL,
    n                  bigint NOT NULL,
    mean               double precision,
    control_n          bigint,
    control_mean       double precision,
    -- Raw comparison against control (Welch for means, delta method for ratios).
    abs_effect         double precision,
    abs_ci_low         double precision,
    abs_ci_high        double precision,
    rel_effect         double precision,
    rel_ci_low         double precision,
    rel_ci_high        double precision,
    p_value            double precision,
    -- CUPED-adjusted comparison (mean metrics only).
    cuped_mean         double precision,
    cuped_control_mean double precision,
    cuped_abs_effect   double precision,
    cuped_abs_ci_low   double precision,
    cuped_abs_ci_high  double precision,
    cuped_rel_effect   double precision,
    cuped_rel_ci_low   double precision,
    cuped_rel_ci_high  double precision,
    cuped_p_value      double precision,
    cuped_theta        double precision,
    variance_reduction double precision,
    -- 'cuped' or 'raw': which comparison p_value_bh and guardrail_status use.
    decision_basis     text CHECK (decision_basis IN ('cuped', 'raw')),
    p_value_bh         double precision,   -- secondary metrics only
    always_valid_p     double precision,   -- mSPRT, raw estimate
    msprt_tau2         double precision,
    srm_p_value        double precision,
    srm_flag           boolean NOT NULL,
    guardrail_status   text CHECK (guardrail_status IN ('PASS', 'FAIL', 'INCONCLUSIVE')),
    n_multi_variant    bigint NOT NULL,     -- units excluded for being in >1 variant
    n_no_pre           bigint NOT NULL,     -- units without pre-period data
    alpha              double precision NOT NULL,
    computed_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (experiment_id, variant, metric, as_of_date)
);
CREATE INDEX results_experiment_date_idx ON results (experiment_id, as_of_date);
