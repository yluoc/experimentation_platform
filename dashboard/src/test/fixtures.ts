import type { Freshness, Row, Trust } from "../api";

export function row(over: Partial<Row> = {}): Row {
  return {
    as_of: "2026-11-29",
    variant: "treatment",
    is_control: false,
    metric: "sessions",
    metric_kind: "mean",
    metric_role: "primary",
    n: 1000,
    mean: 8.8,
    control_n: 1000,
    control_mean: 8.5,
    abs_effect: 0.3,
    rel_effect: 0.035,
    rel_ci_low: -0.002,
    rel_ci_high: 0.072,
    p_value: 0.06,
    cuped_mean: 8.85,
    cuped_control_mean: 8.55,
    cuped_rel_effect: 0.036,
    cuped_rel_ci_low: 0.019,
    cuped_rel_ci_high: 0.053,
    cuped_p_value: 3.3e-5,
    variance_reduction: 0.426,
    decision_basis: "cuped",
    p_value_bh: null,
    always_valid_p: 0.01,
    srm_p_value: 0.48,
    srm_flag: false,
    guardrail_status: null,
    alpha: 0.05,
    trust_status: "trusted",
    ...over,
  };
}

export const trusted: Trust = { status: "trusted", reasons: [], srm_flag: false, srm_p_value: 0.48 };
export const fresh: Freshness = { latest_as_of: "2026-11-29", expected_as_of: "2026-11-29", lag_days: 0, stale: false };
