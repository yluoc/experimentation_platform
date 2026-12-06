// Types and client for the results API (resultsapi/, Go) and the admin API it
// proxies (assignment/admin). Numbers that are undefined (control rows, NaN)
// arrive as null.

export type Num = number | null;

export interface Effect {
  basis: "cuped" | "raw";
  rel_effect: Num;
  rel_ci_low: Num;
  rel_ci_high: Num;
  p_value: Num;
  direction: "positive" | "negative" | "neutral";
}

export interface Trust {
  status: "trusted" | "untrusted" | "pending" | "no_results";
  reasons: string[];
  srm_flag: boolean;
  srm_p_value: Num;
}

export interface Freshness {
  latest_as_of: string | null;
  expected_as_of: string | null;
  lag_days: number;
  stale: boolean;
}

export interface Headline {
  variant: string;
  metric: string;
  effect: Effect;
  always_valid_p: Num;
}

export interface Summary {
  id: number;
  key: string;
  status: "draft" | "running" | "stopped" | "unregistered";
  owner: string;
  layer: string;
  description: string;
  hypothesis: string;
  primary_metric: string;
  guardrails: string[];
  started_at: string | null;
  stopped_at: string | null;
  days_running: number;
  /** "imported": a real dataset replayed into the platform (read-only). */
  source: "native" | "imported";
  trust: Trust;
  freshness: Freshness;
  untrusted: boolean;
  headline: Headline[];
}

export interface Row {
  as_of: string;
  variant: string;
  is_control: boolean;
  metric: string;
  metric_kind: "mean" | "ratio";
  metric_role: "primary" | "secondary" | "guardrail";
  n: number;
  mean: Num;
  control_n: number | null;
  control_mean: Num;
  abs_effect: Num;
  rel_effect: Num;
  rel_ci_low: Num;
  rel_ci_high: Num;
  p_value: Num;
  cuped_mean: Num;
  cuped_control_mean: Num;
  cuped_rel_effect: Num;
  cuped_rel_ci_low: Num;
  cuped_rel_ci_high: Num;
  cuped_p_value: Num;
  variance_reduction: Num;
  decision_basis: "cuped" | "raw" | null;
  p_value_bh: Num;
  always_valid_p: Num;
  srm_p_value: Num;
  srm_flag: boolean;
  guardrail_status: "PASS" | "FAIL" | "INCONCLUSIVE" | null;
  alpha: number;
  trust_status: "trusted" | "untrusted" | null;
}

export interface ResultsResponse {
  experiment: Summary;
  as_of: string | null;
  as_of_dates: string[];
  trust: Trust;
  rows: Row[];
}

export interface TimeseriesPoint {
  as_of: string;
  variant: string;
  n: number;
  control_n: number | null;
  rel_effect: Num;
  rel_ci_low: Num;
  rel_ci_high: Num;
  p_value: Num;
  cuped_rel_effect: Num;
  cuped_rel_ci_low: Num;
  cuped_rel_ci_high: Num;
  cuped_p_value: Num;
  always_valid_p: Num;
  srm_flag: boolean;
}

export interface TimeseriesResponse {
  experiment_id: number;
  metric: string;
  metric_kind: string;
  metric_role: string;
  alpha: number;
  metrics: string[];
  points: TimeseriesPoint[];
}

export interface ExposureDay {
  as_of: string;
  variant: string;
  units: number;
  new_units: number;
  share: Num;
  day_share: Num;
}

export interface HealthResponse {
  experiment_id: number;
  trust: Trust;
  freshness: Freshness;
  computed_at: string | null;
  variants: { key: string; is_control: boolean; expected_share: number }[];
  exposures: ExposureDay[];
  srm: { as_of: string; p_value: Num; flag: boolean }[];
}

export interface LiveWindow {
  window_start: string;
  variant: string;
  new_units: number;
  requests: number;
  errors: number;
  crashes: number;
  error_rate: Num;
  latency_p99_ms: Num;
}

export interface LiveCheck {
  check: string;
  status: "ok" | "insufficient_data" | "triggered" | "incident";
  value: Num;
  p_value: Num;
  window_start: string;
  updated_at: string;
  detail: Record<string, unknown>;
}

export interface LiveEvent {
  ts: string;
  source: "guardrails" | "audit";
  kind: string;
  actor?: string;
  check?: string;
  config_version?: number;
  detail?: Record<string, unknown> | null;
}

export interface LiveResponse {
  experiment_id: number;
  status: string;
  auto_kill_enabled: boolean;
  dry_run: boolean;
  minutes: number;
  windows: LiveWindow[];
  checks: LiveCheck[];
  timeline: LiveEvent[];
}

// ---- admin API (assignment service, via /api/admin) ----

export interface Range {
  start: number;
  end: number;
}

export interface Layer {
  id: number;
  key: string;
  description: string;
}

export interface AdminVariant {
  key: string;
  is_control: boolean;
  split: Range;
  payload?: unknown;
}

export interface ExperimentInput {
  key: string;
  layer_id: number;
  owner: string;
  description?: string;
  hypothesis?: string;
  primary_metric: string;
  guardrails?: string[];
  variants: AdminVariant[];
  allocation: Range[];
  targeting?: unknown;
}

export interface AdminExperiment extends ExperimentInput {
  id: number;
  status: "draft" | "running" | "stopped";
  started_at: string | null;
  stopped_at: string | null;
  source?: "native" | "imported";
}

/** An HTTP error with the server's own message (e.g. a 409 from a ramp). */
export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
  ) {
    super(message);
  }
}

async function call<T>(
  method: string,
  path: string,
  body?: unknown,
): Promise<T> {
  const res = await fetch(path, {
    method,
    headers:
      body === undefined ? undefined : { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await res.text();
  let data: unknown = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = null;
  }
  if (!res.ok) {
    const msg =
      data && typeof data === "object" && "error" in data
        ? String((data as { error: unknown }).error)
        : text;
    throw new ApiError(res.status, msg || res.statusText);
  }
  return data as T;
}

export const api = {
  experiments: () => call<Summary[]>("GET", "/api/experiments"),
  results: (id: number, asOf?: string) =>
    call<ResultsResponse>(
      "GET",
      `/api/experiments/${id}/results${asOf ? `?as_of=${asOf}` : ""}`,
    ),
  timeseries: (id: number, metric?: string) =>
    call<TimeseriesResponse>(
      "GET",
      `/api/experiments/${id}/timeseries${metric ? `?metric=${encodeURIComponent(metric)}` : ""}`,
    ),
  health: (id: number) =>
    call<HealthResponse>("GET", `/api/experiments/${id}/health`),
  live: (id: number, minutes = 60) =>
    call<LiveResponse>("GET", `/api/experiments/${id}/live?minutes=${minutes}`),

  layers: () => call<Layer[]>("GET", "/api/admin/layers"),
  createLayer: (key: string, description: string) =>
    call<Layer>("POST", "/api/admin/layers", { key, description }),
  adminExperiments: () =>
    call<AdminExperiment[]>("GET", "/api/admin/experiments"),
  createExperiment: (e: ExperimentInput) =>
    call<AdminExperiment>("POST", "/api/admin/experiments", e),
  start: (id: number) =>
    call<AdminExperiment>("POST", `/api/admin/experiments/${id}/start`),
  stop: (id: number) =>
    call<AdminExperiment>("POST", `/api/admin/experiments/${id}/stop`),
  ramp: (id: number, allocation: Range[]) =>
    call<AdminExperiment>("POST", `/api/admin/experiments/${id}/ramp`, {
      allocation,
    }),
};
