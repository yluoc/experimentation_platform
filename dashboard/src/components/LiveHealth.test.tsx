import { render, screen } from "@testing-library/react";
import type { LiveResponse } from "../api";
import { LiveHealth } from "./LiveHealth";

const live: LiveResponse = {
  experiment_id: 105,
  status: "stopped",
  auto_kill_enabled: true,
  dry_run: false,
  minutes: 60,
  windows: [
    {
      window_start: "2026-12-05T22:56:00Z",
      variant: "control",
      new_units: 100,
      requests: 3000,
      errors: 30,
      crashes: 1,
      error_rate: 0.01,
      latency_p99_ms: 160,
    },
    {
      window_start: "2026-12-05T22:56:00Z",
      variant: "treatment",
      new_units: 98,
      requests: 3000,
      errors: 150,
      crashes: 0,
      error_rate: 0.05,
      latency_p99_ms: 165,
    },
  ],
  checks: [
    {
      check: "error_rate",
      status: "triggered",
      value: 0.0031,
      p_value: 0.0049,
      window_start: "2026-12-05T22:57:00Z",
      updated_at: "2026-12-05T22:57:34Z",
      detail: {},
    },
    {
      check: "latency_p99",
      status: "insufficient_data",
      value: null,
      p_value: null,
      window_start: "2026-12-05T22:57:00Z",
      updated_at: "2026-12-05T22:57:34Z",
      detail: {},
    },
    {
      check: "error_rate_max",
      status: "incident",
      value: 0.058,
      p_value: null,
      window_start: "2026-12-05T22:57:00Z",
      updated_at: "2026-12-05T22:57:34Z",
      detail: {},
    },
  ],
  timeline: [
    {
      ts: "2026-12-05T22:57:34.064Z",
      source: "audit",
      kind: "experiment.stop",
      actor: "guardrail-bot",
      config_version: 3,
      detail: {
        check: "error_rate",
        numbers: { delta: 0.0031, p_always_valid: 0.0049 },
      },
    },
    {
      ts: "2026-12-05T22:57:34.049Z",
      source: "guardrails",
      kind: "kill",
      actor: "guardrail-bot",
      check: "error_rate",
      config_version: 3,
      detail: {
        numbers: { delta: 0.0031, n_treatment: 30368, rate_control: null },
      },
    },
    {
      ts: "2026-12-05T22:56:30Z",
      source: "audit",
      kind: "experiment.start",
      actor: "smoke",
    },
  ],
};

describe("LiveHealth", () => {
  it("shows a badge per check with its status", () => {
    render(<LiveHealth l={live} />);
    const checks = screen.getByTestId("checks").textContent ?? "";
    expect(checks).toContain("error_rate: TRIGGERED · p 0.0049");
    expect(checks).toContain("latency_p99: not enough data");
    expect(checks).toContain("error_rate_max: platform incident");
  });
  it("renders the kill timeline newest first, with the numbers", () => {
    render(<LiveHealth l={live} />);
    const rows = screen.getByTestId("timeline").querySelectorAll("tbody tr");
    expect(rows).toHaveLength(3);
    expect(rows[0].textContent).toContain(
      "stopped by guardrail-bot (config v3)",
    );
    expect(rows[1].textContent).toContain(
      "auto-kill: error_rate triggered; experiment stopped (config v3)",
    );
    expect(rows[1].textContent).toContain("n_treatment 30370");
    expect(rows[1].textContent).not.toContain("rate_control");
    expect(rows[2].textContent).toContain("started by smoke");
  });
  it("explains an empty panel", () => {
    render(
      <LiveHealth
        l={{ ...live, windows: [], checks: [], timeline: [], dry_run: true }}
      />,
    );
    expect(screen.getByText(/No closed 1-minute windows yet/)).toBeTruthy();
    expect(screen.getByText(/No guardrail evaluations yet/)).toBeTruthy();
    expect(screen.getByText(/dry run/)).toBeTruthy();
  });
});
