import { fireEvent, render, screen, within } from "@testing-library/react";
import { row } from "../test/fixtures";
import { cells, Scorecard, verdict, vrDigits } from "./Scorecard";

const rows = [
  row({ is_control: true, variant: "control", rel_effect: null, cuped_rel_effect: null }),
  // sessions: raw CI includes 0, CUPED CI above 0
  row(),
  row({
    metric: "ctr",
    metric_kind: "ratio",
    metric_role: "secondary",
    rel_effect: -0.041,
    rel_ci_low: -0.061,
    rel_ci_high: -0.021,
    p_value: 0.001,
    p_value_bh: 0.0053,
    cuped_mean: null,
    cuped_control_mean: null,
    cuped_rel_effect: null,
    cuped_rel_ci_low: null,
    cuped_rel_ci_high: null,
    cuped_p_value: null,
    variance_reduction: null,
    decision_basis: "raw",
  }),
  row({
    metric: "latency_per_session",
    metric_kind: "ratio",
    metric_role: "guardrail",
    rel_effect: 0.056,
    rel_ci_low: 0.053,
    rel_ci_high: 0.058,
    cuped_rel_effect: null,
    guardrail_status: "FAIL",
  }),
];

describe("cells", () => {
  it("uses the CUPED estimate when asked for, the raw one otherwise", () => {
    const on = cells(rows[1], true);
    expect([on.basis, on.lift, on.p, on.direction]).toEqual(["cuped", 0.036, 3.3e-5, "positive"]);
    const off = cells(rows[1], false);
    expect([off.basis, off.lift, off.p, off.direction]).toEqual(["raw", 0.035, 0.06, "neutral"]);
  });
  it("stays raw for ratio metrics, which have no CUPED estimate", () => {
    expect(cells(rows[2], true).basis).toBe("raw");
  });
});

describe("verdict (direction-aware colouring)", () => {
  const up = cells(row({ rel_ci_low: 0.01, rel_ci_high: 0.05 }), false);
  const down = cells(row({ rel_ci_low: -0.05, rel_ci_high: -0.01 }), false);
  const flat = cells(row({ rel_ci_low: -0.01, rel_ci_high: 0.05 }), false);
  it.each([
    [up, "higher_is_better", "good"],
    [down, "higher_is_better", "bad"],
    [up, "lower_is_better", "bad"],
    [down, "lower_is_better", "good"],
    [up, "neutral", "changed"],
    [down, null, "changed"],
    [flat, "higher_is_better", "inconclusive"],
    [flat, "lower_is_better", "inconclusive"],
  ] as const)("%# -> %s %s", (c, dir, want) => {
    expect(verdict(c, dir)).toBe(want);
  });
});

describe("Scorecard", () => {
  it("leads with raw means, lift, CI, a CI bar and p, and no CUPED columns", () => {
    render(<Scorecard rows={rows} />);
    const primary = screen.getByTestId("row-sessions-treatment");
    expect(within(primary).getByTestId("control-mean").textContent).toBe("8.500");
    expect(within(primary).getByTestId("treatment-mean").textContent).toBe("8.800");
    expect(within(primary).getByTestId("lift").textContent).toBe("+3.50%");
    expect(within(primary).getByTestId("ci").textContent).toBe("[-0.20%, +7.20%]");
    expect(within(primary).getByTestId("p").textContent).toBe("0.060");
    expect(within(primary).getByTestId("ci-bar")).toBeTruthy();
    expect(within(primary).queryByTestId("vr")).toBeNull();
  });

  it("colours a lift by the metric's direction, not its sign", () => {
    const rs = [
      ...rows,
      row({ metric: "latency_ms", metric_role: "secondary", rel_ci_low: -0.04, rel_ci_high: -0.01, rel_effect: -0.02 }),
    ];
    render(<Scorecard rows={rs} />);
    const lift = (m: string) => within(screen.getByTestId(`row-${m}-treatment`)).getByTestId("lift").className;
    expect(lift("sessions")).toContain("verdict-inconclusive"); // raw CI includes 0
    expect(lift("ctr")).toContain("verdict-bad"); // CTR down: bad
    expect(lift("latency_ms")).toContain("verdict-good"); // latency down: good
    expect(lift("latency_per_session")).toContain("verdict-bad"); // latency up: bad (and FAIL)
    expect(within(screen.getByTestId("row-latency_per_session-treatment")).getByText("FAIL")).toBeTruthy();
  });

  it("prefers the API's metric_direction over the bundled catalogue", () => {
    const rs = [row({ rel_ci_low: 0.01, rel_ci_high: 0.05, metric_direction: "lower_is_better" })];
    render(<Scorecard rows={rs} />);
    const r = screen.getByTestId("row-sessions-treatment");
    expect(within(r).getByTestId("lift").className).toContain("verdict-bad");
    expect(within(r).getByTestId("direction").textContent).toContain("↓");
  });

  it("puts each role in its own section, without the control row", () => {
    render(<Scorecard rows={rows} />);
    expect(screen.getAllByRole("heading").map((h) => h.textContent)).toEqual([
      "Primary metric",
      "Secondary metrics",
      "Guardrails",
    ]);
    expect(screen.queryByTestId("row-sessions-control")).toBeNull();
  });
});

describe("Advanced section", () => {
  it("is collapsed and holds CUPED, the variance reduction, always-valid p and BH p", () => {
    render(<Scorecard rows={rows} />);
    const adv = screen.getByTestId("advanced") as HTMLDetailsElement;
    expect(adv.open).toBe(false);
    fireEvent.click(within(adv).getByText(/Advanced/));
    const s = within(adv).getByTestId("adv-sessions-treatment");
    expect(within(s).getByTestId("cuped-lift").textContent).toBe("+3.60%");
    expect(within(s).getByTestId("cuped-ci").textContent).toBe("[+1.90%, +5.30%]");
    expect(within(s).getByTestId("cuped-p").textContent).toBe("3.3e-5");
    expect(within(s).getByTestId("vr").textContent).toBe("42.6%");
    expect(within(s).getByTestId("avp").textContent).toBe("0.010");
    const ctr = within(adv).getByTestId("adv-ctr-treatment");
    expect(within(ctr).getByTestId("vr").textContent).toBe("n/a (ratio)");
    expect(within(ctr).getByTestId("cuped-lift").textContent).toBe("–");
    expect(within(ctr).getByTestId("bh").textContent).toBe("0.005");
    expect(within(adv).queryByTestId("cuped-na")).toBeNull(); // CUPED applies here
  });

  // Cookie Cats: installs have no history, so analysis leaves the CUPED
  // columns empty for every mean metric (decision_basis "raw").
  it("says CUPED is not applicable when no mean metric has pre-period data", () => {
    const noCuped = {
      cuped_mean: null,
      cuped_control_mean: null,
      cuped_rel_effect: null,
      cuped_rel_ci_low: null,
      cuped_rel_ci_high: null,
      cuped_p_value: null,
      variance_reduction: null,
      decision_basis: "raw" as const,
    };
    const rs = [
      row({ is_control: true, variant: "gate_30", metric: "active_d7", ...noCuped }),
      row({ variant: "gate_40", metric: "active_d7", rel_effect: -0.043, ...noCuped }),
    ];
    render(<Scorecard rows={rs} />);
    expect(screen.getByTestId("cuped-na").textContent).toContain("CUPED not applicable");
    const r = screen.getByTestId("adv-active_d7-gate_40");
    expect(within(r).getByTestId("vr").textContent).toBe("n/a (no pre-period)");
    expect(within(screen.getByTestId("row-active_d7-gate_40")).getByTestId("lift").textContent).toBe("-4.30%");
    expect(screen.getByTestId("row-active_d7-gate_40").textContent).toContain("Day-7 retention");
  });
});

describe("variance reduction digits", () => {
  it("shows two decimals below 1%", () => {
    expect([vrDigits(0.00043), vrDigits(0.426), vrDigits(null)]).toEqual([2, 1, 1]);
  });
});
