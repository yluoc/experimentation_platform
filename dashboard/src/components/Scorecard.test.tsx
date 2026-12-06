import { fireEvent, render, screen, within } from "@testing-library/react";
import { row } from "../test/fixtures";
import { cells, Scorecard, vrDigits } from "./Scorecard";

const rows = [
  row({ is_control: true, variant: "control", rel_effect: null, cuped_rel_effect: null }),
  row(),
  row({
    metric: "ctr",
    metric_kind: "ratio",
    metric_role: "secondary",
    rel_effect: -0.011,
    rel_ci_low: -0.031,
    rel_ci_high: 0.009,
    p_value: 0.28,
    p_value_bh: 0.53,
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
  it("uses the CUPED estimate when on, the raw one when off", () => {
    const on = cells(rows[1], true);
    expect([on.basis, on.lift, on.p, on.direction]).toEqual(["cuped", 0.036, 3.3e-5, "positive"]);
    const off = cells(rows[1], false);
    expect([off.basis, off.lift, off.p, off.direction]).toEqual(["raw", 0.035, 0.06, "neutral"]);
  });
  it("stays raw for ratio metrics, which have no CUPED estimate", () => {
    expect(cells(rows[2], true).basis).toBe("raw");
  });
});

describe("Scorecard", () => {
  it("shows CUPED values and the variance reduction, and raw values when toggled off", () => {
    let cuped = true;
    const onChange = (b: boolean) => (cuped = b);
    const { rerender } = render(<Scorecard rows={rows} cuped={cuped} onCupedChange={onChange} />);
    const primary = screen.getByTestId("row-sessions-treatment");
    expect(within(primary).getByTestId("lift").textContent).toBe("+3.60%");
    expect(within(primary).getByTestId("ci").textContent).toBe("[+1.90%, +5.30%]");
    expect(within(primary).getByTestId("vr").textContent).toBe("42.6%");
    expect(within(screen.getByTestId("row-ctr-treatment")).getByTestId("vr").textContent).toBe("n/a (ratio)");

    fireEvent.click(screen.getByRole("checkbox", { name: /CUPED/ }));
    expect(cuped).toBe(false);
    rerender(<Scorecard rows={rows} cuped={cuped} onCupedChange={onChange} />);
    const raw = screen.getByTestId("row-sessions-treatment");
    expect(within(raw).getByTestId("lift").textContent).toBe("+3.50%");
    expect(within(raw).getByTestId("p").textContent).toBe("0.060");
    expect(screen.queryAllByTestId("vr")).toHaveLength(0);
  });

  it("puts each role in its own section, without the control row", () => {
    render(<Scorecard rows={rows} cuped onCupedChange={() => {}} />);
    expect(screen.getAllByRole("heading").map((h) => h.textContent)).toEqual([
      "Primary metric",
      "Secondary metrics",
      "Guardrails",
    ]);
    expect(screen.queryByTestId("row-sessions-control")).toBeNull();
    expect(screen.getByText("0.530")).toBeTruthy(); // BH-adjusted p of the secondary metric
  });

  it("colours a significant lift by sign, and a guardrail by its verdict", () => {
    render(<Scorecard rows={rows} cuped onCupedChange={() => {}} />);
    expect(within(screen.getByTestId("row-sessions-treatment")).getByTestId("lift").className).toContain("sig-positive");
    expect(within(screen.getByTestId("row-ctr-treatment")).getByTestId("lift").className).toContain("sig-neutral");
    const guard = screen.getByTestId("row-latency_per_session-treatment");
    expect(within(guard).getByTestId("lift").className).toContain("sig-negative"); // +5.6% latency: FAIL
    expect(within(guard).getByText("FAIL")).toBeTruthy();
  });
});

describe("Scorecard on an experiment without pre-period data", () => {
  // Cookie Cats: installs have no history, so analysis leaves the CUPED
  // columns empty for every mean metric (decision_basis "raw").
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
  it("says CUPED is not applicable and shows the raw estimate with the display name", () => {
    render(<Scorecard rows={rs} cuped={true} onCupedChange={() => {}} />);
    expect(screen.getByTestId("cuped-na").textContent).toContain("CUPED not applicable");
    const r = screen.getByTestId("row-active_d7-gate_40");
    expect(within(r).getByTestId("vr").textContent).toBe("n/a (no pre-period)");
    expect(within(r).getByTestId("lift").textContent).toBe("-4.30%");
    expect(r.textContent).toContain("Day-7 retention");
  });
  it("has no such note when CUPED applies", () => {
    render(<Scorecard rows={rows} cuped={true} onCupedChange={() => {}} />);
    expect(screen.queryByTestId("cuped-na")).toBeNull();
  });
});

describe("variance reduction digits", () => {
  it("shows two decimals below 1%", () => {
    expect([vrDigits(0.00043), vrDigits(0.426), vrDigits(null)]).toEqual([2, 1, 1]);
  });
});
