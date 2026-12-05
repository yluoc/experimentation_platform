import type { TimeseriesPoint } from "../api";
import { peeking, peekingText } from "./Timeseries";

function pt(as_of: string, p: number, avp: number): TimeseriesPoint {
  return {
    as_of, variant: "treatment", n: 1, control_n: 1, rel_effect: 0, rel_ci_low: 0, rel_ci_high: 0, p_value: p,
    cuped_rel_effect: null, cuped_rel_ci_low: null, cuped_rel_ci_high: null, cuped_p_value: null,
    always_valid_p: avp, srm_flag: false,
  };
}

describe("peeking", () => {
  it("calls out a naive dip below alpha that does not hold at the planned end", () => {
    const k = peeking([pt("d1", 0.2, 1), pt("d2", 0.03, 0.6), pt("d3", 0.04, 0.5), pt("d4", 0.12, 0.5)], 0.05, false);
    expect(k).toMatchObject({ naiveFirst: "d2", naiveDays: 2, validFirst: null, finalNaive: 0.12, days: 4 });
    const s = peekingText(k, 0.05);
    expect(s).toContain('"significant" on 2 of 4 days, first on d2');
    expect(s).toContain("false call");
    expect(s).toContain("never went below α = 0.05");
  });
  it("reports when the always-valid p-value crossed", () => {
    const k = peeking([pt("d1", 0.04, 0.8), pt("d2", 0.001, 0.03)], 0.05, false);
    expect(peekingText(k, 0.05)).toMatch(/first on d1\. The always-valid .* first went below α = 0.05 on d2/);
  });
  it("says so when nothing crossed", () => {
    expect(peekingText(peeking([pt("d1", 0.5, 1)], 0.05, false), 0.05)).toContain("never went below");
  });
});
