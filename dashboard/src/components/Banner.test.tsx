import { render, screen } from "@testing-library/react";
import { fresh, trusted } from "../test/fixtures";
import { Banner, TrustBadge, untrustedReasons } from "./Banner";

const srm = { status: "untrusted" as const, reasons: ["srm"], srm_flag: true, srm_p_value: 3.3e-10 };
const stale = { latest_as_of: "2026-11-27", expected_as_of: "2026-11-29", lag_days: 2, stale: true };

describe("untrustedReasons", () => {
  it("is empty for trusted, fresh results", () => {
    expect(untrustedReasons(trusted, fresh)).toEqual([]);
  });
  it("explains an SRM once, with its p-value", () => {
    const r = untrustedReasons(srm, fresh);
    expect(r).toHaveLength(1);
    expect(r[0]).toContain("Sample ratio mismatch (SRM p = 3.3e-10)");
  });
  it("flags SRM from the analysis even before the pipeline checks ran", () => {
    const r = untrustedReasons({ status: "pending", reasons: [], srm_flag: true, srm_p_value: 1e-5 }, fresh);
    expect(r[0]).toContain("Sample ratio mismatch");
  });
  it("reports stale data, and other failed checks by name", () => {
    const r = untrustedReasons({ ...trusted, status: "untrusted", reasons: ["freshness"] }, stale);
    expect(r).toEqual([
      "Data-quality check failed: freshness.",
      "Data is stale: the newest results are for 2026-11-27, expected 2026-11-29 (2 days behind).",
    ]);
  });
});

describe("Banner", () => {
  it("shows a red alert for SRM", () => {
    render(<Banner trust={srm} freshness={fresh} />);
    expect(screen.getByRole("alert").textContent).toMatch(/Results are untrusted.*Sample ratio mismatch/);
  });
  it("shows a red alert for stale data even when the checks passed", () => {
    render(<Banner trust={trusted} freshness={stale} />);
    expect(screen.getByRole("alert").textContent).toContain("Data is stale");
  });
  it("shows nothing for trusted, fresh results", () => {
    const { container } = render(<Banner trust={trusted} freshness={fresh} />);
    expect(container.textContent).toBe("");
  });
  it("shows a yellow note, not an alert, while checks are pending", () => {
    render(<Banner trust={{ ...trusted, status: "pending" }} freshness={fresh} />);
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.getByRole("status").textContent).toContain("have not run");
  });
});

describe("TrustBadge", () => {
  it.each([
    [srm, false, "SRM"],
    [trusted, true, "stale"],
    [{ ...trusted, status: "pending" as const }, false, "checks pending"],
    [{ ...trusted, status: "no_results" as const }, false, "no results"],
    [trusted, false, "OK"],
  ])("%#", (trust, isStale, text) => {
    render(<TrustBadge trust={trust} stale={isStale} />);
    expect(screen.getByText(text)).toBeTruthy();
  });
});
