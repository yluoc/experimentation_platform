import { fireEvent, render, screen } from "@testing-library/react";
import { afterEach, vi } from "vitest";
import type { AdminExperiment } from "../api";
import { coverage, parseRanges, RampForm, splits } from "./Admin";

const exp: AdminExperiment = {
  id: 104,
  key: "ramp_demo",
  layer_id: 5,
  owner: "o",
  primary_metric: "sessions",
  variants: [],
  allocation: [{ start: 0, end: 2000 }],
  status: "running",
  started_at: "2026-12-05T00:00:00Z",
  stopped_at: null,
};

function mockFetch(status: number, body: unknown) {
  const f = vi.fn(async () => new Response(JSON.stringify(body), { status }));
  vi.stubGlobal("fetch", f);
  return f;
}

afterEach(() => vi.unstubAllGlobals());

describe("RampForm", () => {
  it("shows the API's 409 message when the ramp is unsafe", async () => {
    const msg =
      "unsafe change to a running experiment: bucket 1000 would be removed from the allocation (ramp-down); " +
      "stop this experiment and create a new one (new salt) instead";
    const f = mockFetch(409, { error: msg });
    const done = vi.fn();
    render(<RampForm experiment={exp} onDone={done} />);
    fireEvent.change(screen.getByLabelText("allocation of ramp_demo"), { target: { value: "0-1000" } });
    fireEvent.click(screen.getByRole("button", { name: "Ramp" }));
    expect((await screen.findByRole("alert")).textContent).toBe(`Rejected: 409: ${msg}`);
    expect(f).toHaveBeenCalledWith(
      "/api/admin/experiments/104/ramp",
      expect.objectContaining({ method: "POST", body: JSON.stringify({ allocation: [{ start: 0, end: 1000 }] }) }),
    );
    expect(done).not.toHaveBeenCalled();
  });

  it("confirms a safe ramp", async () => {
    mockFetch(200, { ...exp, allocation: [{ start: 0, end: 3000 }] });
    const done = vi.fn();
    render(<RampForm experiment={exp} onDone={done} />);
    fireEvent.change(screen.getByLabelText("allocation of ramp_demo"), { target: { value: "0-3000" } });
    fireEvent.click(screen.getByRole("button", { name: "Ramp" }));
    expect((await screen.findByText(/Allocation is now/)).textContent).toBe("Allocation is now 0-3000 (30% of layer).");
    expect(done).toHaveBeenCalled();
  });

  it("rejects malformed ranges before calling the API", async () => {
    const f = mockFetch(200, {});
    render(<RampForm experiment={exp} onDone={() => {}} />);
    fireEvent.change(screen.getByLabelText("allocation of ramp_demo"), { target: { value: "0-20000" } });
    fireEvent.click(screen.getByRole("button", { name: "Ramp" }));
    expect((await screen.findByRole("alert")).textContent).toContain("need start < end <= 10000");
    expect(f).not.toHaveBeenCalled();
  });
});

describe("range helpers", () => {
  it("parses and measures bucket ranges", () => {
    expect(parseRanges(" 0-2000, 5000 - 6000 ")).toEqual([
      { start: 0, end: 2000 },
      { start: 5000, end: 6000 },
    ]);
    expect(coverage(parseRanges("0-2000,5000-6000"))).toBe(0.3);
    expect(() => parseRanges("abc")).toThrow(/not a range/);
  });
  it("turns weights into contiguous splits covering all buckets", () => {
    expect(splits([34, 33, 33])).toEqual([
      { start: 0, end: 3400 },
      { start: 3400, end: 6700 },
      { start: 6700, end: 10000 },
    ]);
    expect(() => splits([50, 40])).toThrow(/90%/);
  });
});
