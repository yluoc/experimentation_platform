import { render, screen } from "@testing-library/react";
import type { Provenance as P } from "../api";
import { Provenance } from "./Provenance";

const p: P = {
  window_start: "2026-11-16",
  window_end: "2026-11-22",
  run_date: "2026-11-22",
  engine: "sql",
  engine_version: "duckdb 2.0.1",
  sql_version: "abc123def456",
  input_fingerprint: "0123456789abcdef0123",
  produced_by: {
    run_date: "2026-11-22",
    status: "success",
    trigger: "backfill",
    run_id: "backfill__1",
    engine: "sql",
    input_fingerprint: "0123456789abcdef0123",
    started_at: "2026-12-14T08:00:00Z",
    finished_at: "2026-12-14T08:00:20Z",
  },
  last_run: null,
  sql_files: "https://example.test/sql",
};

describe("Provenance", () => {
  it("shows window, run, engine, fingerprint, producing run and a link to the SQL", () => {
    render(<Provenance p={p} />);
    expect(screen.getByTestId("prov-window").textContent).toContain("2026-11-16 → 2026-11-22");
    expect(screen.getByTestId("prov-engine").textContent).toContain("sql (duckdb 2.0.1), SQL version abc123def456");
    expect(screen.getByTestId("prov-fingerprint").textContent).toBe("0123456789abcdef");
    expect(screen.getByTestId("prov-produced-by").textContent).toContain("success");
    expect(screen.getByTestId("prov-produced-by").textContent).toContain("backfill run for 2026-11-22");
    expect(screen.getByTestId("prov-last-run").textContent).toBe("none recorded");
    expect(screen.getByRole("link").getAttribute("href")).toBe("https://example.test/sql");
  });
  it("says when rows predate provenance", () => {
    render(<Provenance p={{ ...p, run_date: null, engine: null, input_fingerprint: null, produced_by: null }} />);
    expect(screen.getByTestId("prov-run-date").textContent).toContain("loaded before provenance");
    expect(screen.getByTestId("prov-engine").textContent).toBe("–");
  });
});
