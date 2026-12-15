import { execFileSync } from "node:child_process";
import { expect, test } from "@playwright/test";
import { num, pct, pval } from "../src/numfmt";

// Phase 15: every number the scorecard shows for the three real datasets
// equals the Postgres results table. The test reads the table with psql (not
// through the results API it is checking) and the page, and compares them.
const db = process.env.DATABASE_URL ?? "postgres://abp:abp@localhost:5432/abp_demo";
const DATASETS = ["hillstrom", "cookie_cats", "criteo_uplift"];

interface DbRow {
  experiment_id: number;
  variant: string;
  metric: string;
  control_mean: number | null;
  mean: number | null;
  rel_effect: number | null;
  rel_ci_low: number | null;
  rel_ci_high: number | null;
  p_value: number | null;
}

function latestRows(key: string): DbRow[] {
  const sql = `SELECT coalesce(json_agg(r), '[]') FROM (
      SELECT experiment_id, variant, metric, control_mean, mean, rel_effect, rel_ci_low, rel_ci_high, p_value
      FROM results WHERE experiment_key = '${key}' AND NOT is_control
        AND as_of_date = (SELECT max(as_of_date) FROM results WHERE experiment_key = '${key}')) r`;
  const out = execFileSync("psql", [db, "-X", "-q", "-tA", "-c", sql], { encoding: "utf8" });
  // Postgres json writes NaN as the string "NaN"; the API and the page show it as "–".
  return (JSON.parse(out) as DbRow[]).map((r) => {
    const fix = (v: unknown) => (typeof v === "number" && Number.isFinite(v) ? v : null);
    return {
      ...r,
      control_mean: fix(r.control_mean),
      mean: fix(r.mean),
      rel_effect: fix(r.rel_effect),
      rel_ci_low: fix(r.rel_ci_low),
      rel_ci_high: fix(r.rel_ci_high),
      p_value: fix(r.p_value),
    };
  });
}

for (const key of DATASETS) {
  test(`scorecard numbers equal the results table: ${key}`, async ({ page }) => {
    const rows = latestRows(key);
    test.skip(rows.length === 0, `no results for ${key}; run \`make demo\` first`);
    await page.goto(`/#/experiments/${rows[0].experiment_id}/scorecard`);
    await expect(page.getByRole("heading", { name: "Primary metric" })).toBeVisible();
    let compared = 0;
    for (const r of rows) {
      const tr = page.getByTestId(`row-${r.metric}-${r.variant}`);
      await expect(tr, `${key} ${r.metric}/${r.variant} is shown`).toBeVisible();
      const want = {
        "control-mean": num(r.control_mean),
        "treatment-mean": num(r.mean),
        lift: pct(r.rel_effect),
        ci: `[${pct(r.rel_ci_low)}, ${pct(r.rel_ci_high)}]`,
        p: pval(r.p_value),
      };
      for (const [id, text] of Object.entries(want)) {
        await expect(tr.getByTestId(id), `${key} ${r.metric}/${r.variant} ${id}`).toHaveText(text);
        compared++;
      }
    }
    // Every treatment row of the table is on the page, and no other.
    await expect(page.locator('[data-testid^="row-"]')).toHaveCount(rows.length);
    console.log(`${key}: ${rows.length} rows, ${compared} numbers equal the results table`);
  });
}
