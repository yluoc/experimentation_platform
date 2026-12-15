import { expect, test, type APIRequestContext } from "@playwright/test";

// Screenshots for the README (docs/screenshots/). `make dashboard-e2e` runs them on
// the `make demo` database; 08 needs a guardrail-killed experiment in the same database.
const OUT = "../docs/screenshots";

// Real datasets (phase 11): the imported experiments `make demo` registers.
// First, so the list is taken before the ramp test adds `ramp_demo`.
test("real datasets: imported experiments", async ({ page, request }) => {
  const exps = (await (await request.get("/api/experiments")).json()) as { id: number; key: string; source: string }[];
  const byKey = new Map(exps.filter((e) => e.source === "imported").map((e) => [e.key, e.id]));
  test.skip(byKey.size === 0, "no imported experiments; run `make demo` (real datasets) first");
  await page.goto("/#/");
  await expect(page.getByText("imported").first()).toBeVisible();
  await page.screenshot({ path: `${OUT}/09-datasets-list.png`, fullPage: true });
  if (byKey.has("hillstrom")) {
    await page.goto(`/#/experiments/${byKey.get("hillstrom")}/scorecard`);
    await expect(page.getByText("Spend per customer ($)").first()).toBeVisible();
    await page.screenshot({ path: `${OUT}/10-hillstrom-scorecard.png`, fullPage: true });
  }
  if (byKey.has("cookie_cats")) {
    await page.goto(`/#/experiments/${byKey.get("cookie_cats")}/scorecard`);
    await page.getByText(/^Advanced/).click(); // phase 15: CUPED lives in the Advanced section
    await expect(page.getByTestId("cuped-na")).toContainText("CUPED not applicable");
    await page.screenshot({ path: `${OUT}/11-cookie-cats-cuped-na.png`, fullPage: true });
  }
});

// Phase 15 (v2 scorecard): direction-aware colours and CI bars, the Advanced
// section open, and the "How this was computed" panel.
test("v2 scorecard: direction, Advanced, provenance", async ({ page, request }) => {
  const exps = (await (await request.get("/api/experiments")).json()) as { id: number; key: string }[];
  const id = (k: string) => exps.find((e) => e.key === k)?.id;
  test.skip(!id("hillstrom") || !id("criteo_uplift"), "run `make demo` (real datasets) first");
  await page.goto(`/#/experiments/${id("hillstrom")}/scorecard`);
  await expect(page.getByTestId("row-spend-mens_email").getByTestId("ci-bar")).toBeVisible();
  await page.screenshot({ path: `${OUT}/12-v2-scorecard-direction.png`, fullPage: true });
  await page.getByText(/^Advanced/).click();
  await expect(page.getByTestId("adv-spend-mens_email")).toBeVisible();
  await page.screenshot({ path: `${OUT}/13-v2-advanced-section.png`, fullPage: true });
  await page.goto(`/#/experiments/${id("criteo_uplift")}/scorecard`);
  await page.getByText("How this was computed").click();
  await expect(page.getByTestId("prov-engine")).toContainText("duckdb");
  await page.getByTestId("provenance").scrollIntoViewIfNeeded();
  await page.screenshot({ path: `${OUT}/14-v2-how-computed.png`, fullPage: true });
});

// A running experiment in its own layer, created through the admin API once
// and reused on later runs.
async function rampDemo(req: APIRequestContext): Promise<{ id: number; key: string }> {
  const key = "ramp_demo";
  const exps = await (await req.get("/api/admin/experiments")).json();
  const found = exps.find((e: { key: string }) => e.key === key);
  if (found && found.status === "running") return { id: found.id, key };
  const layers = await (await req.get("/api/admin/layers")).json();
  let layer = layers.find((l: { key: string }) => l.key === "dashboard-demo");
  if (!layer) {
    layer = await (await req.post("/api/admin/layers", { data: { key: "dashboard-demo", description: "phase 6 e2e" } })).json();
  }
  let e = found;
  if (!e) {
    const res = await req.post("/api/admin/experiments", {
      data: {
        key,
        layer_id: layer.id,
        owner: "dashboard-e2e",
        primary_metric: "sessions",
        variants: [
          { key: "control", is_control: true, split: { start: 0, end: 5000 } },
          { key: "treatment", is_control: false, split: { start: 5000, end: 10000 } },
        ],
        allocation: [{ start: 0, end: 2000 }],
      },
    });
    expect(res.status()).toBe(201);
    e = await res.json();
  }
  expect((await req.post(`/api/admin/experiments/${e.id}/start`)).status()).toBe(200);
  return { id: e.id, key };
}

test("admin: unsafe ramp is blocked with the API's message", async ({ page, request }) => {
  const { key } = await rampDemo(request);
  await page.goto("/#/admin");
  const input = page.getByLabel(`allocation of ${key}`);
  await expect(input).toHaveValue("0-2000");
  await input.fill("0-1000"); // ramp down: re-randomises units
  await page.getByRole("row", { name: new RegExp(key) }).getByRole("button", { name: "Ramp" }).click();
  const alert = page.getByRole("row", { name: new RegExp(key) }).getByRole("alert");
  await expect(alert).toContainText("409");
  await expect(alert).toContainText("unsafe change to a running experiment");
  await page.screenshot({ path: `${OUT}/07-admin-unsafe-ramp.png`, fullPage: true });
});

// Real-time guardrails: the newest experiment stopped by guardrail-bot
// (`make guardrail-demo` or `make guardrail-bench` creates them).
test("live health: auto-kill timeline", async ({ page, request }) => {
  const exps = await (await request.get("/api/admin/experiments?status=stopped")).json();
  const killed = [];
  for (const e of exps as { id: number; key: string }[]) {
    if (!e.key.startsWith("gr-demo-") && !e.key.startsWith("gr-ttk-")) continue;
    const live = await (await request.get(`/api/experiments/${e.id}/live`)).json();
    if (live.timeline.some((t: { kind: string }) => t.kind === "kill") && live.windows.length > 0) killed.push(e.id);
  }
  test.skip(killed.length === 0, "no guardrail-killed experiment; run `make guardrail-demo` first");
  const id = Math.max(...killed);
  await page.goto(`/#/experiments/${id}/live`);
  await expect(page.getByTestId("timeline")).toContainText("guardrail-bot");
  await expect(page.getByTestId("checks")).toContainText("error_rate");
  await page.waitForTimeout(500);
  await page.screenshot({ path: `${OUT}/08-live-health-autokill.png`, fullPage: true });
});
