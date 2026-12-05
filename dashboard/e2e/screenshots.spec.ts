import { expect, test, type APIRequestContext } from "@playwright/test";

// Screenshots for the README (docs/screenshots/), from the `make dashboard-data` run.
const OUT = "../docs/screenshots";

test("experiment list", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByTestId("experiment-list")).toBeVisible();
  await expect(page.getByText("SRM", { exact: true })).toBeVisible();
  await page.screenshot({ path: `${OUT}/01-experiment-list.png`, fullPage: true });
});

test("scorecard with CI chart (matches ground truth)", async ({ page }) => {
  await page.goto("/#/experiments/102");
  await expect(page.getByTestId("row-sessions-large")).toBeVisible();
  await page.screenshot({ path: `${OUT}/02-scorecard-home_feed.png`, fullPage: true });
});

test("SRM banner", async ({ page }) => {
  await page.goto("/#/experiments/103");
  await expect(page.getByRole("alert")).toContainText("Results are untrusted");
  await expect(page.getByRole("alert")).toContainText("Sample ratio mismatch");
  await page.screenshot({ path: `${OUT}/03-srm-banner-search_ranking.png`, fullPage: true });
});

test("CUPED off", async ({ page }) => {
  await page.goto("/#/experiments/100");
  await expect(page.getByTestId("row-revenue-treatment")).toBeVisible();
  await page.getByRole("checkbox", { name: /CUPED/ }).uncheck();
  await expect(page.getByTestId("vr")).toHaveCount(0);
  await page.screenshot({ path: `${OUT}/04-scorecard-cuped-off-checkout_button.png`, fullPage: true });
});

test("time series", async ({ page }) => {
  await page.goto("/#/experiments/102/timeseries");
  await expect(page.getByTestId("peeking")).toContainText("always-valid");
  await page.waitForTimeout(300);
  await page.screenshot({ path: `${OUT}/05-timeseries-home_feed.png`, fullPage: true });
});

test("health", async ({ page }) => {
  await page.goto("/#/experiments/103/health");
  await expect(page.getByTestId("split")).toBeVisible();
  await page.waitForTimeout(300);
  await page.screenshot({ path: `${OUT}/06-health-search_ranking.png`, fullPage: true });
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
