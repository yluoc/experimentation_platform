// Grafana screenshots of the abplatform dashboard (phase 16), with the
// dashboard's Playwright: NODE_PATH=dashboard/node_modules node deploy/monitoring/screenshot.cjs
// Needs `kubectl -n monitoring port-forward svc/kps-grafana 3000:80`.
const { chromium } = require("playwright");

const GRAFANA = process.env.GRAFANA || "http://localhost:3000";
const OUT = process.env.OUT || "docs/screenshots";
const shots = [
  ["15-grafana-abplatform.png", "/d/abplatform/abplatform?orgId=1&from=now-1h&to=now&kiosk", { full: true }],
  ["16-grafana-alert-firing.png", "/alerting/list?view=list&search=PipelineRunFailed", {}],
  ["17-grafana-pipeline-failed.png", "/d/abplatform/abplatform?orgId=1&from=now-1h&to=now&kiosk", { full: true }],
];

(async () => {
  const browser = await chromium.launch();
  const ctx = await browser.newContext({
    viewport: { width: 1600, height: process.env.HEIGHT ? +process.env.HEIGHT : 1000 },
  });
  const page = await ctx.newPage();
  // The UI ignores basic auth: log in through the form (deploy/monitoring/values.yaml).
  await page.goto(GRAFANA + "/login");
  await page.fill('input[name="user"]', "admin");
  await page.fill('input[name="password"]', "abp");
  await page.click('button[type="submit"]');
  await page.waitForURL((u) => !u.pathname.startsWith("/login"));
  for (const [file, path, opt] of shots) {
    if (process.argv[2] && !file.startsWith(process.argv[2])) continue;
    await page.goto(GRAFANA + path, { waitUntil: "networkidle" });
    // Panels below the fold load lazily: scroll through, then let them draw.
    for (let y = 0; y < 3000; y += 500) { await page.mouse.wheel(0, 500); await page.waitForTimeout(400); }
    await page.mouse.wheel(0, -5000);
    await page.waitForTimeout(8000);
    await page.screenshot({ path: `${OUT}/${file}`, fullPage: false });
    console.log(`${OUT}/${file}`);
  }
  await browser.close();
})().catch((e) => { console.error(e); process.exit(1); });
