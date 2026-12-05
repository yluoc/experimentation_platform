import { defineConfig } from "@playwright/test";

// `make dashboard-e2e` builds bin/resultsapi and bin/assignment-server and
// the dashboard (dist/), then this starts both servers on spare ports against
// $DATABASE_URL (the compose Postgres, loaded by `make dashboard-data`).
const db = process.env.DATABASE_URL ?? "postgres://abp:abp@localhost:5432/abplatform";
const ADMIN = 18090;
const API = 18091;

export default defineConfig({
  testDir: "e2e",
  timeout: 30_000,
  workers: 1,
  reporter: [["list"]],
  use: { baseURL: `http://127.0.0.1:${API}`, viewport: { width: 1280, height: 900 } },
  webServer: [
    {
      command: `../bin/assignment-server -http 127.0.0.1:${ADMIN} -grpc 127.0.0.1:19095 -db ${db}`,
      url: `http://127.0.0.1:${ADMIN}/healthz`,
      reuseExistingServer: false,
    },
    {
      command: `../bin/resultsapi -http 127.0.0.1:${API} -static dist -admin http://127.0.0.1:${ADMIN} -db ${db}`,
      url: `http://127.0.0.1:${API}/api/healthz`,
      reuseExistingServer: false,
    },
  ],
});
