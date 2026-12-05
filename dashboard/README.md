# dashboard

React + TypeScript + Vite + Recharts. Pages: experiment list, experiment detail
(scorecard, time series, health), admin. See docs/DESIGN.md §14.

```bash
make dashboard-install     # npm ci (Node from ~/.local/opt/node/bin, or NODE_BIN=...)
make run-resultsapi &      # results API on :8091 (Vite proxies /api to it)
make run-assignment &      # admin API on :8090 (the results API proxies /api/admin to it)
make dashboard             # dev server on http://localhost:5173
make test-dashboard        # tsc + Vitest component tests
make dashboard-e2e         # Playwright smoke test + screenshots (needs make up and make dashboard-data)
```

Production build: `npm run build`, then `resultsapi -static dashboard/dist` serves
the UI and the API from one origin.
