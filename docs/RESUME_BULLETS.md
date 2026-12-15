# Resume bullets

Three versions of one bullet, each leading with a different strength. Every number is in the README results tables, which link each one to its raw output in `docs/results/` (checked by `make docs-check`).

1. **Leads with the SDK.** Built a Go feature-flag/A/B SDK (20.3M evaluations/sec/core, local evaluation, 0 allocations; config pushed to SDKs in 15.8 ms p99) with Kafka exposure logging, SQL analysis on Airflow and a React results dashboard. Used it to A/B test surge-pricing rules end to end: 40,000 simulated riders, with the injected −2 pp conversion and +8% fare effects recovered inside their 95% CIs.

2. **Leads with SQL and correctness.** Built the analysis engine of an A/B platform as plain DuckDB SQL stages with a numpy stats layer (Welch, delta method, CUPED, SRM, mSPRT), replacing PySpark: full Criteo (14.68M events) went from 155.4 s to 6.7 s. It matches an independent pandas/scipy analysis of three public A/B datasets on every field (max relative difference 1.68e-13). It holds a 0.041 [0.032, 0.050] false-positive rate over 2,000 simulated A/A tests. Built on a Go feature-flag SDK with Kafka exposure logging, Airflow and a React dashboard, and used to A/B test pricing rules end to end.

3. **Leads with operations.** Deployed a Go/Python experimentation platform (feature-flag SDK, Kafka → Parquet, DuckDB SQL analysis on Airflow, React dashboard) to Kubernetes (k3d, Helm) with Prometheus/Grafana monitoring. A deliberately failed pipeline run fired its alert in 25 s and reached the on-call webhook in 41 s, each alert with a runbook. Removing PySpark and the JRE cut the analysis image from 2.1 GB to 997 MB and its fixable HIGH/CRITICAL findings from 83 to 0, and the end-to-end demo from 218 s to 147 s.
