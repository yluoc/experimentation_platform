# Resume bullets

Three options. Every number appears in the README results table, which links each one to its raw output in `docs/results/`.

1. **Platform + SDK focus.** Built an A/B experimentation platform in Go and Python, with a feature-flag SDK that evaluates locally in 54.1 ns with zero allocations (20.3M evaluations/s on one core). Config changes reach connected SDKs over gRPC in 14.0 ms p50 / 15.8 ms p99, and an idempotent Kafka → Parquet sink writes 779k–789k events/s.

2. **Statistics focus.** Designed the analysis engine for an experimentation platform: DuckDB SQL stages computing sufficient statistics and the scorecard, feeding a numpy stats library with Welch t-tests, delta-method ratio metrics, CUPED, SRM checks and mSPRT always-valid p-values. Validated it with 2,000-run A/A simulations (false-positive rate 0.041, 95% CI [0.032, 0.050], at α = 0.05). CUPED cut variance 43.8% and the users needed for 80% power by 44% (149,848 → 84,177). mSPRT kept the false-positive rate under daily peeking at 0.004, vs 0.173 for naive repeated tests. Replacing PySpark with the SQL engine cut a full-Criteo analysis (14.68M events) from 155.4 s to 6.7 s, with golden files pinning the results.

3. **End-to-end focus.** Built and shipped an end-to-end experimentation platform: a local-evaluation Go SDK (54.1 ns/eval), Kafka → Parquet ingestion (779k events/s), Airflow-orchestrated DuckDB SQL analysis with CUPED and SRM gating, a Go + React results dashboard, Helm/k3d deployment and GitHub Actions CI with a nightly A/A calibration gate. A one-command demo replays three public A/B datasets (1.81M events) through Kafka to the dashboard in 147 s.
