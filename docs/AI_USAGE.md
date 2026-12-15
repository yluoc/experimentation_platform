# How AI tools were used

The code, tests and docs were written with an AI coding assistant (Claude Code), phase by phase, from a written brief. The human set the scope, answered design questions and reviewed the results. Nothing was accepted because it looked right: each part was checked against something independent of the code that produced it.

## How each part was verified

| Area | Checked against |
|---|---|
| Bucketing (Go SDK) | Golden vectors from an independent Python implementation; χ² tests of split and layer independence. |
| Statistics (`analysis/stats`) | scipy and statsmodels, plus closed-form examples. CUPED matches the OLS coefficient to 1e-9. |
| SQL engine | Hand-computed Parquet fixtures for every stage. Golden files frozen from the v1 PySpark engine (largest difference 1.71e-12). An independent pandas analysis of three real datasets, matched on every field. |
| Calibration | The simulator with exact true effects (`make validate`): A/A false-positive rates, CI coverage, power, peeking, SRM. |
| Pipeline | A Kafka → sink → Parquet run against the in-memory path, and Kafka mode against direct mode (bit-identical). |
| Orchestration | The Airflow DAG's outputs against the analysis CLI, byte for byte; late-data re-runs in an integration test. |
| Dashboard | Playwright tests that read the `results` table directly and compare every number on the page. |
| Alerts | promtool unit tests, plus a real alert fired on purpose and resolved on k3d. |
| Pricing kit | The demand model's closed-form true effects, 600 calibration seeds, and an independent numpy simulation. |
| Docs | `make docs-check`: every number in the README's results tables must appear in its linked raw output file. |

## Mistakes the checks caught

These were all caught by running things, not by reading the code:
- **Correlated simulation seeds (pricing kit).** Seeding each rider with `rand.NewPCG(seed, i)` made consecutive seeds correlated, so the first calibration looked over-covered. Fixed with SplitMix64 seeding and re-run; the bad run is kept, marked superseded.
- **A non-deterministic SRM statistic.** Its sum depended on DuckDB's thread order, so the last bit of the p-value varied. The sum is now ordered.
- **A paused Airflow DAG** that silently scheduled no tasks. The demo now keeps it unpaused, and the wait fails a run with zero tasks.
- **Concurrent result loads** (a backfill next to a scheduled run) that collided. Loads now take an advisory lock.
- **Lazily created sink counters,** which hid the first dead letter from the alert. They now start at 0.
- **Container permission and dependency problems** that only k3d exposed: a volume owned by the old uid, and a missing Postgres driver in the slim Airflow image.
- **README numbers no file contained** (a hand-made sum, a converted unit, a time difference). Each is now quoted as its raw file states it.
- **Fault-model gap.** Uniform exposure loss cannot bias an estimate, so an outcome-dependent fault was added to show why SRM must block the scorecard (D30).
