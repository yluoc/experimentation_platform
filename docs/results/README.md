# results

Raw output of every command whose numbers are quoted in the docs. Each file starts with the command that produced it.

| File | Command | Quoted in |
|---|---|---|
| `phase1-bench.txt` | `make bench` | README results table, PROGRESS phase 1 |
| `phase2-pipeline.txt` | `make bench-pipeline` (pipebench part; the simulator runs in it came from targets removed in D69) | README results table, PROGRESS phase 2 |
| `phase3-analysis.txt`, `phase3-delta-vs-bootstrap.txt` | `make analyze-report`, `make delta-bootstrap` (removed in D69; kept as a record) | PROGRESS phase 3 |
| `validation/` | `make validate` | README results table, VALIDATION.md |
| `phase5-pipeline/` | `make pipeline-demo` (removed in D69; kept as a record) | PROGRESS phase 5 |
| `phase6-dashboard-truth.txt` | `make dashboard-truth` (removed in D69; kept as a record) | PROGRESS phase 6, README (AI usage) |
| `phase7-demo.txt` | `make demo` | README results table, PROGRESS phase 7 |
| `phase7-k3d.txt` | `make k3d-up` | README (Kubernetes), PROGRESS phase 7 |
| `phase7-trivy.txt` | `make scan` | DECISIONS D51, README limitations |
| `phase7-validate-nightly.txt` | `make validate-nightly` | PROGRESS phase 7 |
| `guardrails/` | `make guardrail-bench` (offline false kills and power, state size, time to kill, incident guard) | README (Real-time guardrails), PROGRESS phase 10, DESIGN §16, DECISIONS D52–D58 |
| `datasets/check_*.txt`, `datasets/reference_*.json` | `make datasets-check` (pipeline vs the pandas reference of `python -m datasets profile`) | DATASET_RESULTS §2, README (Real datasets), PROGRESS phase 11 |
| `datasets/kafka_vs_direct_*.txt` | `make datasets-kafka` | DATASET_RESULTS §8, DECISIONS D61 |
| `datasets/replay.txt` | `make datasets-replay-bench` (full Criteo) | DATASET_RESULTS §9, README (Real datasets), PROGRESS phase 11 |
| `datasets/realchecks.json` | `make datasets-realchecks` (placebo A/A, semi-synthetic, delta vs bootstrap) | DATASET_RESULTS §5–7, README (Real datasets), DECISIONS D66 |
| `datasets/summary.txt` | `python -m datasets summary` (results and SRM p from the runs of `make datasets-check`) | DATASET_RESULTS §2–4, README (Real datasets) |
| `datasets/demo.txt` | `make demo` (real datasets, the default) | PROGRESS phase 11 |
| `v2/before/{images,trivy,make-test,demo}.txt` | `bash docs/results/v2/before/measure_before.sh` (v1 "before" numbers for v2, at `67bd937`) | PLAN_V2 (Measure before you remove) |
| `v2/parity.txt` | `make parity-report` (SQL engine vs Spark, per-column max difference) | PROGRESS phase 12, DECISIONS D74/D76 |
| `v2/analysis-bench.txt`, `v2/analysis-bench-memlimit.txt` | `make bench-analysis`; the second with `ABP_DUCKDB_MEMORY_LIMIT=2GB` (command in its header) | PROGRESS phase 12, PLAN_V2, DECISIONS D77 |
| `v2/datasets/check_*.txt`, `v2/datasets/kafka_vs_direct_*.txt` | `ENGINE=sql make datasets-check` (with full Criteo), `ENGINE=sql make datasets-kafka` (phase 12; since phase 14 the same targets without `ENGINE`) | PROGRESS phase 12 |
| `v2/airflow-pipeline/` | `make pipeline-demo` (14 simulated days with late data through Airflow 3: run log, per-run backfill reports, alerts) | PROGRESS phase 13 |
| `v2/airflow-versions.txt` | library versions in the Airflow image vs `uv.lock` (command in its header) | DECISIONS D75 |
| `v2/before/rebuild-nocache.txt`, `v2/after/rebuild-nocache.txt` | the v1 and v2 pipeline images rebuilt with `docker build --no-cache` on the same day (command in each header) | PLAN_V2 phase 14, before-after |
| `v2/after/{images,trivy,make-test,demo,deps}.txt`, `v2/after/airflow-base.txt`, `v2/before/ci.txt` | `make images`, `make scan`, `bash docs/results/v2/after/measure_after.sh` (make test, make demo) after phase 14; `uv.lock` before/after; the Airflow image on the slim vs full base; the last v1 CI job durations from `gh run view` (commands in headers) | PROGRESS phase 14, DECISIONS D46/D51/D75/D79 |
| `v2/before-after.md` | the phase 14 before/after table, every number linked to one of the files above | PROGRESS phase 14 |
| `v2/k3d.txt` | `make chart-check && make k3d-up && deploy/k3d-airflow-check.sh` (Airflow on k3d, a triggered DAG run) | PROGRESS phase 14, DECISIONS D79 |
| `v2/parity-golden.txt` | `make parity-report` since phase 14: the SQL engine vs the golden files frozen from v1 Spark | DECISIONS D79 |
| `v2/analysis-bench-sql.txt` | `make bench-analysis` since phase 14 (SQL engine only) | PROGRESS phase 14 |
| `v2/validation/e2e.{txt,json}` | `make validate-kafka VAL_OUT=docs/results/v2/validation` (§6 with the SQL engine) | VALIDATION §6, PROGRESS phase 14 |
| `v2/dashboard-e2e.txt` | `make dashboard-e2e` on the `make demo` database (scorecard numbers vs the `results` table, screenshots 09–14) | PROGRESS phase 15, DECISIONS D80 |
| `v2/monitoring/monitoring-up.txt`, `v2/monitoring/k3d-demo.txt` | `make monitoring-up`; `make k3d-demo` (Hillstrom + Cookie Cats through the k3d cluster, then the DAG) | PROGRESS phase 16 |
| `v2/grafana/panels.txt` | `python3 deploy/monitoring/check_panels.py --range 1h` (every Grafana query returns data) | PROGRESS phase 16 |
| `v2/alerts/{drill.txt,timeline.txt,receiver-alerts.jsonl,prometheus-alerts-firing.json}` | `make alert-drill` (PipelineRunFailed fired on purpose and resolved: payloads and timing) | PROGRESS phase 16, DESIGN §18, runbooks |
| `v2/module-path/bench.txt`, `v2/module-path/benchcmp.txt` | `make bench` after the phase 17 module rename; `python3 deploy/benchcmp.py docs/results/phase1-bench.txt docs/results/v2/module-path/bench.txt` | PROGRESS phase 17, D82 |
| `v2/pricing/demo.txt` | `make pricing-demo` (pricing-sim through the SDK, Kafka, sink and Airflow; scorecard vs the true effects) | PROGRESS phase 17, README, INTEGRATION_PRICING |
| `v2/pricing/aa_fpr.txt`, `v2/pricing/aa_runs.csv` | `make pricing-aa` (200 seeds: A/A false-positive rate, A/B CI coverage) | PROGRESS phase 17, README |
| `v2/pricing/seeds-201-600/` | `uv run python -m validation.pricing_aa --seeds 400 --first-seed 201 --riders 10000 --out docs/results/v2/pricing/seeds-201-600` (400 more seeds, same model) | PROGRESS phase 17 |
| `v2/pricing/delta-check.txt` | `uv run python -m validation.pricing_delta_check` (independent numpy check of the delta method on the pricing model) | PROGRESS phase 17 |
| `v2/pricing/aa_fpr_correlated_seeds.txt` | superseded first run of `make pricing-aa` with correlated rider seeds (header explains) | PROGRESS phase 17, AI_USAGE |
