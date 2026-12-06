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
