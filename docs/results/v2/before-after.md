# Phase 14: before and after removing PySpark, the JRE and Dagster

"Before" is v1 at commit `67bd937` (PySpark 3.5 + Dagster), measured 2026-12-14 UTC. "After" is the phase 14 tree (DuckDB SQL + Airflow 3.4.1), measured on the same day and machine (AMD Ryzen 9 7845HX, 24 logical CPUs, 15 GB RAM, WSL2, Docker 29.1.3), with the k3d cluster stopped for the timed runs. Every number links to the raw file it was copied from; each file's header has the command that produced it.

## Images

| Image | Before | After | Raw files |
|---|---|---|---|
| `pipeline`, `docker image ls` (layer cache) | 2.1 GB | **997 MB** | [before/images.txt](before/images.txt), [after/images.txt](after/images.txt) |
| `pipeline`, content bytes (`docker image inspect`) | 660,711,696 | **240,872,462** (−64%) | same |
| `pipeline`, rebuilt `--no-cache` the same day | 2.24 GB; 696,233,668 B | **997 MB; 240,872,331 B** | [before/rebuild-nocache.txt](before/rebuild-nocache.txt), [after/rebuild-nocache.txt](after/rebuild-nocache.txt) |
| `pipeline`, no-cache build time | 104 s | **45 s** | same |
| `airflow` (new; replaces Dagster in `pipeline`) | — | **1.85 GB; 425,930,204 B** (slim base) | [after/images.txt](after/images.txt) |
| `airflow` on the full `apache/airflow` base, for comparison | — | 3.56 GB; 730,803,127 B | [after/airflow-base.txt](after/airflow-base.txt) |
| Python images together (content bytes) | 660,711,696 (`pipeline`) | 666,802,666 (`pipeline` + `airflow`) | the two `images.txt` |
| `assignment` / `sink` / `resultsapi` | 31.8 / 39.7 / 27.3 MB | 31.8 / 39.7 / 27.3 MB (unchanged) | the two `images.txt` |

## Vulnerability scan (Trivy 0.77.0, fixable HIGH/CRITICAL)

| What | Before | After | Raw files |
|---|---|---|---|
| `pipeline` libraries | 83 (HIGH 79, CRITICAL 4), all in the PySpark wheel's jars; reported, not gated (D51) | **0, gated** | [before/trivy.txt](before/trivy.txt), [after/trivy.txt](after/trivy.txt) |
| `pipeline` OS packages | 11 HIGH on the cached image (stale `apt-get upgrade` layer); 0 rebuilt `--no-cache` | **0** | [before/trivy.txt](before/trivy.txt), [before/rebuild-nocache.txt](before/rebuild-nocache.txt), [after/trivy.txt](after/trivy.txt) |
| `airflow` (new), OS + libraries | — | **0 gated**; 1 accepted in `.trivyignore`: CVE-2025-47273 (HIGH, setuptools in pip's vendor list; the vulnerable module is not in the image, D51) | [after/trivy.txt](after/trivy.txt) |
| `airflow` on the full base, for comparison | — | 7 HIGH (6 in `ray_dist.jar`: jackson, guava; plus the setuptools one) | [after/airflow-base.txt](after/airflow-base.txt) |
| Go images | 0 | 0 | the two `trivy.txt` |
| `make scan` exit | 2 (gating on OS packages failed) | **0** (all five images, OS + libraries) | the two `trivy.txt` |

## Run times

| What | Before | After | Raw files |
|---|---|---|---|
| `make demo` wall time, images built | 218 s (script 217 s) | **147 s** (script 147 s) | [before/demo.txt](before/demo.txt), [after/demo.txt](after/demo.txt) |
| ↳ adapt + replay → Kafka | 26 s | 24 s | same |
| ↳ sink drain | 81 s | 69 s | same |
| ↳ register + analysis run (Dagster job / Airflow DAG run) | 95 s | **28 s** | same |
| ↳ start services | 2 s | 14 s (Airflow standalone waits for its database migration) | same |
| `make demo` primary-metric results | 4 rows | identical (`diff` of the printed table) | same |
| `make test` wall time | 213 s | **129 s**, now also building the Airflow image and running its 9 DAG tests (51 s of pytest) | [before/make-test.txt](before/make-test.txt), [after/make-test.txt](after/make-test.txt) |
| ↳ Python unit tests | 169 passed, 9 skipped, 174 s | **183 passed, 11 skipped, 65 s** | same |
| ↳ Vitest | 40 passed | 40 passed | same |
| Analysis, full Criteo (14.68M events) | Spark 155.4 s, peak RSS 10.47 GiB | **SQL 6.7 s, 7.69 GiB** (19.1 s, 2.25 GiB with a 2 GB DuckDB limit) | [analysis-bench.txt](analysis-bench.txt), [analysis-bench-memlimit.txt](analysis-bench-memlimit.txt) (phase 12) |
| ↳ re-measured after phase 14 (`make bench-analysis`, SQL only; the demo stack still running) | — | 8.9 s median (8.2–9.5), 7.68 GiB; demo datasets 2.0 / 3.1 / 2.5 s | [analysis-bench-sql.txt](analysis-bench-sql.txt) |
| CI, `ci.yml` (last v1 run) | 14 min 12 s; `lint-test` 849 s, `integration` 775 s | **not measured**: needs a push | [before/ci.txt](before/ci.txt) |
| CI, `images.yml` (last v1 run) | 10 min 59 s; `pipeline` build-push 480 s (74 s freeing disk, 76 s extra library report) | **not measured**: needs a push | [before/ci.txt](before/ci.txt) |

## Dependencies and correctness

| What | Before | After | Raw files |
|---|---|---|---|
| `uv.lock` packages | 101 | **43** | [after/deps.txt](after/deps.txt) |
| SQL engine vs the v1 engine's results | parity test against live Spark, largest difference 1.7e-12 relative | golden files frozen from Spark: 7 cases pass, largest 1.71e-12 relative | [parity.txt](parity.txt), [parity-golden.txt](parity-golden.txt) |
| Validation §6: Kafka path vs fast path, max relative difference | suffstats 9.3e-15, results 3.5e-11 (Spark) | **8.3e-15, 2.9e-11** (SQL) | [../validation/e2e.json](../validation/e2e.json), [validation/e2e.json](validation/e2e.json) |
| Helm | Dagster webserver + daemon on the `pipeline` image | Airflow scheduler, API server, DAG processor; `make chart-check` and `make k3d-up` pass, a triggered DAG run succeeds | [../phase7-k3d.txt](../phase7-k3d.txt), [k3d.txt](k3d.txt) |

## What got worse

- **One more image, and no smaller in total.** Dagster lived in `pipeline`; Airflow needs its own image (D75). `pipeline` + `airflow` together hold 666.8 MB of content against 660.7 MB for the v1 `pipeline` alone, and 2.85 GB by `docker image ls` against 2.1 GB. The win is per image: the pods that run the analysis no longer pull a JRE, and the tools image is under 1 GB.
- **An accepted finding.** The `airflow` image carries one HIGH that is suppressed, not fixed (CVE-2025-47273, D51). v1 suppressed 83, so the gate is still stricter than before.
- **Start-up.** The demo's "start services" step went from 2 s to 14 s, because `airflow standalone` migrates its metadata database before it is healthy.
- **`make test` now needs Docker** for `test-airflow` (the DAG tests run in the Airflow image).
- **The reference is frozen.** The golden files can't be regenerated without the v1 engine from git history (D79).
- **CI after numbers are missing** until the branch is pushed.
- **The SQL bench re-ran slower:** full Criteo took 8.9 s against 6.7 s in phase 12, though phase 14 didn't change the engine's code path (it only removed the `--engine` branch). The re-run had the demo's compose stack running next to it. It is reported as measured, not explained away.
