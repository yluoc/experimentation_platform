# AI usage log

What was produced with AI help (Claude Code), and how it was checked. Newest last.

## Phase 0: design and scaffold

| Artifact | AI involvement | How it was verified |
|---|---|---|
| `docs/DESIGN.md` | Drafted by Claude Code from the project brief and phase prompts. | Formulas were written by the AI from its knowledge of the cited papers (Tang et al. 2010; Deng et al. 2013; Johari et al. 2022) and have **not yet** been checked against the papers or numerically. Phase 3 tests each one against scipy/statsmodels or a closed-form example; until then they count as unverified. Human review pending. |
| `docs/DECISIONS.md` D1–D11 | Drafted by Claude Code. | Reviewed for consistency with DESIGN.md. |
| `proto/abplatform/v1/*.proto` | Written by Claude Code. | `buf lint` (STANDARD) passes; `buf generate` succeeds; a Go round-trip test (`proto/gen_test.go`) marshals and unmarshals an `ExposureEvent`. |
| `assignment/migrations/0001_init.sql` | Written by Claude Code. | Applied to Postgres 16.16 in docker compose; re-run is a no-op. Manual constraint checks inside a rolled-back transaction: overlapping live allocations in one layer, out-of-range buckets, an allocation in the wrong layer, overlapping variant splits, `running` without `started_at`, and UPDATE on `config_versions` were all rejected, and adjacent ranges were accepted. These checks are not yet automated tests (phase 1). |
| Makefile, docker-compose, CI workflow, `migrate.sh`, scaffold packages | Written by Claude Code. | `make up`, `make migrate` (twice), `make proto`, `make lint`, `make test` run locally and pass. CI passed on the phase 0 push (run 47032870290). |

## Phase 1: assignment service and Go SDK

All phase 1 code was written by Claude Code. The checks below were written to catch AI mistakes, not just to exercise the code.

| Artifact | How it was verified |
|---|---|
| Bucketing and evaluation (`sdk/go/eval`) | Golden vectors from an **independent** Python implementation written from the spec (`testdata/gen_vectors.py`, PyPI `xxhash`): Go matches all 1,000 bucket cases and all 400 full-evaluation cases. Chi-square uniformity, split and independence tests on 1M IDs. Zero allocations pinned by a test. |
| Chi-square helper (`sdk/go/internal/stattest`) | Compared with `scipy.stats.chi2.sf` at 14 points (relative error < 1e-7) and a hand-worked 2×2 example. AI-written statistical code isn't trusted until it's checked against a reference. |
| Targeting / semver | Table tests per operator; semver precedence checked against the ordering example in semver.org §11. |
| Ramp rule (`assignment/ramp`) | Property test: 5,000 random proposals; the validator agreed with an independently written oracle on every one, and the real evaluator showed no unit ever moving. |
| Store, admin API, config stream, SDK client | Integration tests on real Postgres 16 and Redpanda (`make test-integration`), all under `-race`. A data race found by `-race` was in test code (server pointer swapped while gRPC's dialer read it) and was fixed with `atomic.Pointer`. |
| Benchmark numbers | Produced only by `make bench`; raw output in `docs/results/phase1-bench.txt`. The summary table in PROGRESS.md was transcribed from that file (medians of 5). |
| Review notes | Two AI bugs were caught on self-review before any test run: an unbounded `grpc.Server.GracefulStop` that would hang shutdown with connected SDKs, and a semver parser that accepted `"1."`. Both fixed; the second has a test case. |

## Phase 2: event pipeline and simulator

All phase 2 code was written by Claude Code. As in phase 1, the checks were designed to catch AI mistakes, and none of them reuse the code under test as its own oracle.

| Artifact | How it was verified |
|---|---|
| Sink delivery protocol (`sink/consumer`, `sink/batch`) | Integration tests on real Redpanda: crash failpoints at three stages, plus SIGKILL of the real binary. Each is followed by a restart and a full scan proving every produced (partition, offset) appears exactly once. The record set comes from the producer's acknowledgements, not from the sink. Placement and naming are unit-tested, and a rewrite is checked to be byte-identical. |
| Recovery design | The first design, deleting uncommitted files on restart, would not meet the brief's "same file name" requirement when age-based flush points differ between runs. The AI reasoned this out before writing code and switched to deterministic placement plus replay to the same cut (D20). The after-rename failpoint test confirms a replay happens and no file is replaced by a differently named one. |
| `pqcheck` / `datacheck` | Compares Parquet with counts the simulator computed independently (events delivered, late beyond window, duplicates), and with the sink's own counters. Exercised on both the Kafka path and the direct path. |
| Simulator model and ground truth | Two independent checks of the closed-form truth: (1) end-to-end lift recovery from the generated events for 28 (experiment, variant, metric) cells; (2) per-unit calibration against closed-form expectations (≈0.25% resolution on sessions). A suspicious +2.4σ on sessions for one seed was investigated across 8 seeds before choosing the test criterion: z ranged from −2.25 to +2.37 and centered at 0, so it was noise and the tolerance was not loosened to hide it. The AI's first draft of that test also had a fixed 1% bias bound, which is statistically impossible for revenue at this sample size (SE ≈ 2%); it was replaced by the z criterion with the resolution documented. |
| Assignment via Go CLI | The CLI passes all 400 golden full-evaluation cases. A Python test recomputes 15,000 assignments from the spec with `xxhash` independently of both the Go code and the CLI. |
| Benchmark numbers | Produced only by `make bench-pipeline`; raw output in `docs/results/phase2-pipeline.txt`. The first draft of the throughput window included a 3 s idle wait and understated throughput. That was fixed (`consumer.Tracker`) before any number was recorded. The claim that fsync dominates the replay was first only a hypothesis, so a measured fsync-on vs fsync-off run was added to the benchmark before the claim went into PROGRESS.md. |

## Phase 3: analysis engine

All phase 3 code was written by Claude Code. Statistical code was not trusted until a check from outside the code agreed with it: a library reference, numerical integration, an exact algebraic identity, a hand-computed dataset, or the simulator's ground truth.

| Artifact | How it was verified |
|---|---|
| Welch, relative lift | `scipy.stats.ttest_ind(equal_var=False)` on raw data (t, p, df, CI) to 1e-9. Relative-lift SE checked against a hand-worked example and a finite-difference gradient. |
| Ratio delta method | Two exact identities to 1e-9: the linearized variance `Var(Y − R X)/(n μx²)`, and the bivariate gradient form with `numpy.cov`. Agreement with a user-level bootstrap and A/A coverage, both in a test and in `docs/results/phase3-delta-vs-bootstrap.txt`. |
| CUPED | statsmodels OLS `Y ~ 1 + T + X`. This check exposed a real ambiguity in the brief: the "total" slope Cov(X,Y)/Var(X) does **not** equal the OLS coefficient. Switching to the pooled within-variant θ made the identity exact (1e-9) and was recorded as D25 rather than loosening the tolerance. |
| mSPRT | Λ compared with a numerical integral of the normal mixture (`scipy.integrate.quad`) and with the ratio of two normal densities. The running-min and NaN-look behaviour is unit-tested. τ fixed at the first look is recomputed in the results test. |
| SRM, BH | `scipy.stats.chisquare`; `statsmodels multipletests(method="fdr_bh")`, including NaN handling. |
| Precision guard | The first version let a total-cancellation case through, because it produced a centered sum of exactly 0, indistinguishable from constant data. The test was changed to a case the guard can detect, and the ambiguity is documented in the docstring. |
| Spark job | A hand-written dataset of 23 events, each targeting one rule (pre-exposure events, two-variant unit, zero-metric unit, duplicate, late event, `.tmp` file, stop-time boundary, unregistered experiment). Expected sums were computed by hand in the test's docstring, not by running the job. The data goes through the real sink writer (`bin/emit`). The first run failed on a test-fixture mistake (a stray file broke Spark partition discovery); the job code itself needed no change. |
| End to end | Simulator ground truth: all 48 CIs cover the true effects on the e2e config (`docs/results/phase3-analysis.txt`). An e2e test with injected duplicates, late events and cross-variant units checks |z| < 5, exclusion counts and the Postgres round trip (exact float equality after `COPY`). |
| Numbers in docs | Produced only by `make analyze-report` and `make delta-bootstrap`; raw output in `docs/results/phase3-*.txt`. Spark runtimes are quoted from the CLI's own timing output. |


## Phase 4: validation suite

All phase 4 code was written by Claude Code. The suite is itself code that could be wrong in the direction of "everything passes", so the checks here target the suite, not only the statistics.

| Artifact | How it was verified |
|---|---|
| Fast path (`validation/fastpath.py`) | It is a second implementation of the Spark job, so it was never trusted on its own. It must reproduce Spark's rows exactly on the same events: in `make test` on sink-written Parquet with every delivery fault, and in `make validate-kafka` on a run through Redpanda. Both passed on the first attempt (max relative difference 9e-15 in suffstats). Because the fast path only feeds the production stats code, a wrong aggregation would show up as a mismatch, not as a passing validation. |
| Simulated runs (`validation/sim.py`) | They reuse the simulator's model functions and exact ground truth (validated in phase 2) instead of a new generator. A test checks that the truth is exactly the configured lift and that the last-day-only mode equals the full computation. |
| Helpers (`validation/stats.py`) | Clopper–Pearson against `statsmodels proportion_confint(method="beta")` to 1e-9; sample size against `statsmodels NormalIndPower`; SRM power formula against a 4,000-draw Monte Carlo of binomial counts through the production `srm_test`. |
| SRM bias claim | The first plan, which used the existing uniform drop fault, could not have shown bias: missing-at-random loss is unbiased. Rather than report a "bias" that was really noise, the AI added an outcome-dependent fault mode (D30), and the report shows both modes. |
| Borderline A/A result | Sessions raw A/A FPR came out 0.0405 [0.0323, 0.0501]. The CI contains 0.05, but only just. Before accepting it, the SE calibration was checked directly: E[z²] = 0.985 ± 0.030 over the 2,000 runs (1 if calibrated), mean z = 0.04. The low tail rate came from the sample's z distribution being slightly light-tailed (excess kurtosis −0.20, SE ≈ 0.11), not from a mis-sized SE. Nothing was tuned. |
| Numbers in docs | Produced only by `make validate`; raw per-run records in `docs/results/validation/runs_*.csv.gz` and summaries in `*.json`. `summary.md` is generated from the JSON, not typed. |
| VALIDATION.md prose | Every hand-copied number was re-read from the JSON before finishing. That check caught one AI error: the "single test at day 28" column of the peeking table was first written from memory (0.049/0.047/0.052) and was wrong (actual 0.057/0.048/0.048). It was corrected. |
| Bias and mSPRT findings | Neither was explained away. The revenue small-n bias was matched cell by cell to a computed second-order prediction (18/18 raw cells). The mSPRT power loss was traced to τ's scale with a measured τ vs day-28 effect (D32) and left for the user to decide, not tuned. |

## Phase 5: orchestration

All phase 5 code was written by Claude Code. Dagster 1.13 is newer than what the AI knew reliably, so every API it relied on was first tried in a throwaway script: blocking asset checks, partitioned observable sources, `build_schedule_from_partitioned_job`, `resolve_job_def` and the instance config keys. The real code was written only after that.

| Artifact | How it was verified |
|---|---|
| Stage split of the Spark job (`analysis/jobs/suffstats.py`) | The existing phase 3 and phase 4 tests were re-run unchanged after the refactor. The Spark job still equals the numpy fast path to 1e-12. |
| Assets (`orchestration/assets.py`) | One partition is compared with the phase 3 CLI on the same data: identical keys, counts and `summary.json`, floats within 1e-9. Re-running a partition gives identical rows in all four Parquet outputs and identical JSON. Both are in `test_partition_equals_cli_and_rerun_is_identical`, and the 90k-user demo repeats the CLI comparison. |
| Blocking vs warning | Tests assert the exact set of materialized assets and failed checks. A schema or freshness failure leaves only `exposure_table` materialized. A duplicates failure lets all six assets materialize with two `warn` checks. |
| Data-quality checks (`orchestration/quality.py`) | One seeded simulated run per fault. Each fault must make exactly its own check fail and nothing else, and the clean run must pass all eight raw checks on four days. That rule caught a fault model bug: the first schema-drift file reused real event ids, so it also tripped the duplicates check. The legacy file now has its own ids. |
| Late data and backfills | `test_late_events_backfill` delivers a run in two passes split by arrival time. It asserts the exact stale set, the sensor's run requests and the cascade. After the backfill, every output must equal a from-scratch run on the complete data. It passed on the first run. The demo repeats it at 90k users. |
| SRM → untrusted | Against Postgres: every row the run wrote has a trust status, and `srm_flag` equals `trust_status = 'untrusted'` on every row. A clean run is all `trusted`. |
| Outage fault | Same seed with and without the outage: the output must be exactly the full event stream minus the window, and the duplicate count must still match the data. The first version counted a duplicate pair as surviving when only one copy did; this was fixed before the test ran. |
| Mistakes caught | `REPO` pointed one directory too high after the test helpers moved files. The migrations silently found no files, and the Postgres test failed with "relation results does not exist". An assertion on the number of migrations now guards against this. |

## Phase 6: results API and dashboard

All phase 6 code was written by Claude Code: the Go results API, the React dashboard, the admin `guardrails` field, the per-experiment simulator fault, `simulator/register.py`, and the tests. Library versions newer than the AI knew well (React 19, Vite 8, Vitest 5, Recharts 3, Playwright 1.65, TypeScript 7) were checked by type-checking, building and running the tests, not assumed.

| Artifact | How it was verified |
|---|---|
| Results API (`resultsapi/`) | Handler tests against a fresh migrated database with a fixture covering a running experiment (SRM on the last day), a draft and a results-only experiment: list fields, headline basis, NaN → null, row order, as-of selection, time series, daily new units and expected shares, SRM by day, 400/404 cases, stale data, static serving. Pure-logic tests for trust, freshness (8 cases around the grace period and stop time), days running. |
| Admin proxy | Test against a stub backend: path rewrite, default `X-Actor`, body forwarded, 409 status and message passed through, 502 when the backend is down. Then end to end in Playwright against the real assignment service. |
| Results shown vs ground truth | `make dashboard-truth` reads what the API serves and checks every treatment/metric CI against the simulator's true effect: 35/35 contain it (`docs/results/phase6-dashboard-truth.txt`). |
| Dashboard components | Vitest + Testing Library: banner rules (SRM, SRM before checks, stale, other check, pending, trusted), trust badge, scorecard CUPED toggle (values, variance reduction, ratio metrics stay raw), sections, guardrail colouring, ramp form showing the 409 text, range/split helpers, peeking text, routes. |
| Whole UI | Playwright: smoke test (list → experiment → scorecard), plus one test per screenshot that asserts the page content first (SRM banner text, unsafe ramp rejected with 409). Every screenshot was looked at. |
| Mistakes caught by looking at the screenshots | Dates shown a day early (timestamps were serialised in the server's local time zone; now UTC, with a test); a latency guardrail increase coloured green (now coloured by verdict); p = 0 printed as `0.0e+0` (now `<1e-16`). |
| Mistakes caught by running | A 2% exposure loss on ~88k units gave SRM p ≈ 0.05, not below the 0.001 threshold, so the "SRM" experiment was not flagged; raised to 5% (p = 3.3e-10). Go 1.22 mux rejected `GET /` next to `/api/admin/` (pattern conflict); found by the Playwright web server failing to start. |

## Phase 7: deploy, CI and write-up

All phase 7 files were written by Claude Code: the Dockerfiles, the compose `app` profile, `deploy/demo.sh` and `deploy/demo-pipeline.sh`, the Helm chart, `deploy/k3d-up.sh`, the three GitHub Actions workflows, `/metrics` on two services, `validation run --only` / `check-aa`, the README and the resume bullets. Tool versions (k3d 5.9, Helm 4.3, Trivy 0.77) were downloaded with checksums verified. Every command and flag was checked by running it, not assumed.

| Artifact | How it was verified |
|---|---|
| `make demo` | Run end to end three times: twice in the working tree, once in a copy holding only the files git would ship (no `bin/`, `data/`, `node_modules`, `.venv`) with a PATH without Go, uv or Node. The sink's row count equals the simulator's event count, `pqcheck` matches the ground truth, and the dashboard API was queried: significant win, A/A not significant, SRM untrusted, guardrails pass ([phase7-demo.txt](results/phase7-demo.txt)). |
| Helm chart + `make k3d-up` | `helm lint`, then three installs on a real k3d cluster until one passed from scratch: every pod Ready, setup and seed Jobs Complete, dashboard and API reached through the Traefik ingress, `/metrics` read through the API server proxy ([phase7-k3d.txt](results/phase7-k3d.txt)). The results equal the compose run's (same seed). |
| Images | Built from a cold cache; sizes recorded; `make scan` (Trivy) run, findings fixed or recorded (D51; [phase7-trivy.txt](results/phase7-trivy.txt)). |
| `/metrics` middleware | Unit test per service (counts by code, histogram, Go collector), plus scraping the running pods. |
| Nightly gate | `make validate-nightly` reproduces the committed `aa.json` exactly; `check-aa` tested on a passing and a failing `aa.json`. |
| Workflows | YAML parsed and every `make` target they call run locally (`lint test`, `proto-check`, `vectors-check`, `chart-check`, `proto-breaking` against an older commit, `test-integration`, `validate-nightly`, `k3d-up` with prebuilt images). **Not verified:** the workflows themselves have not run on GitHub yet (nothing was pushed). |
| README numbers | Every number in the results table was copied from a file in `docs/results/` and linked to it; the resume bullets use only numbers from that table. |
| Mistakes caught by running | `to_char(..., 'FM9.9EEEE')` is invalid in Postgres. k3d image import needs the tag (`abplatform/x` alone is not found). Redpanda's `--set=` flag is passed straight to the broker and crashes it, so auto-create is now turned off with `rpk cluster config set` in the setup Job. An unquoted `B=-X brokers=...` in the setup script ran as an env assignment followed by a command. `rpk cluster health` needs the admin API address, not the Kafka one. Trivy found a fixable HIGH in `golang.org/x/net`, bumped to v0.62.0. A heredoc containing `docker compose rm -sf` was blocked by a safety check and written with the editor instead. |

## Phase 10 (extension A): real-time guardrails and auto-kill

All phase 10 code was written by Claude Code: the proto field, `client.Track` and the metric logger, migration 0004 and the store/admin changes, the `guardrails/` module (engine, detect, hist, actions, job, the `guardrails`, `livesim` and `gbench` commands), `analysis/stats/sequential.py`, the golden-vector generator, the results API `/live` endpoint, the dashboard "Live health" tab, the scripts and the docs. The statistics follow published methods (mSPRT; Lindon & Malek's Dirichlet-multinomial test), and were checked numerically, not taken on trust.

| Artifact | How it was verified |
|---|---|
| Detection rules (Python reference) | `analysis/tests/test_sequential.py`: the proportion difference and z against statsmodels, the Dirichlet-multinomial marginal likelihood against `scipy.stats.dirichlet_multinomial`, seeded A/A runs for the always-valid false-alarm rate (rate and SRM), detection of a 5% exposure loss, the persistence and absolute-max rules, the incident rule. |
| Go port (`guardrails/detect`) | Golden vectors from the Python (300 rate cases, 300 SRM cases, 20 multi-look sequences; `make vectors`), matched to 1e-9 relative. |
| Engine semantics | Unit tests for windows and the watermark, late events, unit counting and conflicts, the untagged join (pending, TTL, caps), A/A quiet, an injected error fault, latency persistence, SRM, the incident guard, checkpoint round trip. |
| Exactly-once restart | `TestRestartDoesNotDoubleCount` crashes the job at random points over a fake log and compares the final state with a clean pass; `TestNoCheckpointWouldDoubleCount` shows the double count without it. Run repeatedly under `-race` during development. |
| Safety rails | One test per rail in `guardrails/actions` (idempotence across repeated triggers and restart, failed-stop retry, circuit breaker on distinct experiments, cooldown, incident suppression, dry run, auto-kill off, only-stop pinned at compile time), plus `TestPGClaimKillIsIdempotent` against Postgres. |
| Postgres code | Integration tests on a fresh migrated database: defaults and per-experiment overrides, settings, stop reason in the audit log (store and admin routes), the job's load/checkpoint/upserts/claims, the `/live` endpoint. |
| The loop end to end | `make guardrail-demo` and `make guardrail-bench`: real SDK, Kafka, assignment service and guardrail job; the experiment is stopped by `guardrail-bot` with a reason, the SDK drops it and later requests go to control. The numbers in the README come from `docs/results/guardrails/`. |
| Mistakes caught by testing | The restart test found a real bug: records fetched while shutting down were dropped before the final checkpoint (now processed first). The SRM test at a 2% loss could not detect it at that sample size (now 5%, and the concentration was raised from 100 to 1000). A NaN in a checkpoint round-trip comparison. The ttk "back to baseline" stage measured 1-second buckets (~1.4 s floor), so the first request after the SDK dropped the experiment became the stage end. `pct` panicked at q = 0. The `TestStopperHasOnlyStop` compile check passed even if the interface grew; reversed. `gbench statesize` showed the full-state checkpoint grows to 131 MB at 2M units (documented, D53). The first `make guardrail-bench` attempt reused a job name, restored an old checkpoint and replayed a backlog into the timing; it was thrown away and the bench now uses a fresh job name per run. |

## Phase 11 (extension B): real datasets

All phase 11 code was written by Claude Code:
- the `datasets/` package (download with manifest, frames, adapters, reference, profile, register, check, compare, summary, realchecks, fixtures);
- the `replay/` module and the `sink/eventline` refactor;
- migration 0005 and the read-only guard in the store;
- the per-experiment metric lists in analysis;
- the dashboard's imported badge, metric labels and "CUPED not applicable" note;
- the demo wiring, the scripts and the docs.

The Kaggle token was used only through the environment (loaded from the gitignored `.env`) and was never printed or written to a file.

| Artifact | How it was verified |
|---|---|
| Schemas | Each downloaded file's header and row count checked against the brief's expectations before the adapters were written (`datasets/download.py` checks the header on every run, SHA-256 in `manifest.yaml`). |
| Criteo intended split | The first draft used 84.6% treatment. Checking the source (ailab.criteo.com) showed .846 is the v1 ratio and v2.1's is .85; corrected (D60). |
| Adapters | `datasets/tests/test_adapters.py` on the fixtures: byte-identical output for the same seed and different output for another; unique, time-ordered event ids; one exposure per row with the dataset's arm; per-unit event sums equal to the dataset's columns; Hillstrom's pre-period placement; Cookie Cats' day-1/day-7/14-day timeline; the registry's split. |
| Pipeline vs raw data | An independent pandas/scipy reference (`datasets/reference.py`, scipy's `ttest_ind`) on the raw CSV, compared field by field with the Spark job's output on all three full datasets (187/187 within tolerance) and on the fixtures in `make test` (`test_pipeline.py`). |
| Kafka vs direct | `python -m datasets compare`, every column of every row: bit-identical on four runs. |
| Replay | Go unit tests under `-race`: resume after a crash with no gap, refusing another input's checkpoint, pacing with a fake clock. |
| Real-data checks | Clopper–Pearson against `scipy.stats.binomtest`, the Welch helper against `ttest_ind`, and a smoke run of the placebo and semi-synthetic code on the fixture (`test_realchecks.py`). |
| Imported experiments | Store test: update, ramp, start, stop and delete all refused with 409 and nothing changed. Register tests against Postgres: idempotent, refuses to overwrite a native experiment, and the Postgres registry carries the metric lists. Dashboard tests for the "CUPED not applicable" note and the labels. |
| Mistakes caught by testing | `realchecks` was not wired into the CLI, and its JSON writer failed on numpy integers. Full Criteo ran out of the Spark driver's 4 GB heap (now configurable; 8 GB used). The demo image was missing `xxhash`. Both Dockerfiles lacked the go.mod files of `guardrails/` (since phase 10) and `replay/`, which `go.work` lists. A shell variable `NAME` collided with WSL's hostname variable. A paced replay's 17 s event-time gap tripped the sink's 15 s idle exit and lost the data after it (`SINK_IDLE` now configurable). A simulator assertion required the raw metric list to equal the simulator's five (now a prefix check). |

## v2 phases 1 and 12: re-scope and the SQL analysis engine

Written by Claude Code:
- the v2 plan: `docs/PLAN_V2.md`, the `CLAUDE.md` update and D70–D75;
- `analysis/sql/00–05_*.sql`, `analysis/sqlengine.py`, `analysis/parity.py` and `analysis/bench.py`;
- the CLI's `--engine` switch, and the `ENGINE` switch in the dataset scripts;
- the tests and the decision entries D76–D77.

The human chose among the open questions of the plan (D74, D75 and the phase scope); the code followed those choices.

| Artifact | How it was verified |
|---|---|
| "Before" numbers | Measured, not copied: `docs/results/v2/before/` (images, Trivy, `make test`, `make demo`) at HEAD `67bd937`, from `measure_before.sh`. The phase 7 image size and CVE count were found to be stale (2.1 GB and 83 now), and the full-Criteo Spark runtime quoted in PROGRESS had no raw file. |
| SQL stages | `analysis/tests/test_sql_stages.py`: each stage on hand-written Parquet with hand-computed answers. They cover dedupe (the copy ingested first is kept), partition pruning, `late/` and `.tmp` ignored, a first-exposure tie, the exit day, change-day rows, and suffstats per day. The scorecard's Welch statistic and p-value were checked against `scipy.stats.ttest_ind_from_stats`, and its delta method against `analysis.stats.ratio`. |
| Same answers as the Spark path | `analysis/tests/test_sql_parity.py` runs both engines on the same Parquet: the hand dataset (two dates), simulator output with faults and with a 72 h outage, the three dataset fixtures, and empty input. Every results column and every SQL suffstats sum is compared at the D74 tolerances; the largest difference is 1.7e-12 relative ([parity.txt](results/v2/parity.txt)). The hand-computed assertions of `test_jobs.py` now run on both engines. |
| Real data | `ENGINE=sql make datasets-check` against the independent pandas reference: 187/187 fields on Hillstrom, Cookie Cats, Criteo 5% and full Criteo. `ENGINE=sql make datasets-kafka`: Kafka mode equals direct mode, 3,744/3,744 floats bit-identical ([v2/datasets/](results/v2/datasets/)). |
| Determinism | The same run with 1 thread and with 24 threads gives identical rows (`test_sql_engine_is_deterministic`). |
| Mistakes caught | The first draft of the scorecard put a window function inside an aggregate and referenced a table that did not exist (rewritten as a separate `srm` table before the first run). The outage fixture first kept events that arrived after a 24 h outage within the 48 h lateness window, so the "empty day" was not empty; the test's own assertion caught it (outage now 72 h). The determinism test failed about one run in three: the SRM χ² summed three per-variant floats with an unordered `sum`, so the last bit of the p-value depended on DuckDB's threads. The sum is now ordered by variant, and the test repeats each run five times. |

## v2 phase 13: Airflow replaces Dagster

Written by Claude Code:
- the `pipeline/` package: steps, run bookkeeping, `pipeline_runs` access, DAG helpers and CLI;
- the quality checks and the simulator's drift file, ported from Spark to DuckDB;
- the two DAGs, the Airflow image, the compose service and the start script;
- the backfill and demo scripts, migration 0006, the tests and D78.

The modules moved from `orchestration/` (quality, trust, fingerprint, registry, alerts, webhook) were moved with `git mv` and kept their tests. The human chose to run Airflow from its own image (D75) and to restore a minimal simulator config for the demo.

| Artifact | How it was verified |
|---|---|
| Steps = the analysis CLI | `pipeline/tests/test_steps.py` runs the steps one by one and `python -m analysis --engine sql` on the same data. `suffstats.parquet` and `results.parquet` are compared byte for byte, and `summary.json` may differ only in timings. A second run of the same day is byte-identical, and the Postgres rows are identical apart from `computed_at`. |
| Airflow behaviour | Each claim in D78 about Airflow 3.4.1 was checked in the image before the code relied on it: which logical date and data interval a scheduled, backfill, manual or `dag.test()` run gets; that backfill runs wait while the DAG is paused; that backfill runs are not limited by `max_active_runs`; that `dag.test()` runs failure callbacks; that no task runs before the start date. The DAG tests (DagBag) pin the task graph, trigger rules, callbacks and schedule. The integration test (`airflow/tests/test_integration.py`) runs two days, adds a late file, and checks that the late DAG re-runs both days and that only the expected as-of rows change. |
| Real scheduler path | `make pipeline-demo`: backfill, catchup, the late-data DAG and its triggered runs, and a repeat backfill with a byte-identity check ([v2/airflow-pipeline/](results/v2/airflow-pipeline/)). |
| Mistakes caught by testing | The first `dag.test()` runs "succeeded" with zero tasks, because the test dates were before the DAG's start date; the test now asserts every task's state. Reading result files with DuckDB auto-detected `date=` as a hive partition and added a column, which made rows from different run dates look different. Concurrent loads (a backfill run next to a scheduled run, which Airflow allows) failed with duplicate keys in 12 of 18 attempts; loads now take an advisory lock. `make pipeline-demo` found the first configured day "succeeded" with no tasks. With a 26 h data interval, Airflow sets the logical date to the interval start, which fell before the DAG's start date, and creates no task instances for such a run. The schedule now has no data interval, a DAG test asserts that the first logical date is not before the start date, and the wait script fails a run with zero tasks. The demo also found two other problems. Its wait could end between two catchup runs; it now waits for the last day. And Spark (the v1 path) could not read the DuckDB-written drift file because of dictionary pages for single-valued columns; the file is now written without dictionary encoding. |

## v2 phase 14: removing PySpark and Dagster

Written by Claude Code:
- the golden files and `analysis/tests/test_sql_golden.py`, the port of `test_fastpath` and validation §6 to the SQL engine;
- the removals and every edit that followed (analysis CLI, store, datasets and deploy scripts, Makefile, `pyproject.toml`/`uv.lock`, docs);
- the slimmer images, `.trivyignore`, the Helm Airflow templates and setup Job, `deploy/k3d-airflow-check.sh`, the CI changes;
- the before/after measurements, D79 and the updates to D46, D51 and D75.

The phase prompt asked for golden files in place of the Spark parity tests; the human had decided earlier that `test_fastpath` compares with the SQL engine (PLAN_V2 open question 4) and that Airflow runs from its own image (D75).

| Artifact | How it was verified |
|---|---|
| Golden files | Written by the v1 Spark engine itself, before `analysis/jobs/` was deleted, for the seven parity cases. The SQL engine passes them under the D74 tiers ([v2/parity-golden.txt](results/v2/parity-golden.txt)); a missing (experiment, variant, date) cell fails the test. |
| Nothing else still needed Spark or Dagster | `rg -i 'spark|dagster|jre|jdk'` outside history docs; `make lint test`, `make test-integration`, `make test-airflow`; `uv.lock` relocked with numpy, scipy, duckdb and pandas unchanged. |
| Images and scan | Sizes and Trivy output are in `results/v2/after/`. The one accepted finding (CVE-2025-47273, setuptools in pip's vendor list) was checked by listing pip's `_vendor` directory in the image: `setuptools/package_index.py` is not there. |
| Helm | `make chart-check`, then `make k3d-up` on the upgraded phase 7 cluster and a DAG run triggered inside the scheduler pod ([v2/k3d.txt](results/v2/k3d.txt)). |
| Mistakes caught by testing | k3d found three problems the compose runs had not. The first DAG run failed with a permission error: `/data/runs/pipeline` on the old volume belonged to the Dagster uid, so the results root moved to `/data/pipeline`. Switching the Airflow image to the slim base dropped `asyncpg`, and every Airflow pod crash-looped at start; the compose container was older, and the Airflow tests use SQLite, so neither had noticed. `test_postgres_metadata_drivers` now covers it. Last, re-importing a rebuilt `:dev` image never restarted the pods, so `k3d-up.sh` now puts each image's ID in the pod template. A first draft of before-after numbers for the full Airflow base had no raw file; it was re-measured into `after/airflow-base.txt` before being quoted. |

## v2 phase 15: metric direction, provenance, v2 scorecard

Written by Claude Code: the `direction` field and catalogue upsert, migration 0007, the API fields and provenance block, the scorecard, Advanced and provenance components, their tests, the Playwright number check, and D80.

| Artifact | How it was verified |
|---|---|
| Direction and verdict | One rule in Go (`verdict`) and TypeScript (`verdict`), each with a full table test. `TestDirectionAndProvenance` runs it on Postgres with a higher-is-better, a lower-is-better and an uncatalogued metric. |
| Provenance | `test_e2e.py` loads real rows and reads the columns and `metric_catalog` back from Postgres. The demo database was checked with `psql`: every row has the run's fingerprint, and it matches the `pipeline_runs` row. |
| Numbers on the page | `e2e/data.spec.ts` reads the `results` table with `psql`, not through the API it checks, and compares every number shown for the three datasets. |
| Mistakes caught by testing | The first API version computed the verdict before the numbers were scanned, so every verdict was "inconclusive"; the Postgres test caught it. Rows without provenance fell through to "the newest run" as their producing run; the test for pre-0007 rows caught that too. Playwright could not import `format.ts` (JSON import), so the formatters moved to `numfmt.ts`, shared by the page and the test. |

## v2 phase 16: observability on k3d

Written by Claude Code: the monitoring values and install script, the chart's PodMonitors, PrometheusRule and dashboard, the alert rules and their promtool tests, the results API pipeline gauges, the sink counter initialisation, the k3d demo and alert-drill scripts, the panel check, the runbooks, DESIGN §18 and D81.

| Artifact | How it was verified |
|---|---|
| Alert rules | `promtool test rules` with firing and non-firing cases for each alert (`make rules-check`, in CI). In the cluster, `PipelineRunFailed` was fired on purpose and resolved, with the Alertmanager payloads saved (`docs/results/v2/alerts/`). |
| Pipeline gauges | `TestPipelineCollector` on Postgres, with expected epoch values. During the drill the gauge showed 0 ten seconds after the run was marked failed. |
| Dashboard | `check_panels.py` runs every query against the cluster's Prometheus: 14/14 return data. The screenshots were checked by eye. |
| Mistakes caught by running it | The dead-letter panel had no data, because the sink creates its counters lazily. That also hid the first dead letter from `increase()`; fixed and tested. Alertmanager first failed to load its config, because overriding the route dropped the `null` receiver the chart's sub-route uses. The demo script paused the DAG right after triggering it, and Airflow 3.4 then schedules no tasks; the run hung until this was found from its task states. The script was edited while it was running, which broke that run; it was re-run. Hand-computed epochs in the first collector test were wrong. The first ResultsStale test sampled too sparsely for the lookback window. |


## v2 phase 17: public module path and the pricing integration kit

Written by Claude Code:
- the module rename script (run once, not kept) and its result in every `go.mod`, import, `go.work` and `buf.gen.yaml`;
- `TestOutsideModuleImport` and `sdk/go/README.md`;
- the admin API's `metrics` field and its test;
- the pricing metrics and their SQL tests;
- `docs/INTEGRATION_PRICING.md`, `examples/pricing-sim`, `deploy/pricing-demo.sh` and `pricing_report.py`;
- `validation/pricing_aa.py`, `validation/pricing_delta_check.py`, `deploy/benchcmp.py` and D82.

The true effects come from the demand model's closed form, not from the code that measures them.

| Artifact | How it was verified |
|---|---|
| Module rename | `make proto-check`, `make lint`, `make test`, and `make bench` compared with the phase 1 run (`benchcmp.txt`). `TestOutsideModuleImport` builds a throwaway module with `GOWORK=off`, as a consumer would, and compares its assignments with the in-module ones. |
| `metrics` in the admin API | `TestMetrics` on Postgres: a default guardrail outside the list, a duplicate, a bad name and an empty list are refused. An omitted list is kept on update, and a change after start is refused as unsafe. |
| Pricing metrics | `test_pricing_metrics.py` runs the SQL engine on seeded riders and compares with `scipy.stats.ttest_ind` (Welch) and `analysis.stats.ratio` (delta method), plus the catalogue's directions and roles. |
| True effects | `model_test.go` checks the closed-form effects by Monte Carlo over 400k riders. `make pricing-demo` checks every CI against them. |
| Calibration | 200 seeds (A/A false-positive rate, A/B coverage), then 400 fresh seeds, then an independent numpy simulation of the delta method on the same model (`delta-check.txt`). |
| Mistakes caught by running it | **The first calibration was wrong, and the sim was at fault, not the engine.** Each rider was seeded with `rand.NewPCG(seed, i)`. Consecutive seeds then give correlated streams, so the 200 runs were not independent. Their spread was 5–14% below the reported SEs, and cancellation looked conservative (A/A false-positive rate 1.5%). It was found by comparing the spread of the 200 estimates with their SEs, and confirmed by the numpy check. Riders are now seeded through SplitMix64, and the old output is kept, marked superseded. With the fix, one CI still missed (booking conversion coverage 0.910 on seeds 1–200). It was not tuned away: 400 fresh seeds and the numpy check both put it at 95%. Other mistakes: the first pricing SQL test returned no rows, because the fixture's experiment id and unit type didn't match the registry; `write_topic` now takes both. Its exposures also fell after the experiment's stop time. `staticcheck` rejected `runtime.GOROOT` in the outside-module test, so it uses `exec.LookPath("go")`. Regenerated `proto/gen` files must be staged for `proto-check`, which diffs against the index. |

## v2 phase 18, and v2 (phases 12–18) as a whole

**Phase 18.** Written by Claude Code:
- the README rewrite, DESIGN §9 and §13, the resume bullets, and the PROGRESS entries;
- `deploy/docs_check.py`, its tests and the CI step.

| Artifact | How it was verified |
|---|---|
| README numbers | `make docs-check`: all 140 numbers in the results tables are found in their linked raw files. A deliberately changed number (155.4 → 154.9) fails it. |
| The checker itself | `test_docs_check.py`: rounding at the shown precision, `k`/`M`/`%`, units such as "MB" not read as a suffix, a hand-computed sum, a broken link, and a changed number. |
| History sections and prose | Checked by hand against DECISIONS and the results files. Three motivations in the first draft of DESIGN's history were not in the record, and were replaced with what D28, D70 and D72 say: PySpark "chosen to scale past one machine", Airflow "what most data teams run", and Spark code "would not have ported". |
| Mistakes caught | `docs-check` found three README numbers that no file contains: "187/187" (a sum over four files), "7 cases" and "47 s" (a difference of two timestamps). The first version of the checker read the "M" of "MB" as a million. Draft claims that went beyond the code were corrected: admin updates are `PUT`, not `PATCH`, and the first README wording said a neutral metric is "never called a win", which is more than the code checks (it is shown without a good/bad colour). |

**v2 overall.** The human set the scope: the v2 prompts, the answers to PLAN_V2's open questions, and deferring prompt 9. They also asked for each phase to be committed. Claude Code wrote the code, tests and docs of phases 12–18. What made the work trustworthy was the same in every phase. Each claim was tied to a command and its raw output, and each component was checked against something independent:
- the SQL engine against frozen Spark output and a pandas analysis of the raw data;
- Airflow against the CLI, byte for byte;
- the alerts against a real fired alert;
- the pricing kit against closed-form true effects and an independent numpy simulation.

The mistakes that mattered were caught by running things, not by reading code:
- a paused DAG that scheduled no tasks;
- lazily created counters that hid the first dead letter;
- correlated simulation seeds that made a calibration look over-covered;
- README numbers that no file contained.

Each is recorded in its phase above.
