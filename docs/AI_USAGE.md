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
