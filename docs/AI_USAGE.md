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
