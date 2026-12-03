# AI usage log

What was produced with AI help (Claude Code), and how it was checked. Newest last.

## Phase 0: design and scaffold

| Artifact | AI involvement | How it was verified |
|---|---|---|
| `docs/DESIGN.md` | Drafted by Claude Code from the project brief and phase prompts. | Formulas were written by the AI from its knowledge of the cited papers (Tang et al. 2010; Deng et al. 2013; Johari et al. 2022) and have **not yet** been checked against the papers or numerically. Phase 3 tests each one against scipy/statsmodels or a closed-form example; until then they count as unverified. Human review pending. |
| `docs/DECISIONS.md` D1–D11 | Drafted by Claude Code. | Reviewed for consistency with DESIGN.md. |
| `proto/abplatform/v1/*.proto` | Written by Claude Code. | `buf lint` (STANDARD) passes; `buf generate` succeeds; a Go round-trip test (`proto/gen_test.go`) marshals and unmarshals an `ExposureEvent`. |
| `assignment/migrations/0001_init.sql` | Written by Claude Code. | Applied to Postgres 16.16 in docker compose; re-run is a no-op. Manual constraint checks inside a rolled-back transaction: overlapping live allocations in one layer, out-of-range buckets, an allocation in the wrong layer, overlapping variant splits, `running` without `started_at`, and UPDATE on `config_versions` were all rejected, and adjacent ranges were accepted. These checks are not yet automated tests (phase 1). |
| Makefile, docker-compose, CI workflow, `migrate.sh`, scaffold packages | Written by Claude Code. | `make up`, `make migrate` (twice), `make proto`, `make lint`, `make test` run locally and pass. CI has not run yet: no GitHub remote. |
