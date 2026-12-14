# Real A/B-test datasets (phase 11)

Three public, randomized experiments, imported as the platform's own events
(`docs/DESIGN.md` §17). **The repo ships only the code that downloads them;**
`data/` is not committed, and neither is any credential.

```bash
make datasets              # download into data/raw/<key>/, verify SHA-256 (datasets/manifest.yaml),
                           # adapt into data/datasets/<name>/, profile -> docs/datasets/<key>.md
make datasets-check        # direct replay -> SQL analysis vs the pandas reference
make datasets-kafka        # Kafka replay -> sink -> analysis; must equal the direct mode (make up)
make datasets-realchecks   # placebo A/A, semi-synthetic lift recovery, delta vs bootstrap
make datasets-replay-bench # replay + sink throughput on the full Criteo dataset (make up)
make demo                  # the three datasets on the full stack
```

Criteo is 14M rows (a 3.2 GB CSV). `python -m datasets adapt criteo_uplift --sample 0.05`
keeps a deterministic 5% of users (xxHash64 of the unit id); `make datasets`
adapts both, and the demo uses the sample. The full dataset's analysis takes
about 7 s and 7.7 GiB with DuckDB's default memory limit
(`ABP_DUCKDB_MEMORY_LIMIT=2GB`: about 19 s, 2.3 GiB; docs/results/v2/analysis-bench*.txt).

Credentials: `KAGGLE_API_TOKEN` (Kaggle → Settings → API → Create New Token),
or `KAGGLE_USERNAME` + `KAGGLE_KEY`, or `~/.kaggle/kaggle.json`. The Makefile
reads `.env` if present. Without credentials, or when a download fails,
`make datasets` prints where to download each file by hand and continues with
the datasets that are present; a file placed by hand is checked against the
same checksum.

| Key | Source | Rows | License (as stated) | Fixture in `datasets/fixtures/` |
|---|---|---|---|---|
| `hillstrom` | Kaggle [`bofulee/kevin-hillstrom-minethatdata-e-mailanalytics`](https://www.kaggle.com/datasets/bofulee/kevin-hillstrom-minethatdata-e-mailanalytics), originally Kevin Hillstrom's MineThatData E-Mail Analytics and Data Mining Challenge (2008) | 64,000 | Kaggle upload: Apache-2.0. The original was published openly by the author for the challenge. | 1,000 real rows (deterministic sample), with this attribution |
| `cookie_cats` | Kaggle [`mursideyarkin/mobile-games-ab-testing-cookie-cats`](https://www.kaggle.com/datasets/mursideyarkin/mobile-games-ab-testing-cookie-cats), from a DataCamp project; the game is by Tactile Entertainment | 90,189 | Kaggle upload: "other" (not specified) | synthetic rows, same schema (redistribution not clearly allowed) |
| `criteo_uplift` | Kaggle [`arashnic/uplift-modeling`](https://www.kaggle.com/datasets/arashnic/uplift-modeling), file `criteo-uplift-v2.1.csv`; created by the Criteo AI Lab | 13,979,592 | Kaggle upload: CC0-1.0. **Criteo's own release is CC BY-NC-SA 4.0**; the stricter license is assumed: non-commercial use, no rows redistributed. | synthetic rows, same schema |

Citations:
- K. Hillstrom, "The MineThatData E-Mail Analytics And Data Mining Challenge", MineThatData blog, March 2008.
- Cookie Cats A/B test: DataCamp project "Mobile Games A/B Testing with Cookie Cats"; game by Tactile Entertainment.
- E. Diemert, A. Betlei, C. Renaudin, M.-R. Amini, "A Large Scale Benchmark for Uplift Modeling", AdKDD 2018 (Criteo AI Lab).

## Layout

| Path | What |
|---|---|
| `catalog.py` | slugs, file names, expected columns |
| `download.py` | `make datasets`: kagglehub download, checksum manifest, manual fallback |
| `frames.py` | raw CSV → one row per unit (renaming only) |
| `experiments.py` | arms, intended split, metrics, the synthetic calendar |
| `adapters/` | one row per unit → exposure/metric events; each module documents its synthesized timestamps |
| `adapt.py` | writes `data/datasets/<name>/{events.tsv, registry.json, units.csv.gz, meta.json}` |
| `reference.py`, `profile.py` | the pandas/scipy reference and `docs/datasets/<key>.md` |
| `check.py`, `compare.py` | pipeline results vs the reference; two result sets (Kafka vs direct) column by column |
| `summary.py` | the pipeline's results per dataset (`docs/results/datasets/summary.txt`) |
| `register.py` | registers the imported experiments in Postgres (`source = 'imported'`) |
| `realchecks.py` | placebo A/A, semi-synthetic recovery, delta vs bootstrap |
| `fixtures.py`, `fixtures/` | ~1,000-row CSVs for CI in the raw layout (`--raw datasets/fixtures`): Hillstrom a real sample, the others synthetic (D64) |
