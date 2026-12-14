# Results on real datasets (phase 11)

Three public A/B tests run through the platform: Hillstrom's e-mail campaign, Cookie Cats' gate move and Criteo's ad-incrementality test. Sources, licenses and schemas are in [datasets/README.md](../datasets/README.md) and [docs/datasets/](datasets/), and the design is in [DESIGN.md §17](DESIGN.md#17-real-datasets-phase-11). Every number below comes from a file in [docs/results/datasets/](results/datasets/), produced by the command named with it.

**What these results can and cannot show.** Real data has no known true effect, so these runs cannot show the statistics are calibrated; the simulator does that (`make validate`, D59). What they show is that:

- the pipeline reproduces an independent analysis of the raw rows;
- the tests hold their false-positive rate on real, heavy-tailed outcomes;
- a lift we add ourselves is recovered.

**What is synthetic:** every timestamp (the datasets have none) and the day-−7 placement of Hillstrom's `history` (D60). Arms and outcomes are the datasets' own.

## 1. Verified schemas

`make datasets` downloads each dataset and checks its SHA-256 against [datasets/manifest.yaml](../datasets/manifest.yaml). `python -m datasets profile` then writes the schema pages. All three files matched the expected schemas.

| Dataset | Rows | Columns | Arms |
|---|---|---|---|
| Hillstrom | 64,000 | 12: `recency`, `history_segment`, `history`, `mens`, `womens`, `zip_code`, `newbie`, `channel`, `segment`, `visit`, `conversion`, `spend` | Mens E-Mail 21,307 · Womens E-Mail 21,387 · No E-Mail 21,306 |
| Cookie Cats | 90,189 | 5: `userid`, `version`, `sum_gamerounds`, `retention_1`, `retention_7` | gate_30 44,700 · gate_40 45,489 |
| Criteo uplift **v2.1** | 13,979,592 | 16: `f0`–`f11`, `treatment`, `conversion`, `visit`, `exposure` | control 2,096,937 · treatment 11,882,655 |

- **Criteo version.** The file is v2.1, the de-biased re-release.
- **Criteo treatment ratio.** ailab.criteo.com gives v2.1's ratio as .85; .846 is the v1 figure, and an early draft wrongly used it (D60).
- **Nulls.** None of the three datasets has any.

## 2. The pipeline reproduces the pandas reference

Command: `make datasets-check`. For full Criteo, add `NAMES=criteo_uplift`. (The numbers below were measured in phase 11 with the v1 Spark engine; since phase 14 the same check runs on the SQL engine and writes to `docs/results/v2/datasets/`.)

Each run goes adapter → `bin/replay -mode parquet` → analysis job (v1: Spark; now the DuckDB SQL engine). The job's final-day `results.parquet` is then compared field by field with `reference_<name>.json`, which `datasets/reference.py` computes from the raw CSV with pandas and scipy. The reference uses `scipy.stats.ttest_ind(equal_var=False)` for means, the per-unit delta method for ratios, and the delta method for relative lifts.

| Run | Fields within tolerance | File |
|---|---|---|
| hillstrom | 88/88 | [check_hillstrom.txt](results/datasets/check_hillstrom.txt) |
| cookie_cats | 33/33 | [check_cookie_cats.txt](results/datasets/check_cookie_cats.txt) |
| criteo_uplift-s0.05 (5% sample) | 33/33 | [check_criteo_uplift-s0.05.txt](results/datasets/check_criteo_uplift-s0.05.txt) |
| criteo_uplift (all 14M rows) | 33/33 | [check_criteo_uplift.txt](results/datasets/check_criteo_uplift.txt) |

**Tolerances:**
- **Counts:** must be equal.
- **Means, differences and CIs:** must agree to 1e-9 relative. The largest observed difference is 7.8e-15; both sides sum the same float64 values in a different order.
- **p-values:** must agree to 1e-6 relative, or both be below 1e-12. The largest observed difference is 1.7e-13.

**Welch vs pooled:** no differences to explain. Both sides use Welch, because the platform uses Welch on purpose (unequal arm sizes and variances, e.g. Criteo's 15/85; [DESIGN.md §9](DESIGN.md#9-analysis-method)).

### The results

Primary metric first; relative lift with its 95% CI; p from Welch (means) or z (ratio). From [summary.txt](results/datasets/summary.txt) (`python -m datasets summary`).

| Experiment | Arm | Metric | Control | Treatment | Lift [95% CI] | p |
|---|---|---|---|---|---|---|
| hillstrom | mens_email | spend ($/customer) | 0.6528 | 1.423 | +117.9% [+54.4%, +181.4%] | 1.2e-07 |
| | | visit | 0.1062 | 0.1828 | +72.1% [+63.8%, +80.4%] | 1.4e-112 |
| | | conversion | 0.00573 | 0.01253 | +118.8% [+72.2%, +165.5%] | 1.5e-13 |
| | | conversion_per_visit | 0.0539 | 0.0686 | +27.1% [+0.7%, +53.6%] | 0.019 |
| hillstrom | womens_email | spend | 0.6528 | 1.077 | +65.0% [+14.9%, +115.1%] | 0.0011 |
| | | visit | 0.1062 | 0.1514 | +42.6% [+35.4%, +49.8%] | 2.4e-44 |
| | | conversion | 0.00573 | 0.00884 | +54.3% [+19.3%, +89.3%] | 1.6e-04 |
| | | conversion_per_visit | 0.0539 | 0.0584 | +8.2% [−15.7%, +32.2%] | 0.48 |
| cookie_cats | gate_40 | active_d7 (day-7 retention) | 0.1902 | 0.1820 | −4.31% [−6.92%, −1.70%] | 0.0016 |
| | | active_d1 | 0.4482 | 0.4423 | −1.32% [−2.76%, +0.12%] | 0.074 |
| | | gamerounds | 52.46 | 51.30 | −2.2% [−7.0%, +2.6%] | 0.38 |
| criteo_uplift (all rows) | treatment | visit | 0.0382 | 0.04854 | +27.07% [+26.15%, +27.99%] | <1e-300 |
| | | conversion | 0.001938 | 0.003089 | +59.4% [+54.3%, +64.6%] | 3.5e-246 |
| | | conversion_per_visit | 0.0507 | 0.0636 | +25.5% [+21.5%, +29.4%] | 1.7e-53 |

**Reading the results:**
- **Hillstrom:** both e-mails lift visits, conversions and spend. The men's e-mail lifts all three more.
- **Cookie Cats:** moving the first gate from level 30 to 40 lowers day-7 retention by 4.3% relative (0.82 points). That is the known result for this dataset.
- **Criteo** is intent to treat. It measures eligibility for ads, diluted by the treated users who never saw one. Only 3.6% of the treated arm has `exposure` = 1.

## 3. SRM on real data

The pipeline's SRM p-value (χ², against the intended split registered in Postgres) is identical to the profile's pandas χ² in each case.

| Dataset | Arms | Intended | SRM p | Verdict |
|---|---|---|---|---|
| Hillstrom | 21,306 / 21,307 / 21,387 | 1/3 each | 0.896 | OK |
| Cookie Cats | 44,700 / 45,489 | 50/50 | **0.0086** | suspicious, but not flagged: above the platform's 0.001 threshold (D66) |
| Criteo (all rows) | 2,096,937 / 11,882,655 | 15/85 | 0.999 | OK: control is 15.000% |
| Criteo (5% sample) | 105,008 / 593,223 | 15/85 | 0.36 | OK |

**Cookie Cats' imbalance:** 789 more players in gate_40 is a real property of the published data, not an artefact of the adapter (assignment is the dataset's own).

**Why it isn't flagged:** the platform flags SRM at p < 0.001 (`analysis/stats/srm.py`), the usual industry threshold. It is strict because the check runs on every experiment every day, and a 0.05 threshold would raise a false alarm on 1 in 20 healthy experiments. So the result stays trusted and the dashboard shows no banner. At p = 0.0086 an analyst should still ask why gate_40 has 1.8% more players. The dataset's documentation doesn't say.

## 4. CUPED on Hillstrom spend

The pre-period covariate is each customer's `history`, their past-year spend, emitted as a `spend` event at day −7. CUPED works mechanically: θ = 0.00127, and the CUPED lift moves from +117.9% to +117.3%. The variance reduction is negligible, though:

| Arm | Variance reduction | corr(history, spend) |
|---|---|---|
| mens_email vs control | **0.043%** | 0.025 (mens arm) |
| womens_email vs control | **0.036%** | 0.023 (womens arm) |

Two-week spend is almost unrelated to past-year spend: correlation 0.022 over all 64,000 customers. Spend is zero for 99.4% of the control arm and a few hundred dollars for the rest, and past spend does not predict who those few are. This is the honest result for this covariate (D66). The simulator's CUPED benchmark (`make validate`) shows the method working where the covariate is informative.

**Cookie Cats and Criteo** have no pre-period data. The scorecard says "CUPED not applicable" instead of showing a fake 0% (D62).

## 5. Placebo A/A tests on real data

Command: `make datasets-realchecks` → [realchecks.json](results/datasets/realchecks.json), seed 20261206.

The control arm of each dataset is split at random into two fake arms (50/50), 1,000 times, and compared with the platform's own tests at α = 0.05. The CIs are 95% Clopper–Pearson. A calibrated test is near 0.05.

| Dataset (control units) | Metric | False-positive rate [95% CI] |
|---|---|---|
| Hillstrom (21,306) | spend (heavy-tailed) | 0.035 [0.024, 0.048] |
| | spend, CUPED | 0.036 [0.025, 0.049] |
| | visit | 0.053 [0.040, 0.069] |
| | conversion | 0.045 [0.033, 0.060] |
| | conversion_per_visit (ratio, delta method) | 0.046 [0.034, 0.061] |
| Cookie Cats (44,700) | active_d7 | 0.068 [0.053, 0.085] |
| | active_d1 | 0.042 [0.030, 0.056] |
| | gamerounds (heavy-tailed) | **0.004 [0.001, 0.010]** |
| Criteo 5% sample (105,008) | visit | 0.047 [0.035, 0.062] |
| | conversion | 0.051 [0.038, 0.067] |
| | conversion_per_visit | 0.053 [0.040, 0.069] |

**Reading the table:**
- **The well-behaved cases.** Proportions and ratios sit at 5%. Hillstrom spend is slightly conservative (3.5%): with 122 non-zero values in 21,306, the t statistic's tails are lighter than normal.
- **Cookie Cats' `gamerounds` is very conservative (0.4%).** One control player has 49,854 rounds, against a mean of 52.5. They alone raise the arm's SD from 102 to 257, and the half that draws them gets a huge standard error. Welch's test stays valid (it rejects less, not more), but it loses power. A production platform would winsorise or cap this metric; we report it untreated, as the brief asks.
- **Cookie Cats' `active_d7` at 6.8% [5.3, 8.5]** is the one rate whose CI excludes 5%. With 11 rates tested, one CI missing 5% is about what chance predicts. A binary outcome with 22,000 units per half is where the z-approximation is most accurate, so we read it as chance, not a defect.

## 6. Semi-synthetic lift recovery (Hillstrom spend)

Same placebo split of the Hillstrom control arm, then one half's spend is multiplied by 1.05, so the true relative lift is +5% by construction. Over 1,000 splits:

| | Raw (Welch) | CUPED |
|---|---|---|
| CI coverage of the true +5% | **93.6% [91.9%, 95.0%]** | **93.5% [91.8%, 94.9%]** |
| Median estimate | +6.4% | +6.3% |
| Mean estimate | +9.6% | +9.6% |

- **Coverage is close to nominal:** 95% is at the edge of the CI.
- **The mean is biased upward,** and the reason is known. The relative lift is a ratio of two means, and E[1/X̄] > 1/E[X̄] (Jensen). With spend non-zero for 0.57% of customers, each half's mean is very noisy. The first-order bias term var(spend) / (mean² · n/2) is 0.030, the same order as the 4.6-point gap; the higher-order terms are not small at this CV.
- **The median** (+6.4%) is closer to the truth. The absolute effect (dollars per customer) has no such ratio bias.

## 7. Delta method vs bootstrap for `conversion_per_visit`

The ratio metric (Σ conversions / Σ visits): delta-method 95% CI of the difference against a percentile bootstrap. The bootstrap uses 2,000 Poisson-weighted resamples of units within each arm (D65).

| Comparison | Difference | Delta-method CI | Bootstrap CI | Width ratio (delta / bootstrap) |
|---|---|---|---|---|
| Hillstrom mens_email − no_email | 0.01463 | [0.00240, 0.02687] | [0.00266, 0.02651] | 1.026 |
| Hillstrom womens_email − no_email | 0.00443 | [−0.00789, 0.01676] | [−0.00777, 0.01655] | 1.014 |
| Criteo treatment − control (5% sample) | 0.01551 | [0.00831, 0.02272] | [0.00806, 0.02245] | 1.002 |

The delta method agrees with the bootstrap to within 3% of the CI width on every comparison, including Hillstrom's small conversion counts (122 control conversions).

## 8. Kafka mode = direct mode

Command: `make datasets-kafka`; full Criteo with `NAMES=criteo_uplift`.

Each dataset is replayed into Redpanda (keyed by `unit_id`, event-time order), written to Parquet by the sink, analysed, and compared with the direct-mode results, every column of every snapshot row.

| Run | Rows × columns | Float values bit-identical | File |
|---|---|---|---|
| hillstrom | 180 × 40 | 2,085 / 2,085 | [kafka_vs_direct_hillstrom.txt](results/datasets/kafka_vs_direct_hillstrom.txt) |
| cookie_cats | 126 × 40 | 954 / 954 | [kafka_vs_direct_cookie_cats.txt](results/datasets/kafka_vs_direct_cookie_cats.txt) |
| criteo_uplift-s0.05 | 90 × 40 | 705 / 705 | [kafka_vs_direct_criteo_uplift-s0.05.txt](results/datasets/kafka_vs_direct_criteo_uplift-s0.05.txt) |
| criteo_uplift (all rows) | 90 × 40 | 705 / 705 | [kafka_vs_direct_criteo_uplift.txt](results/datasets/kafka_vs_direct_criteo_uplift.txt) |

## 9. Replay and sink throughput (full Criteo)

Command: `make datasets-replay-bench` → [replay.txt](results/datasets/replay.txt).

The input is the **full** Criteo dataset: 13,979,592 exposures + 697,703 metric events = 14,677,295 events, a 1.6 GB TSV. The machine is a Ryzen 9 7845HX (24 logical CPUs) under WSL2, with single-node Redpanda in Docker.

| Path | Events | Time | Throughput |
|---|---|---|---|
| Direct mode (`replay -mode parquet`, TSV → Parquet) | 14,677,295 | 28.4 s | 516k events/s |
| Kafka mode: replay → Redpanda (producer side) | 14,677,295 | 18.7 s | 785k events/s |
| Kafka mode: sink, Redpanda → Parquet (active time) | 14,677,295 rows, 3,095 files | 49.9 s | 294k rows/s |
| Paced: Hillstrom, 21.67 days of event time at `-speedup 30000` | 138,550 | 62.4 s (expected 62.4 s) | — |

The sink is the bottleneck of the Kafka path, at about 0.4× the producer's rate. Its time includes writing 3,095 hourly files: 14 days × 24 hours × 6 partitions × 2 topics, mostly small.
