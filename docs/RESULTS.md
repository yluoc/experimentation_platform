# Results

What the platform was measured to do. Every number comes from a raw output file under `docs/results/`, produced by the command named in that section. The README's headline tables are a subset of this page.

## 1. Statistics on simulated experiments

Simulated experiments have exactly known true effects, so they can show that the statistics are calibrated. `make validate` (about 25 minutes, fixed seeds) writes [`results/validation/`](results/validation/); the generated table is [summary.md](results/validation/summary.md).

To keep thousands of runs fast, each simulated experiment skips Kafka. The simulator's events go through a numpy twin of the SQL suffstats stages, then the production `analysis.results` code (D29). Section 1.6 shows the twin matches the real pipeline.

### 1.1 A/A false-positive rate (2,000 runs × 10,000 users, α = 0.05)

| Metric | Raw | CUPED |
|---|---|---|
| sessions | 0.041 [0.032, 0.050] | 0.044 [0.035, 0.054] |
| revenue (heavy-tailed) | 0.053 [0.044, 0.064] | 0.054 [0.045, 0.065] |
| CTR (ratio, delta method) | 0.051 [0.042, 0.062] | — |

Every CI contains 0.05, and the p-values are uniform (KS p ≥ 0.07). Sessions raw only just contains it. A direct check of the SE calibration on the saved runs found nothing wrong (E[z²] = 0.985 ± 0.030).

### 1.2 Injected effects: coverage, power, CUPED

The setup is 9 cells ({5k, 20k, 80k users} × {+1%, +2%, +5%}), 1,000 runs each.
- **CI coverage:** raw pooled 0.9497 (27/27 cell CIs contain 0.95); CUPED pooled 0.9479 (17/18).
- **Bias:** none detectable, except revenue at 5k users. There the relative lift is biased up by the known O(1/n) term of a ratio of means, which the suite predicts from each run (18/18 cells match).
- **CUPED variance reduction:** sessions 43.8%, revenue 0.9%. Revenue comes from rare purchases the pre-period can't predict (D9).
- **Sample size for 80% power, sessions +2%:** 149,848 users raw vs 84,177 with CUPED (44% fewer). Simulated at those sizes, power is 0.797 and 0.796.

### 1.3 Ratio metric: naive test vs delta method

CTR is clicks/impressions per user. A naive per-impression test covers the true difference 58.0% of the time, because its CI is 0.41× too narrow. The delta method covers it 95.2% of the time.

### 1.4 Peeking (28 daily looks, A/A)

| Metric | Single test, day 28 | Naive: stop at first p < 0.05 | mSPRT, τ 2% |
|---|---|---|---|
| sessions | 0.057 | 0.173 [0.157, 0.191] | 0.004 [0.002, 0.009] |
| revenue | 0.048 | 0.285 [0.265, 0.305] | 0.000 [0.000, 0.002] |
| CTR | 0.048 | 0.190 [0.173, 0.208] | 0.001 [0.000, 0.004] |

The always-valid p-value is safe to peek at, but costs power. At +5% sessions it detects 0.171 vs 0.736 for one fixed-horizon test, partly because the default τ is on the wrong scale (D32).

### 1.5 Sample-ratio mismatch (≈189k units, χ² at α = 0.001)

| Treatment exposures lost | Detected (uniform loss) | Detected (light users lost) | Theory |
|---|---|---|---|
| 0.5% | 0.007 | 0.023 | 0.014 |
| 1% | 0.157 [0.117, 0.203] | 0.153 | 0.133 |
| 2% | 0.840 | 0.873 | 0.859 |

- False alarms over 16,300 fault-free runs: 0.0007 (nominal 0.001).
- Random loss causes an SRM but no bias. Losing 2% of light users' exposures biases an A/A test by **+1.18 pp**, a false "win" larger than most real effects. That is why an SRM flag blocks the scorecard (D30).

### 1.6 Real pipeline = fast path

`make validate-kafka`: one experiment through simulator → Kafka → sink → Parquet → SQL engine, compared with the in-memory fast path on the same seed. All 196 rows match. The largest relative difference is 8.3e-15 in the sufficient statistics and 2.9e-11 in the results ([v2/validation/e2e.json](results/v2/validation/e2e.json)).

## 2. Real datasets

Three public A/B tests run through the whole platform as imported experiments: adapter → events → Kafka or Parquet → SQL engine → dashboard. Sources and licenses are in [datasets/README.md](../datasets/README.md) and schemas in [datasets/](datasets/). The datasets have no timestamps, so event times are synthesized inside each dataset's window (D60). Arms and outcomes are the datasets' own.

Real data has no known true effect. These runs therefore show that the pipeline reproduces an independent analysis and stays calibrated on real outcomes; the simulator in section 1 shows the statistics are calibrated.

### 2.1 Headline results ([summary.txt](results/datasets/summary.txt))

| Experiment | Metric | Lift [95% CI] | p |
|---|---|---|---|
| Hillstrom, men's e-mail vs none (64,000 customers) | spend | +117.9% [+54.4%, +181.4%] | 1.2e-07 |
| Hillstrom, women's e-mail vs none | spend | +65.0% [+14.9%, +115.1%] | 0.0011 |
| Cookie Cats, gate at level 40 vs 30 (90,189 players) | day-7 retention | −4.31% [−6.92%, −1.70%] | 0.0016 |
| Criteo, ads vs 15% holdout (13,979,592 users) | visits | +27.07% [+26.15%, +27.99%] | <1e-300 |

Criteo is intent to treat: only 3.6% of the treated arm actually saw an ad.

### 2.2 Correctness checks

- **Same answer as an independent pandas/scipy analysis of the raw CSVs:** Hillstrom 88/88, Cookie Cats 33/33 and Criteo 33/33 fields (33/33 on the 5% sample too), largest relative difference 1.68e-13 ([v2/datasets/check_*.txt](results/v2/datasets/)). Command: `make datasets-check`.
- **Kafka mode = direct-to-Parquet mode:** 2,085, 954 and 705 floats bit-identical ([v2/datasets/kafka_vs_direct_*.txt](results/v2/datasets/)). Command: `make datasets-kafka`.
- **Delta method vs bootstrap** for conversions per visit: CI widths agree within 3% ([realchecks.json](results/datasets/realchecks.json)).

### 2.3 What the real data showed

- **SRM.** Hillstrom p = 0.896 and Criteo p = 0.999. Cookie Cats has p = 0.0086 (44,700 vs 45,489), a real property of the published data. It is above the 0.001 threshold, so the result stays trusted.
- **CUPED on Hillstrom spend** reduces variance by only 0.04%, because past-year spend barely predicts two-week spend (r = 0.022). Cookie Cats and Criteo have no pre-period, and the scorecard says "CUPED not applicable".
- **Placebo A/A** (control split in two, 1,000×; [realchecks.json](results/datasets/realchecks.json)): proportions and ratios give 4.2–6.8% false positives. Cookie Cats game rounds gives 0.4%: one player with 49,854 rounds makes Welch very conservative there.
- **Injected +5% on Hillstrom spend:** the CI covers the truth in 93.6% [91.9, 95.0] of 1,000 splits.
- **Replay throughput** on full Criteo (14.68M events; [replay.txt](results/datasets/replay.txt)): direct mode 516k events/s, Kafka producer 785k events/s, sink 294k rows/s.

## 3. Pricing kit

An example fare service A/B tests two surge-pricing rules with the real SDK ([INTEGRATION_PRICING.md](INTEGRATION_PRICING.md)). The treatment rule raises fares 8% and lowers booking probability by 2 pp. The demand model has closed-form true effects.

**`make pricing-demo`** ([pricing/demo.txt](results/v2/pricing/demo.txt)): 40,000 riders through the SDK, Kafka, the sink and Airflow. SRM passes, every CI contains its true effect, and an A/A experiment in a second layer shows no difference. The table is in the README.

**Calibration** (offline: sim → `replay -mode parquet` → SQL engine, 10,000 riders per run):

| Seeds | A/A false-positive rate (4 metrics) | A/B CI coverage (4 metrics) | File |
|---|---|---|---|
| 1–200 (`make pricing-aa`) | 0.055–0.070, all CIs contain 0.05 | 0.910–0.950; booking conversion 0.910 [0.861, 0.946] | [aa_fpr.txt](results/v2/pricing/aa_fpr.txt) |
| 201–600 | 0.035–0.062, all CIs contain 0.05 | 0.940–0.960, all CIs contain 0.95 | [seeds-201-600/aa_fpr.txt](results/v2/pricing/seeds-201-600/aa_fpr.txt) |

On seeds 1–200, booking conversion's coverage CI excluded 0.95. Two checks put it at 95%: the 400 fresh seeds, and an independent numpy simulation of the delta method on the same model (0.944 [0.936, 0.952], [delta-check.txt](results/v2/pricing/delta-check.txt)). So the miss was chance.
