| # | Check | Result (95% CI) | Expected | Verdict |
|---|---|---|---|---|
| 1 | A/A false-positive rate, sessions, raw (2000 runs) | 0.041 [0.032, 0.050] | CI contains 0.05 | pass |
| 1 | A/A false-positive rate, sessions, cuped (2000 runs) | 0.044 [0.035, 0.054] | CI contains 0.05 | pass |
| 1 | A/A false-positive rate, revenue, raw (2000 runs) | 0.053 [0.044, 0.064] | CI contains 0.05 | pass |
| 1 | A/A false-positive rate, revenue, cuped (2000 runs) | 0.054 [0.045, 0.065] | CI contains 0.05 | pass |
| 1 | A/A false-positive rate, ctr, raw (2000 runs) | 0.051 [0.042, 0.062] | CI contains 0.05 | pass |
| 2 | 95% CI coverage, raw, 27 cells (pooled 27,000 runs) | pooled 0.9497; cells 0.939–0.960; 27/27 cell CIs contain 0.95 | ≈ 0.95 | pass |
| 2 | bias of the relative lift, raw | 24/27 cell CIs contain 0; 18/18 mean-metric cell CIs contain the predicted O(1/n) ratio bias | ≈ 95% of cells | pass |
| 2 | 95% CI coverage, cuped, 18 cells (pooled 18,000 runs) | pooled 0.9479; cells 0.932–0.959; 17/18 cell CIs contain 0.95 | ≈ 0.95 | pass |
| 2 | bias of the relative lift, cuped | 16/18 cell CIs contain 0; 17/18 mean-metric cell CIs contain the predicted O(1/n) ratio bias | ≈ 95% of cells | pass |
| 2 | CUPED variance reduction, sessions (80,000 users) | 43.8–43.8% | measured | — |
| 2 | CUPED variance reduction, revenue (80,000 users) | 0.9–0.9% | measured | — |
| 2 | users for 80% power, sessions +2% | raw 149,848; CUPED 84,177 (44% fewer) | measured | — |
| 2 | simulated power at those sizes (raw; CUPED) | 0.797 [0.771, 0.822]; 0.796 [0.770, 0.821] | ≈ 0.80 | pass |
| 3 | CTR CI coverage: delta method vs naive per-impression (9,000 runs) | delta 0.9521; naive 0.5802 (naive CI 0.41× as wide) | delta ≈ 0.95; naive under-covers | pass |
| 4 | A/A, 28 daily looks, sessions: naive stop-at-first-p<0.05 (2000 runs) | 0.173 [0.157, 0.191] | inflated above 0.05 | pass |
| 4 | same runs, mSPRT always-valid p ≤ 0.05, sessions | 0.004 [0.002, 0.009] (τ 2%); 0.007 [0.004, 0.012] (τ 5%) | ≤ 0.05 | pass |
| 4 | A/A, 28 daily looks, revenue: naive stop-at-first-p<0.05 (2000 runs) | 0.285 [0.265, 0.305] | inflated above 0.05 | pass |
| 4 | same runs, mSPRT always-valid p ≤ 0.05, revenue | 0.000 [0.000, 0.002] (τ 2%); 0.005 [0.002, 0.009] (τ 5%) | ≤ 0.05 | pass |
| 4 | A/A, 28 daily looks, ctr: naive stop-at-first-p<0.05 (2000 runs) | 0.190 [0.173, 0.208] | inflated above 0.05 | pass |
| 4 | same runs, mSPRT always-valid p ≤ 0.05, ctr | 0.001 [0.000, 0.004] (τ 2%); 0.009 [0.006, 0.015] (τ 5%) | ≤ 0.05 | pass |
| 4 | power, sessions +5%, 28 looks: fixed horizon vs mSPRT | fixed 0.736 [0.708, 0.763]; mSPRT τ 2% 0.171 [0.148, 0.196]; τ 5% 0.336 [0.307, 0.366] | mSPRT costs power | — |
| 4 | power, ctr +5%, 28 looks: fixed horizon vs mSPRT | fixed 0.837 [0.813, 0.859]; mSPRT τ 2% 0.322 [0.293, 0.352]; τ 5% 0.515 [0.484, 0.546] | mSPRT costs power | — |
| 5 | SRM detection, drop 0.5% (uniform), ≈189k units | 0.007 [0.001, 0.024] (theory 0.014) | matches noncentral χ² | pass |
| 5 | SRM detection, drop 0.5% (light_users), ≈189k units | 0.023 [0.009, 0.047] (theory 0.014) | matches noncentral χ² | pass |
| 5 | SRM detection, drop 1.0% (uniform), ≈189k units | 0.157 [0.117, 0.203] (theory 0.133) | matches noncentral χ² | pass |
| 5 | SRM detection, drop 1.0% (light_users), ≈189k units | 0.153 [0.114, 0.199] (theory 0.133) | matches noncentral χ² | pass |
| 5 | SRM detection, drop 2.0% (uniform), ≈189k units | 0.840 [0.794, 0.880] (theory 0.859) | matches noncentral χ² | pass |
| 5 | SRM detection, drop 2.0% (light_users), ≈189k units | 0.873 [0.830, 0.909] (theory 0.859) | matches noncentral χ² | pass |
| 5 | SRM false alarms, no fault (all 16,300 fault-free runs) | 0.0007 [0.0004, 0.0013] | ≈ 0.001 | pass |
| 5 | bias of sessions lift under SRM, drop 2% (uniform) | raw -0.03 pp [-0.11, +0.04]; CUPED +0.02 pp [-0.04, +0.08] | biased when the drop depends on the user | — |
| 5 | bias of sessions lift under SRM, drop 2% (light_users) | raw +1.18 pp [+1.10, +1.25]; CUPED +0.75 pp [+0.69, +0.81] | biased when the drop depends on the user | — |
| 6 | Kafka → sink → Spark vs fast path, same seed (196 suffstats rows) | counts identical; max relative difference: suffstats 9.3e-15, results 3.5e-11 | ≤ 1e-9 | pass |

Runtime of `python -m validation run --out docs/results/validation --scale 1.0`: 1343 s (aa 18 s, power 381 s, n80 342 s, peeking 235 s, srm 362 s).
End-to-end check (make validate-kafka): analysis and comparison 25 s, after the Kafka replay by deploy/simulate-e2e.sh.
