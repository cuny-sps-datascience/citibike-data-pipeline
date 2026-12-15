# Results: 100-station MVP (Nov 9–13, 2026)

## Data (00_setup)
- Source: professor's `silver_station_status`, 2026-08-21 21:38 → 2026-10-26 03:58 UTC; 47,144,741 rows; 2,531 stations.
- Quality flags dropped (~2.5k rows, 0.005%): parse errors, missing required values, negative counts, e-bikes exceeding total. Placeholder `last_reported` values set to NULL, row kept.
- Snapshot cadence: median gap 5.0 min, p90 5.02, p99 6.02; 0.053% of gaps > 10 min (the as-of tolerance).

## Live collector
- `gbfs.citibikenyc.com` reachable from Databricks Free Edition; ~2,520 stations per snapshot.
- Finding (Nov 10): collecting every 15 min left every live state ~14 min old, outside the 10-min freshness window the model was trained with, so scoring produced nothing. Fix: a separate collector job every 5 min (matches the historical cadence); `citibank_live` runs score → monitor every 15 min. `04_score_live` now fails loudly when no station is eligible.

## Labels and features (02)
- 2,518 of 2,531 historical stations present in the live feed. 100 MVP stations: 50 high event-rate + 50 seeded random, coverage ≥ 90%.
- Stratum rates: high event-rate empty 2.1% / full 47.6%; seeded random empty 3.7% / full 8.7%.
- 626,500 grid rows; 621,360 eligible (99.2%). Exclusions: not operating at t 3,028; no snapshot at t 1,500; no snapshot at t+15 497; not operating at t+15 115.
- Data-quality checks: 0 duplicate keys, 0 leakage, 0 labels outside (t+5, t+15], 0 negative counts.

## Split (03)
- Train < 2026-10-12 (60-min embargo); validation Oct 12–19; test Oct 19–26.
- Rows / empty / full: train 487,030 / 2.67% / 27.5%; validation 65,130 / 3.48% / 30.1%; test 68,408 / 4.16% / 30.6%. Event rates rise over time (limitation).

## Target leakage found and fixed (Nov 11)
- v1 joined station × hour priors fit on all training rows back onto those same rows: each row's own label was inside its prior.
- Detected by the 06 ablation: adding station habits dropped empty validation PR-AUC 0.870 → 0.779.
- Fix (v2): training rows get out-of-fold priors (each 7-day block's priors fit on the other blocks). Validation, test and live unchanged.
- Check: correlation of prior with label, empty in-sample 0.531 vs out-of-fold 0.484; full 0.568 vs 0.509.
- Confirmed: adding station habits to empty gradient boosting now 0.870 → 0.867 (neutral), not −0.09.

## Test results v2 (current; thresholds tuned on validation, max F1)
| Target | Model | val PR-AUC | test PR-AUC | test ROC-AUC | test Brier | Precision | Recall |
|---|---|---|---|---|---|---|---|
| empty | persistence (calibrated) | 0.667 | 0.692 | 0.910 | 0.0132 | 0.828 | 0.827 |
| empty | station × hour prior | 0.326 | 0.371 | 0.887 | 0.0322 | 0.428 | 0.420 |
| empty | logistic regression | 0.805 | 0.830 | 0.990 | 0.0123 | 0.833 | 0.822 |
| empty | **gradient boosting (champion)** | 0.864 | 0.881 | 0.993 | 0.0114 | 0.823 | 0.835 |
| full | persistence (calibrated) | 0.893 | 0.897 | 0.955 | 0.0368 | 0.937 | 0.937 |
| full | station × hour prior | 0.611 | 0.593 | 0.810 | 0.1611 | 0.527 | 0.852 |
| full | logistic regression | 0.955 | 0.959 | 0.983 | 0.0347 | 0.941 | 0.934 |
| full | **gradient boosting (champion)** | 0.972 | 0.974 | 0.989 | 0.0312 | 0.945 | 0.932 |

- Champions: empty threshold 0.400, full threshold 0.472.
- Brier skill vs persistence: empty 13.2% (v1 3.8%), full 15.2% (v1 10.3%).
- Validation ranking matched test ranking for both targets.

## Live accuracy
| Live period (UTC) | Models | Forecasts with outcomes | Brier empty | Brier full | Mean predicted − observed (empty / full) | Empty onsets caught |
|---|---|---|---|---|---|---|
| Nov 11–12 | v1 | 9,746 | 0.0140 | 0.0272 | −0.0018 / −0.0042 | 3 of 84 |
| Nov 12–13 | v2 | 9,114 | 0.0089 | 0.0198 | −0.0015 / −0.0066 | 5 of 45 |

Different days, so not a controlled v1/v2 comparison; small onset counts.

## 06 analysis (v2 models)
### 15-minute transitions (all eligible rows; % of row)
| State at t | → empty | → neither | → full | Rows |
|---|---|---|---|---|
| empty | 78.99 | 20.06 | 0.94 | 18,109 |
| neither | 0.84 | 96.35 | 2.81 | 429,824 |
| full | 0.12 | 6.95 | 92.93 | 173,427 |

31,748 of 621,360 rows (5.1%) change state within 15 minutes.

### Transitions on the test week
| Target | Subset | Rows | Events | Event rate | Model PR-AUC | No-skill | Precision | Recall | Caught |
|---|---|---|---|---|---|---|---|---|---|
| empty | onset | 65,567 | 493 | 0.75% | 0.277 | 0.0075 | 0.439 | 0.166 | 82 |
| empty | recovery | 2,841 | 488 | 17.2% | 0.374 | 0.172 | 0.582 | 0.168 | 82 |
| full | onset | 47,473 | 1,318 | 2.8% | 0.244 | 0.028 | 0.600 | 0.018 | 24 |
| full | recovery | 20,935 | 1,317 | 6.3% | 0.342 | 0.063 | 0.601 | 0.149 | 196 |

### By station group (test week)
| Group | Target | Event rate | Persistence PR-AUC | Model PR-AUC | Brier skill |
|---|---|---|---|---|---|
| high event-rate | empty | 2.89% | 0.827 | 0.943 | 8.9% |
| high event-rate | full | 50.2% | 0.941 | 0.980 | 8.0% |
| seeded random | empty | 5.43% | 0.628 | 0.839 | 14.5% |
| seeded random | full | 11.0% | 0.717 | 0.918 | 23.7% |

### Permutation importance (validation PR-AUC drop)
- Empty (base 0.864): current state 0.809; time 0.040; station habits 0.029; momentum 0.018; freshness 0.000.
- Full (base 0.972): current state 0.604; time 0.014; station habits 0.007; momentum 0.003; freshness 0.000.

### Ablation (validation PR-AUC, empty, gradient boosting)
Current state 0.819 → + momentum 0.848 → + time 0.870 → + habits 0.867 → + freshness 0.869. Persistence 0.667.
