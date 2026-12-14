# Results: full network (run Nov 26–28, 2026)

Scope `full`: every station with ≥ 90% training-period coverage that is in the live feed (~2,300 stations; 14.57M rows). Same split as the MVP (train < Oct 12 − 60 min; validation Oct 12–18; test Oct 19–25). Validation and test ≈ 1.5M rows each.

## Test week (Oct 19–25)
| Target | Model | PR-AUC | Brier | Brier skill vs calibrated persistence |
|---|---|---|---|---|
| Empty (4.8% of rows) | **Gradient boosting (champion)** | **0.854** | **0.01443** | **15.8%** |
| | Logistic regression | 0.790 | 0.01578 | 8.0% |
| | Persistence | 0.648 | 0.01715 (calibrated) | — |
| | Station × hour prior | 0.305 | 0.03845 | — |
| Full (10.1%) | **Gradient boosting (champion)** | **0.913** | **0.02328** | **17.3%** |
| | Logistic regression | 0.877 | 0.02562 | 9.0% |
| | Persistence | 0.733 | 0.02816 (calibrated) | — |
| | Station × hour prior | 0.396 | 0.07271 | — |

Validation PR-AUC: empty 0.848, full 0.912, matching test, so no overfitting to the validation week. Thresholds (validation F1): empty 0.473, full 0.485.

## Versus the 100-station MVP
| | MVP test PR-AUC (persistence) | Full test PR-AUC (persistence) | MVP Brier skill | Full Brier skill |
|---|---|---|---|---|
| Empty | 0.881 (0.692) | 0.854 (0.648) | 13.2% | 15.8% |
| Full | 0.974 (0.897) | 0.913 (0.733) | 15.2% | 17.3% |

Absolute PR-AUC is lower on the full network because persistence is weaker there (more stations, fewer long empty/full spells). The model's margin over persistence and its Brier skill are larger.

## Runtime (serverless, Free Edition, `run_timings`)
- 02 full: 46.8 s (features for all 2,526 stations 35.2 s; quality 3.4 s; selected stations 8.2 s).
- 03 full: 210.7 s of timed steps (pull 4.5M rows to pandas 23 s; priors 14 s; gradient-boosting fits 48–58 s each on 1.5M rows; logistic fits 15–16 s; scoring 3M rows 2–17 s). Two runs (Nov 27, Nov 28) within 0.1 s of each other. MLflow logging not included.
