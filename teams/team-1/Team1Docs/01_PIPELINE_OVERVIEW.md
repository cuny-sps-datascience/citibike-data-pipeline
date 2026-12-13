# Citi Bike Forecast: Pipeline Overview (Team 1)

Nov 29, 2026 · Candace Grant

## Goal and what is measured

The pipeline predicts, every 15 minutes, the probability that each Citi Bike station will be **empty** (no bikes) or **full** (no open docks) **15 minutes later**. It runs on Databricks Free Edition (serverless, Unity Catalog schema `workspace.citibike`; full-network experiments in `workspace.citibike_full`).

- **Baseline to beat:** persistence ("the station will stay as it is now"), which is right about 95% of the time because most stations do not change state in 15 minutes.
- **Primary metric:** PR-AUC, because empty and full are rare (about 5% and 10% of station-times).
- **Probability quality:** Brier score and Brier skill (error reduction versus persistence), plus calibration.
- **Hard cases:** onsets, when a station that is fine now becomes empty or full within 15 minutes. Persistence never catches these.
- **Honest evaluation:** chronological split (train before Oct 12, validation Oct 12–18, test Oct 19–25, 60-minute embargo), features use only data at or before t, and comparisons use paired bootstrap confidence intervals over station-days.

## Historical vs live: two halves, one model

The **historical** half learns and tests on the snapshots the professor shared (Aug 21 to Oct 26). The **live** half pulls Citi Bike's public feed and applies the model in real time. They meet at the registered champion model, and retraining (12) feeds new live data back into it.

![Pipeline: historical and live halves](pipeline_diagram.png)

Models are only compared on historical data, where the true outcome of every row is known; live data is used to serve forecasts and to check the champion after the fact.

## What each file does

All files live in `teams/team-1/` on the team-1 branch and in the Databricks `citibike` folder. Notebooks 02, 03, 06, 10, 11 and 12 have a **Station scope** switch: `mvp` (the original 100 stations, the live system) or `full` (about 2,300 stations, separate schema and models).

| File | Half | What it does | Main output |
| --- | --- | --- | --- |
| `config.py` | Shared | Every setting: table names, 15-minute grid and horizon, split dates, sample sizes, scope switch | (settings) |
| `citibike_lib.py` | Shared | Shared functions: feature building, station selection, priors, metrics, bootstrap, run-time logging | (functions) |
| `00_setup` | Historical | Copies the professor's station snapshots into one standard format and checks them | `std_station_status_hist`, `std_station_info` |
| `01_live_collector` | Live | Reads the classroom archive's 5-minute snapshots of the Citi Bike feed for every station | `live_station_status` |
| `02_labels_features` | Historical | Picks stations with ≥ 90% data coverage; builds features at t and the empty/full outcome at t+15 | `features_labels_15m`, `mvp_stations`, `split_config` |
| `03_train_evaluate` | Historical | Trains persistence, station-hour habit, logistic regression and gradient boosting; picks the winner on validation; registers it | `model_comparison`, models `@champion` |
| `04_score_live` | Live | Loads the champion and forecasts every station 15 minutes ahead | `predictions` (read by DockCast) |
| `05_monitor` | Live | Checks each forecast against what actually happened; data-freshness checks | `live_outcomes`, `monitoring_log` |
| `06_analysis` | Historical | Report analysis: onset detection, results by station group, feature importance, ablation, reliability | `analysis_*` tables, figures |
| `07_weather` | Historical | Downloads hourly NYC weather (Open-Meteo) | `nyc_weather_hourly` |
| `08_prepare_weather_examples` | Historical | Maxfield's join of weather forecasts to station rows | weather-enriched dataset |
| `09_weather_experiment` | Historical | Same model with and without weather, compared with bootstrap intervals | `analysis_weather` |
| `10a_export_eda_sample` + `10_eda.qmd` | Historical | Exports a training sample and renders the EDA report (Quarto) | HTML report |
| `11_model_comparison` | Historical | New features and models (XGBoost, random forest, tuned boosting, onset model, calibration) vs the champion | `experiment_results`, `experiment_decision` |
| `12_retrain` | Both | Retrains on history plus new live data, compares with the champion on the last 7 days, swaps only if better | `retrain_log`, new `@champion` |
| `dashboard_queries.sql` | Live | SQL used by the Databricks dashboard | (queries) |
| `RUNBOOK.md`, `ASSUMPTIONS.md` | Shared | How to run everything; every design decision and why | (docs) |

## Scheduled jobs

Three Lakeflow jobs run the live half; everything else is run by hand.

| Job | Runs | Notebooks | Why |
| --- | --- | --- | --- |
| `citibike_collect` | Every 5 min | 01 | Saves a snapshot of every station. Features need a state within 10 minutes of each 15-minute time point, and checking a forecast needs the state 15 minutes later; 5-minute pulls give a backup if one pull fails. |
| `citibank_live` | Every 15 min | 04, then 05 | Forecasts every station for the next 15 minutes (shown in DockCast), then grades forecasts made 15+ minutes earlier. |
| `citibike_retrain` | Every 3 days | 12 | Retrains on history plus new live data; tests the new model against the champion on the most recent 7 days; replaces it only if significantly better on one target and not worse on the other. Old model and priors are kept for rollback. |

## Results and status

Gradient boosting beats persistence on both targets, and its margin grows at full-network scale (test week Oct 19–25).

| Scope | Target | Model PR-AUC | Persistence PR-AUC | Brier skill vs persistence |
| --- | --- | --- | --- | --- |
| 100 stations (live) | Empty | 0.881 | 0.692 | 13.2% |
| 100 stations (live) | Full | 0.974 | 0.897 | 15.2% |
| ~2,300 stations | Empty | 0.854 | 0.648 | 15.8% |
| ~2,300 stations | Full | 0.913 | 0.733 | 17.3% |

- **Live check (Nov 12–13, 9,114 forecasts):** Brier 0.0089 empty, 0.0198 full; calibration within 0.007.
- **Weather (09):** no ranking gain; a small, significant Brier gain for empty only; the live model stays weather-free.
- **Cost:** about 82 DBU/day (≈ $29/day at list prices); 97% is the 5- and 15-minute jobs, mostly per-run start-up. A full-network retrain (02 + 03) is about 4 minutes of compute (≈ $1–3). Merging collection and scoring into one 15-minute job would cut job cost about fourfold.
- **In progress:** `11_model_comparison` on the full network; first `12_retrain` run and the every-3-days job; one unified code base on the team-1 branch.
