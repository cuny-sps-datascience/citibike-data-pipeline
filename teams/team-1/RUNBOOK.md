# Citi Bike Station Availability — Runbook

Predicts whether every Citi Bike station (~2,300 with enough history) will be **empty** or **full 15 minutes ahead**, scores the
classroom archive's live snapshots every 15 minutes, and serves results on a Databricks AI/BI dashboard.
Built for Databricks **Free Edition** (serverless only, one 2X-Small SQL warehouse, ≤5 concurrent job tasks).

## Files

| File | Purpose | How it runs |
|---|---|---|
| `config.py` | Every name, path, window, threshold | Imported by all notebooks |
| `citibike_lib.py` | Shared logic: snapshot parsing, as-of state, features, labels, station selection, metrics | Imported; same code for training and live scoring |
| `00_setup.py` | Schema/volume, validate professor's silver tables, cadence audit | Once |
| `01_live_collector.py` | Read the classroom archive (`/Volumes/citibike_project/citibike/raw/station_status`) → `live_station_status` (MERGE, idempotent); no GBFS calls | Job `citibike_collect`, every 5–15 min |
| `02_labels_features.py` | Station selection, `features_labels_15m`, data-quality gates | Once (after 00) |
| `03_train_evaluate.py` | Split, baselines, LR + GBM, metrics, calibration, MLflow + UC registry | Once (after 02) |
| `04_score_live.py` | Score newest grid time → `predictions` | Job `citibike_live` task 1, every 15 min |
| `05_monitor.py` | Freshness/volume checks, realized outcomes → `live_outcomes`, `monitoring_log` | Job `citibike_live` task 2 |
| `06_analysis.py` | Report analysis: EDA, transition metrics, results by stratum, skill scores, permutation importance, ablation → `analysis_*` tables + PNGs | Once, after 03 (read-only; ~15–25 min) |
| `07_weather.py` | Publishes `nyc_weather_hourly` (Open-Meteo, hourly temperature, wind, precipitation) + example join | Once (rerun to extend dates) |
| `15_publish_page.py` | Public results page (map, highest-risk stations, live and test accuracy) → `s3://cuny-sps-citibike-archive/contributions/team-1/public/index.html` + `latest_predictions.csv`; AWS key from secret scope `team-1-aws` | Last task of the 15-minute job |
| `dashboard_queries.sql` | 8 dashboard datasets | AI/BI dashboard |

## Class workspace jobs (current setup)

- **Dev / first run:** `00_setup` → `01_live_collector` → `02_labels_features` → `03_train_evaluate` → `06_analysis`.
  Registers both models in `citibike_project.team_1`.
- **Every 15 minutes:** `01_live_collector` → `04_score_live` → `05_monitor` → `15_publish_page`. No separate 5-minute collector:
  each run of 01 reads the newest 24 archive files (about two hours) in one go.
- Public page: https://cuny-sps-citibike-archive.s3.us-west-2.amazonaws.com/contributions/team-1/public/index.html

The Free Edition setup below is kept for reference.

## Setup (in this order)

1. **Import the folder.** Workspace → your folder → Import → upload all `.py` files and `config.py`/`citibike_lib.py`
   (or clone your Git repo via Git folder). All files must sit in **one folder**; notebooks import the two modules from their own directory.
2. **Check `config.py`:** tables and models go to `citibike_project.team_1`; sources are `citibike_project.citibike.silver_station_status` / `silver_station_info`;
   live snapshots come from `RAW_STATUS_PATH` (the classroom archive, saved every 5 minutes); exports and figures go to `/Volumes/citibike_project/team_1/files`.
3. **Run `01_live_collector` once by hand.** It reads the newest archive files (about the last hour) and should report ~2,000+ stations.
4. **Create two jobs.** The collector must run every **5 minutes** to match the historical snapshot cadence
   (the model's state at time t is the latest snapshot within 10 min before t; 15-minute collection leaves every state stale).
   - Job `citibike_collect`: one task `collect` → `01_live_collector`, serverless; schedule Interval, every 5 minutes.
   - Job `citibike_live`: tasks below, every 15 minutes. It does NOT include the collector (two concurrent MERGEs into one table can conflict).
   - Task `score` → `04_score_live` (exits cleanly until a model is registered; fails loudly if no station has a fresh state)
   - Task `monitor` → `05_monitor`, depends on `score`, **Run if: All done** (so monitoring runs even when scoring fails)
   - Schedule: cron, `0 2/15 * * * ?`, timezone UTC (fires at :02/:17/:32/:47, just after the feed's typical update)
   - Notifications: email on failure; max concurrent runs = 1
5. **Run `00_setup`.** Check the printed schema against `STATUS_COLMAP`; fix names in `config.py` if it fails. Read the cadence audit:
   median gap must be below `ASOF_TOLERANCE_MIN` (10 min).
6. **Run `02_labels_features`.** All four data-quality assertions must pass. Requires `live_station_status` to exist so
   selection only keeps stations in the live feed.
7. **Run `03_train_evaluate`.** Registers `citibike_project.team_1.citibike_empty_15m@champion` and `…_full_15m@champion`.
   From the next job run on, `score` writes predictions.
8. **Build the dashboard** (Dashboards → Create): add each query in `dashboard_queries.sql` as a dataset, then the widget named in its header.
   Set dashboard refresh to 15 minutes.

## Day plan to Nov 13

| Day | Do | Done when |
|---|---|---|
| Mon 11/9 | Steps 1–4 | Job run history shows green `collect` runs |
| Tue 11/10 | Steps 5–6; check overnight run history for Free Edition throttling | `features_labels_15m` passes checks |
| Wed 11/11 | Step 7; run PR #61 to publish `nyc_weather_hourly` in this schema | Both models registered; comparison table shows result vs persistence |
| Thu 11/12 | Step 8; read `live_outcomes` after ≥24 h of scoring; write report sections | Dashboard live; live Brier logged |
| Fri 11/13 | Reproducibility check: re-run 00→03 from scratch, confirm same metrics; demo | Submit |

## If the archive is stale

`01_live_collector` reads the newest 24 files (about two hours) from the classroom archive and logs the newest file name in
`collector_runs.source_url`. If `feed_age_sec` keeps growing, the classroom poller has stopped: tell the professor; `05_monitor`
flags stale data and `04_score_live` refuses to score stale states. No GBFS fallback is needed.

## Free Edition limits that matter here

- Serverless jobs: max 5 concurrent tasks per account; fair-usage quotas can shut compute off for the rest of the day.
  The job uses 3 sequential tasks with max concurrency 1. If runs start failing with quota errors, change the schedule to every 30 min
  (`0 2/30 * * * ?`) and expect about half the grid times to be scorable.
- Continuous streaming is not supported on serverless jobs; scheduled batch is the supported pattern and is what this uses.
- No Model Serving dependency: scoring is batch inside the job.

## Full-network run (scope = full, the default)

The modelling notebooks have a **Station scope** dropdown at the top (Databricks widget). `full` is the default; `mvp` reproduces the original 100-station build. Both write to `citibike_project.team_1`, so the scheduled jobs score the full network.

1. Open `02_labels_features`, set **Station scope = full**, Run all. Saves features for every station (`features_labels_15m_all`), fixes the split (`split_config`), measures station quality on training rows only, keeps every station with coverage ≥ 90% that is in the live feed, and writes `features_labels_15m` for them. Data-quality checks must pass.
2. Open `03_train_evaluate`, set **full**, Run all. Same models and selection rules as the MVP; priors counted on all training rows in Spark; validation/test complete up to 1.5M rows per split. Registers `citibike_project.team_1.citibike_{empty,full}_15m@champion` and exports `test_predictions_<user>_full.parquet`.
3. Open `06_analysis`, set **full**, Run all. Tables `citibike_project.team_1.analysis_*`, figures in `/Volumes/citibike_project/team_1/files/`. Strata are event-rate tiers (low / mid / high).
4. Runtimes: `SELECT * FROM citibike_project.team_1.run_timings ORDER BY run_ts, notebook` for the cost comparison.

04/05 and the jobs read the same schema, so they score every station in `mvp_stations` (which holds the full selection after a full run).

## Cross-reference with teammates

`03_train_evaluate` writes `test_predictions` and exports
`/Volumes/citibike_project/team_1/files/exports/test_predictions_<user>.parquet` with columns
`station_id, prediction_time_utc, empty_label, full_label, p_empty, p_full, p_persistence_empty, p_persistence_full, model_empty, model_full, author`.
Comparisons are only valid if teammates use the same station list, label rules, grid, and split dates. Share
`mvp_stations` (CSV) and the `split_config` row with them when you're ready.
