# Citi Bike Team 3: station shortage ranking, live six-method feed

CUNY DATA 622, Team 3. Final package, December 2026.

For a fixed cohort of 100 Citi Bike stations, this project predicts which stations will have zero bikes, and which will have zero open docks, about 60 minutes ahead. The approved model is histogram gradient boosting (scikit-learn's `HistGradientBoostingClassifier`). Since December 4, 2026, a Databricks job runs every 15 minutes and scores the stations with six methods side by side. It records what actually happened an hour later, logs each method's daily results to MLflow, and publishes files to the team's area in S3 (Amazon Simple Storage Service) for the dashboard.

The folders follow the order the work was done, from the development steps to the live feed. **To rerun the project, follow [`RUNBOOK.md`](RUNBOOK.md).**

## Terms
- **Interval:** one 15-minute decision time. The live job reads the public Citi Bike station feed once per interval. (The development steps used 5-minute **polls**.)
- **Risk Score:** the model's predicted probability of a shortage about 60 minutes later. Each method ranks the eligible stations, and the five highest per outcome become its alerts.
- **True positive (shortage caught):** an alert whose station had a confirmed shortage at the target time.
- **Recall:** true positives ÷ all confirmed shortages among eligible stations. **Precision:** true positives ÷ alerts with known outcomes. Alerts with unknown outcomes are reported in their own column and never counted as hits or misses.
- **Methods:** the low-count rule (the stations with the fewest bikes or open docks right now), logistic regression (the submitted MVP model), histogram gradient boosting (the approved model), a birth–death queue model, and boosting with July trip profiles or with nearby-station readings.

Field names in the code and saved files keep their original names, so saved results and the dashboard still load. For example, in steps 02–05 `caught` holds true positives and `acs_candidate` is the histogram gradient boosting method key.

## The steps at a glance
| Step | Folder | What it does | Output used next |
|---|---|---|---|
| 01 | `step_01_setup/` | Helpers for rerunning steps 02–05: copy a new run folder to the fixed name later steps read, and compare model files with the freeze record | Fixed folder names; fingerprint check before step 04b |
| 02 | `step_02_model_comparison/` | Compares model types and tests trip and weather features | Choice of histogram gradient boosting on stations with a positive count |
| 03 | `step_03_acs_controls_audit/` | Adds ACS (American Community Survey) measures, runs controls and a neighborhood audit, trains the histogram gradient boosting model | The approved bike and dock models |
| 04 | `step_04_validation_replay/` | Replays the validation week poll by poll through the scorer | Proof that live scoring equals batch scoring |
| 04b | `step_04b_test_week_scoring/` | One-time scoring of the reserved test week (October 5 to 11) under the freeze record | The test-week result |
| 05 | `step_05_development_sensitivity/` | Development checks (M1): five methods, one setting at a time, learning curve | Development results for the write-up |
| 06 | `step_06_live_feed/` | The live six-method feed: the 15-minute task, table setup, job staging, model selection and tests | Live predictions, outcomes and daily MLflow results |
| 07 | `step_07_final_results/` | Read-only final notebooks: links, feed status, registered models, development and live results with the selection rules applied; setup notebooks that register the models and build the dashboard | The final results and the dashboard |
| | `docs/` | Freeze record, test-week result, ACS results, equity wording, changes from the proposal, and the notes for the November pilot | |

The model was approved and frozen after step 04 (see the freeze record), then scored once on the test week (October 5 to 11, 2026). Step 05 and the live feed do not change it. The station data all steps read comes from the shared class pipeline (see "Before you start").

**Earlier code, kept in git history.** The November twice-daily pilot, the reading copies of the class notebooks and the pilot's station-group helper are in this branch's history at commit `a869455`. The live feed in step 06 replaced the pilot, whose schedule was paused on December 4, 2026.

## Before you start: class pipeline (shared class code)
Team 3 uses the class pipeline as it is, from the repository root. The modeling steps read the class S3 export files (`exports/station_info.parquet` and `exports/station_status/nyc_date=*/`). The root notebook [`5-weekly-training-export`](../../5-weekly-training-export.ipynb) produces these from the silver tables. The modeling steps do not read the gold tables: the gold notebook uses a 30-minute horizon, and the Team 3 models use 60 minutes.

| Order | Root notebook | What it builds |
|---|---|---|
| a | [`0-citibike_station_info_downloader`](../../0-citibike_station_info_downloader.ipynb), [`0-citibike_station_status_downloader`](../../0-citibike_station_status_downloader.ipynb) | Raw feed archive |
| b | [`1-citibike-station-info-json-processor`](../../1-citibike-station-info-json-processor.ipynb), [`1-citibike_json_status_processor`](../../1-citibike_json_status_processor.ipynb) | Bronze tables |
| c | [`2-citibike-station-info-silver`](../../2-citibike-station-info-silver.ipynb), [`2-citibike-station-status-silver`](../../2-citibike-station-status-silver.ipynb) | Silver tables |
| d | [`shared-station-feature-pipeline`](../../shared-station-feature-pipeline.ipynb), [`3-citibike-stockout-prediction-gold`](../../3-citibike-stockout-prediction-gold.ipynb), [`pipeline_config.py`](../../pipeline_config.py) | Shared features, gold tables, configuration |
| e | [`5-weekly-training-export`](../../5-weekly-training-export.ipynb) | The S3 exports the modeling steps read |

On December 4, 2026, none of these root files had changed since the November 17 check (class `main` at `1eb11a9`).

**Why the live feed reads the public feed directly:** the class daily export arrives at least four hours after its day ends, which is too late for one-hour alerts. Training uses the class exports; live scoring reads the public station feed once per interval.

## Step 01: setup helpers
`step_01_setup/` holds two small notebooks used while rerunning steps 02–05. `setup_link_run_folder` copies a new run folder to the fixed name that later steps read (after step 02 cells 11 and 28, and after step 03). `setup_check_fingerprints` compares your model files with the freeze record before step 04b. Neither changes any data.

## Step 02: model comparison
`step_02_positive_count_model_comparison.py`. This notebook rebuilds the 100-station cohort, reads only dated training and validation partitions, builds point-in-time features and compares model types. It also tested trip and weather features, which were not kept. Every selection used the same validation candidates. Result: a positive-count boosted tree.

## Step 03: ACS controls, intervals and neighborhood audit
`step_03_acs_controls_intervals_neighborhood_audit.py`. This notebook adds six ACS measures to seven station features and trains the histogram gradient boosting model on data before September 28. It runs shuffled-ACS controls and paired station-day resampling intervals, plus an audit by station-area group. It reads only August 24 to October 4 and writes only a new private folder. The bike and dock models it saved became the frozen models (see `docs/Citi_Bike_Freeze_Record_APPROVED_2026-11-10.md` and `docs/Citi_Bike_ACS_Controls_and_Audit_Results_2026-11-10.md`).

## Step 04: validation replay
`step_04_candidate_key_level_validation_replay.py`. This notebook replays the September 28 to October 4 validation week, poll by poll, through the scorer, which it carries as embedded, hash-checked files. It then compares the result with a batch prediction from the same model files. It passes when the scored keys, the selected alerts and their labels are identical, and the largest probability difference is below 1e-12.

**Freeze and test week.** After step 04 the model was approved and frozen, then scored once on October 5 to 11. With up to five alerts per outcome per update, histogram gradient boosting had 1,924 bike and 2,603 dock true positives (Recall 58.9% and 50.9%; Precision 19.3% and 26.1%). Logistic regression had 1,640 and 2,234, and the low-count rule 1,614 and 2,144. The week is labeled "partly exposed through earlier aggregate label counts" and is closed to new scoring. The notebook is `step_04b_test_week_scoring/step_04b_one_time_test_week_scoring.py`. See `docs/Citi_Bike_Reserved_Test_Week_Result_2026-11-10.md` and its correction note.

## Step 05: development sensitivity (M1)
`step_05_m1_ordered_development_sensitivity.py`. These are development checks only, and they cannot change the approved model. The notebook fits separate in-memory models and never reads the test week.
- **Part 1:** five methods on September 28 to October 4: the approved histogram gradient boosting model, logistic regression, the low-count rule, persistence and a station hour-of-week rate.
- **Part 2:** training versus validation for the boosted tree, one setting at a time, plus a learning curve with 2 to 5 training weeks.
- **Part 3:** logistic folds.

A repeat run matched exactly except some lasso (L1) rows in Part 3. That is likely because that solver shuffles rows without a fixed seed, but this was not directly tested.

## Step 06: live six-method feed
See [`step_06_live_feed/README.md`](step_06_live_feed/README.md) for the files, methods, data sources, staging and stop rules. In short:
- **Schedule:** a Databricks job with a cron trigger, every 15 minutes from 6:00 a.m. to 8:15 p.m. New York. Each start is a short run of `tasks/live_score_one_interval.py`.
- **Each run:** reads the feed once, scores the eligible stations with six methods (five alerts per method and outcome), settles earlier predictions whose hour has passed, and writes the dashboard files under `pilot/v2/`.
- **Storage:** Delta tables in Unity Catalog, written with idempotent `MERGE`.
- **Models:** the approved boosting model (registered version 1, read from a hash-checked cached copy) and the two boosting variants (loaded from MLflow). Each method's daily results are logged to an MLflow experiment.
- **Cost control:** a daily guard reads billed usage and skips intervals once a New York day would pass 65 DBU.
- **Model choice:** `analysis/live_model_selection.py` applies rules approved on December 4, before any live result: a December 4–11 window, bikes and open docks judged separately, and boosting kept unless another method's 99% day-level bootstrap interval for the difference in shortages caught is entirely above zero.

**Run the local checks**
```
cd step_06_live_feed
python3 -m pytest -q -p no:cacheprovider tests
```

## Step 07: final results
The notebooks to open first in Databricks.

| File | What it does |
|---|---|
| `00_README.py` | Five questions, each with a link: is it running (the job), where are the models, how are results tracked (MLflow), which model is best (`01_Final_Results`), and the dashboard. Links are found by name, so no workspace ID is stored |
| `01_Final_Results.py` | Read-only, about a minute. The question, the six methods, today's feed status, the six registered models, the development results, and the live results with the selection rules applied. It runs `../step_06_live_feed/analysis/live_model_selection`. Before December 11 has ended and settled, the result is marked interim and gives no decision |
| `setup/Register_Final_Models.py` | Registers the six trained models (three methods × two outcomes) in `workspace.citibike_team3_final` with the alias `live`. Each is checked to give identical Risk Scores, on 500 rows, to the model the live task loads. It reads `step_06_live_feed/inputs/live_config_v2.json` once its MLflow placeholders are filled in |
| `setup/Build_Dashboard.py` | Creates or updates the Lakeview dashboard *Citi Bike Team 3 - Live Model Comparison* (read-only queries on the live tables) and its refresh schedule on the SQL warehouse |

Import the folder next to `step_06_live_feed/`, so the relative `%run` path resolves.

## Approved model files and ACS table
Both live in a private Databricks workspace and are not in this repository. Their fingerprints are fixed by the approved freeze record (`docs/Citi_Bike_Freeze_Record_APPROVED_2026-11-10.md`, SHA-256 `0118cb65eac2d22dcc5a86306f78a1e56fc90dd5a21129821ba452b84ec9c324`).

| File | Where | SHA-256 |
|---|---|---|
| Bike model (histogram gradient boosting) | `Citi Bike - ACS Controls and Neighborhood Audit - ea8df268/bike_acs_candidate_train_before_Sep28.joblib` | `aa74b79e7c67276cc8d91895eefb56ec659c620182a6f021f41509eb5febaea4` |
| Dock model (histogram gradient boosting) | same folder, `dock_acs_candidate_train_before_Sep28.joblib` | `d5ec6ce138da03d111ca912f9523bda5659939a6585400a772ec3c7c4c875dd8` |
| Model manifest | same folder, `manifest.json` | `f130a24ae73e151826d184703f21a153508328a06bc5c7c019ab94ff0d77a196` |
| ACS station table | `Citi Bike - ACS and July Trip Development - e1eb6e26/acs_station_features.parquet` | `3332babcb605f43c85f60b979bcda82c66e1c5c1199167118f1a333dbc9b84f9` |

The cohort's fingerprint (SHA-256 of the sorted, newline-joined station IDs) is `3d5bf5cd0594981fb60b995a08f6c305b2927122ae1299021e413a1b35414ff3`. The public ACS package (10 files) is published separately under the team's S3 prefix.

## Results and limits
- There was one test week, and the same 100 stations were used for training and testing. Results do not show network-wide or long-term performance.
- Counts are snapshots (5-minute polls in development, 15-minute intervals live). They are not separate incidents, and they are not prevented shortages.
- Risk Scores are for ranking only; they are not calibrated probabilities.
- ACS measures act mainly as a station profile. Shuffled ACS values gave the same bike gain and about half to three quarters of the dock gain. They do not show that neighborhood traits predict or cause shortages.
- Station-area group results describe areas, not riders. Poverty share is both a model input and the grouping variable. See `docs/M2_Equity_Wording_2026-11-15.md`.
- **Live comparison:** the six methods are compared on December 4–11, 2026 with rules fixed in advance. Before that window has ended and settled, live figures are descriptive only.

## Not included, and why
- The class pipeline notebooks: they are at the repository root (see "Before you start").
- The review-only check notebooks: they verified earlier runs and are not needed to rerun the project.
- Project plan and working records: internal planning documents.
- Trained model files: kept in the private workspace and identified by fingerprint above.
- Workspace inputs for steps 06 and 07 (cached model copies, cohort table, logistic parameters): see the RUNBOOK, "Before step 06".
- Raw feed archives, Delta tables, S3 data files and MLflow runs: these are data, not code.
- Workspace identifiers: the eight MLflow IDs in `step_06_live_feed/inputs/live_config_v2.json` are placeholders (see step 06's README).
- Credentials of any kind. AWS keys are read at run time from a Databricks secret scope.
