# Team 3: Citi Bike shortage alerts (production)

For every Citi Bike station (2,526 stations with neighborhood data), this code predicts which stations will have **zero bikes**, and which will have **zero open docks**, about **60 minutes ahead**. For each outcome it flags the five highest-risk stations in each area: the Bronx, Brooklyn, Manhattan, Queens, and Jersey City and Hoboken.

The model was trained and tested on a fixed group of 100 stations. Before scoring all stations we checked it on every station for one development week. That one-time evaluation notebook is kept with the project's evaluation evidence, not on this branch, because no job runs it. On September 28 to October 4 (2,454 stations; the reserved October 5–11 week was not used), the 2,357 stations outside the training group scored close to the training group: bike AUC 0.942 against 0.954 and dock AUC 0.915 against 0.942. Alerts were right less often: 20.1% against 27.0% for bikes and 21.5% against 31.7% for docks. By area, bike AUC ran from 0.913 (Jersey City and Hoboken) to 0.954 (Queens), and dock AUC from 0.891 (Brooklyn) to 0.954 (Bronx). Four stations have some missing ACS values; they are scored with those values treated as missing. A station with no ACS row is not scored.

The same week was checked again for the July-trip bike model (2,454 stations, registered models; rerun December 13 with alerts picked before outcomes were known): bike AUC 0.949 against 0.942 for boosting v1 on all stations (0.949 against 0.942 outside the training group, 0.954 for both on it), average precision 0.203 against 0.184, and 10,378 alerts came true against 10,253 (+125 of 50,100 alerts). It ranked better in every area; by alerts it caught more in Manhattan (+280) and Queens (+96) and fewer in Brooklyn (−160), the Bronx (−58) and Jersey City and Hoboken (−33). This was a development week, also used when the July inputs were developed. (The first December 12 run picked alerts after removing unknown outcomes: 10,396 against 10,264, +132.)

The official models are histogram gradient boosting, chosen by the December 4 selection rules on the December 4–11 live comparison (decided December 12): for **bikes**, boosting with July trip profiles (591 alerts came true against 552 for boosting v1, +39, 99% interval +9 to +79); for **open docks**, boosting v1 (no method passed the rule). In the class workspace both models are trained by `1_train_team3` on the class silver tables (the readings available from August 24 to October 4, 2026) and promoted to `champion` by `2_register_champion`. A retrain is equivalent to the approved models, not identical (see Not done). In Free Edition the bike champion was the exact classifier scored in the live comparison.

The layout follows the class `free_edition_models` template. Table and schema names are job parameters; the defaults are the class workspace names (`citibike_project`), and a Free Edition run passes its own names. The jobs are described in `JOBS.md` (one YAML file per job in `jobs/`).

**Environment:** use serverless environment Standard v6 or later (MLflow 3) where possible. Training logs models with `name=` in MLflow 3 and `artifact_path=` in MLflow 2, so a job that starts on an older environment does not stop at the first model log; a full run on an MLflow 2 environment has not been tested.

## Files

| File | What it does | How often |
|---|---|---|
| `0_load_acs_table.py` | Writes the ACS measures for every station (`acs_station_features_500m_v1`) from `inputs/acs_station_features_500m_v1.csv` (checked against its fingerprint) and logs the load to MLflow. On a retry it reuses an existing table only if it holds exactly the same rows | Once |
| `0_build_july_profiles.py` | Downloads the public July 2026 trip archives (checked against fingerprints), maps trip-file station codes to station IDs, writes the July trip rates for every station, weekday and hour (`team3_july_profiles_v2`; `table_name` only for a test build) and logs the build to MLflow. On a retry it reuses an existing table only if it holds exactly the same profiles | Once |
| `1_train_team3.py` | Builds training examples from station status and station information, uses the readings available in the training window (and records their date range), checks both outcomes have usable training and holdout data before fitting, fits the bike and dock models, logs them to MLflow, registers both and then moves `challenger` to both together | When retraining (manual or a job) |
| `2_register_champion.py` | Checks both `challenger` versions (finished Team 3 training run; one probability per reading) and records their holdout results and training dates; then moves `champion` for both (and tries to put the earlier champions back if a move fails, naming any it could not restore) | After training, by hand |
| `3_predict_team3.py` | Reads the latest readings, loads the models by alias from MLflow, scores every station, marks the top five per area and outcome, and appends one row per station and outcome to one predictions table | Every 30 minutes (job) |
| `4_publish_page.py` | Builds the public page from the newest poll (map of scored stations, current alerts per area for bikes and open docks) and, in production, uploads it to `contributions/team-3/public/index.html` in the class bucket | After each production scoring run (last task of the job) |
| `team3_features.py` | The approved definitions (usable readings, warm-up, 60-minute label, inputs), the ACS file check and the MLflow model wrapper | Imported by the first five notebooks |
| `team3_page.py` | Builds the public page's HTML | Imported by `4_publish_page` |
| `config.json` | Cohort, station-list and ACS file fingerprints, July trip archive fingerprints, model names, scoring window | Rarely changed |
| `inputs/cohort_v1.csv` | The 100 training station IDs (checked against the fingerprint on every training run) | Fixed |
| `inputs/acs_station_features_500m_v1.csv` | ACS 2020–2024 measures within 500 m for every station (rebuilt from the Team 3 ACS package; equals the approved model inputs for the 100 training stations) | Fixed |
| `inputs/station_areas_v1.csv` | Every station with neighborhood data and its area, from the county of the census tract that contains it (checked against the fingerprint on every run) | Fixed |
| `JOBS.md`, `jobs/*.yml` | The job configuration: notebooks, order, triggers, parameters | When jobs change |
| `tests/` | Local checks of the definitions (`python -m pytest tests`) | Before each change |

## Job parameters

| Parameter | Default (class workspace) |
|---|---|
| `status_table` | `citibike_project.citibike.silver_station_status` |
| `info_table` | `citibike_project.citibike.silver_station_info` |
| `schema` | `citibike_project.team_3` |
| `acs_table` (training) | `citibike_project.team_3.acs_station_features_500m_v1` (written by `0_load_acs_table`) |
| `trips_table` (training) | `citibike_project.team_3.team3_july_profiles_v2` (written by `0_build_july_profiles`) |
| `run_mode` (scoring) | `dev`: uses `challenger`, writes `team3_station_predictions_dev`; the production job passes `production`: uses `champion`, writes `team3_station_predictions` |
| `table_name` (setup notebooks) | `acs_station_features_500m_v1` / `team3_july_profiles_v2`; another name only for a test, and then pass that table to training |
| `experiment` (every notebook) | Empty: `/Shared/citibike_team3_mlflow` |
| `max_poll_age_minutes` (scoring) | `60` (the silver table lags the feed) |
| `bucket`, `public_prefix`, `secret_scope` (public page) | `cuny-sps-citibike-archive`, `contributions/team-3/public`, `team-3-aws` |
| `train_start`, `train_end`, `holdout_days` (training) | `2026-08-24`, `2026-09-28`, `7` (the approved window) |

The notebooks were developed and tested in Databricks Free Edition with the same code; those test runs passed their own table names.

The code reads only these status columns, which exist in both the silver table and the poller table: `station_id`, `fetched_at`, `station_reported_at`, `num_bikes_available`, `num_docks_available`, `is_installed`, `is_renting`, `is_returning`. If the silver quality flags are present, flagged rows are skipped.

## The model
- **Inputs (13 for open docks, 15 for bikes):**
  - current bikes, current open docks and capacity;
  - bikes and open docks as shares of capacity;
  - time of day (New York, as sine and cosine);
  - six neighborhood (ACS 2020–2024) measures within 500 m;
  - bikes only: the average July 2026 departures and arrivals at the station for the same weekday and hour (New York time). They come from the public trip archives: New York for every station, and Jersey City and Hoboken only for stations with no New York trip. 130 of the 2,526 stations (3 of the 100 training stations) had no July trip; their two rates are missing, as in training.

  The ACS rows (and, for bikes, the July rates) for all 2,526 stations are stored inside the registered model, so scoring needs only the two status tables. A station without ACS rows stops the run instead of being scored with blank inputs.
- **Training stations:** the 100 cohort stations. **Scored stations:** every station in `inputs/station_areas_v1.csv`.
- **Eligible each run:** stations with a fresh, usable reading, usable readings about 15 and 30 minutes earlier, and at least one bike (or open dock) left.
- **Label used for training:** zero at the usable reading closest to 60 minutes later, within 150 seconds.
- **Settings:** `max_iter=100, max_leaf_nodes=15, min_samples_leaf=200, learning_rate=0.1, random_state=42, early_stopping=True`.
- **Alerts:** the five highest risks per area and outcome among eligible stations (up to 25 per outcome each run).
- **Evaluation:** the original model (boosting v1 for both outcomes) was frozen on November 10 and tested once on the reserved week of October 5–11, 2026, for the 100 stations; the July-trip bike model was chosen later, from the December 4–11 live comparison, and was not tested on that week. Those results are in the final report. The all-stations check uses the week before (September 28 to October 4). The training and check notebooks refuse any dates in the reserved week.

## MLflow
Every notebook logs to the experiment `/Shared/citibike_team3_mlflow` (or the `experiment` parameter). A fixed path is used because a job that runs the notebooks from the Git branch has no workspace folder of its own for an experiment:
- The ACS load logs the file fingerprint, the row count and the rows as a dataset.
- The profile build logs the archive fingerprints, station and trip counts, and the profiles as a dataset and a file.
- Each training run logs parameters, data windows, holdout metrics, a signature and an input example, and the count of conflicting repeated readings. If either outcome has empty or one-class training or holdout data, nothing is fitted or registered. Both models are registered before `challenger` moves; each run is tagged with its registration state and version.
- Promotion logs a run per outcome with the challenger version, its training run, its holdout results, the date range of the readings it was trained on, the result of the check and whether `champion` moved (`promotion` tag, with the previous champion).
- Each scoring run starts before the append and logs the poll, the model names and versions (as tags and parameters), the eligible and alert counts, and whether rows were appended or the poll was already scored (`append` tag, `rows_appended`).
- `champion` moves only when `2_register_champion.py` is run (by hand or as the promotion job) and every check passes; rolling back is done in the alias menu in Catalog Explorer.
- Every prediction row records the model name, alias and version.
- **Older joblib files:** the November notebooks (steps 02–05 on the `team-3-final-package` branch) saved joblib files. The reserved-week test was scored on those exact files, with their fingerprints recorded, so they are kept unchanged as the record of that result. They are not on this branch, and nothing here loads them. The models on this branch are saved and loaded only through MLflow: the classifier is stored in MLflow's scikit-learn format inside the registered model, with no joblib file.

## Cost
Measured in Free Edition (serverless, performance optimized), scoring all stations every 30 minutes with the earlier model pair (boosting v1 for bikes and docks): 4.944 DBU billed for 18 scoring runs on one settled day, about 0.27 DBU a run, so **about 13.2 DBU a day** at 48 runs. The Free Edition test poller (about 54 DBU a day) is not needed when the job reads silver. The job files (`jobs/*.yml`) run in Standard mode, the lower-cost serverless setting. The official figure still needs settled billed days in the class workspace with the final models. The notebooks have no DBU limit of their own; a budget or cap, if wanted, is set on the job or the workspace.

## Running it
See `RUNBOOK.md` for the order of the notebooks, the jobs, promotion and rollback.

## Not done
- **Retraining on all stations:** the model is still trained on the 100 cohort stations; training on every station is future work.
- **Retraining does not reproduce the approved models.** The boosted trees depend on the order of the training rows, and the order used in development cannot be rebuilt from the data; the rows, labels, inputs, settings and scikit-learn version are otherwise the same. `1_train_team3` now sorts the examples by poll time, then station, so the same data always gives the same model. On the holdout week (September 28 – October 4) the sorted retrain is equivalent to the approved models but not identical: bikes AUC 0.955 and average precision 0.279 (approved July-trip model 0.954, 0.278), docks 0.941 and 0.315 (approved boosting v1 0.942, 0.319); single scores differ by up to 0.51 (bikes) and 0.41 (docks). In Free Edition the champions were registered from the approved models; in the class workspace the champions are the models retrained there; `2_register_champion` records their holdout results and the dates they were trained on.
- **Reserved-week test for all stations:** the October 5–11 test covered only the 100 stations, and that week is not used again.
- **Class workspace:** the notebooks were tested in Free Edition only, against the poller table, which uses the silver column names; every column they read exists in the class silver tables (checked December 14). The silver date range, its usual lag and the run in the class workspace are checked by the first dev job runs. The 30-minute scheduled test (December 11–12) used the earlier model pair (boosting v1 for both outcomes); the final pair was scored in the all-stations development check.
- **Latest edits (December 14, for the class workspace):** class defaults, the ACS load notebook, the promotion notebook, the fixed experiment path and the MLflow 2 fallback are tested locally only (`tests/`); the December 13 edits (training preflight, champion moves for both outcomes, profile reuse, scoring receipt) also ran in a Free Edition test schema.
