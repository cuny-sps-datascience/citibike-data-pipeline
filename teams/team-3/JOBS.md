# Team 3 job configuration (class workspace)

Five job definitions run the notebooks from the `team-3` branch (Git source, path `teams/team-3/`). In the class workspace the four dev jobs exist and are started by hand (December 15 and 17); the production scoring job has not been created yet, and the deployed dev tasks we inspected allow up to three retries. Each definition uses serverless compute in **Standard** mode (`performance_target: STANDARD`, the lower-cost setting), one task
per notebook, maximum one concurrent run, and no retries (a failed run is investigated, not repeated automatically). Use serverless
environment **Standard v6 or later** (MLflow 3) where the job lets you choose (an older MLflow 2 environment has not been tested end to end).
The notebook defaults are the class workspace names, so the parameters below only need to be set where they differ from the default.
One YAML file per job is in `jobs/`.

| Job | Notebook(s), in order | Trigger | Parameters | Writes |
|---|---|---|---|---|
| `team3_setup` | `0_load_acs_table`, then `0_build_july_profiles` | Manual, once | Defaults (`schema = citibike_project.team_3`) | Tables `acs_station_features_500m_v1`, `team3_july_profiles_v2`; one MLflow run each. A rerun reuses identical tables and never replaces them |
| `team3_training` | `1_train_team3` | Manual (when retraining) | Defaults: silver tables, `train_start = 2026-08-24`, `train_end = 2026-09-28`, `holdout_days = 7` | Model versions `team3_bike_shortage_hgb`, `team3_dock_shortage_hgb` in `citibike_project.team_3`; alias `challenger` on both; one MLflow run per model |
| `team3_promote_champion` | `2_register_champion` | Manual, after training (Team 3's decision) | Defaults | Alias `champion` on both models; one MLflow run per model (holdout results and training dates recorded) |
| `team3_scoring_dev` | `3_predict_team3` | Every 30 minutes (cron `0 2/30 * * * ?`, UTC), defined paused; unpause after training | `run_mode = dev`, `max_poll_age_minutes = 60` | Table `team3_station_predictions_dev` (uses `challenger`); one MLflow run per poll |
| `team3_scoring` | `3_predict_team3`, then `4_publish_page` | Every 30 minutes (cron `0 2/30 * * * ?`, UTC), defined paused; unpause after promotion | `run_mode = production` (both tasks), `max_poll_age_minutes = 60` | Table `team3_station_predictions` (uses `champion`); one MLflow run per poll; the public page `contributions/team-3/public/index.html` in the class bucket |

The dev jobs use branch `team-3`; the main jobs use the same definitions with branch `main`. Both scoring jobs are defined **paused**: unpause `team3_scoring_dev` after `team3_setup` and `team3_training` succeed (it needs `challenger`), and `team3_scoring` only after `team3_promote_champion` succeeds (it needs `champion`).

Order the first time: `team3_setup` → `team3_training` → unpause `team3_scoring_dev` (check the challenger's alerts) → `team3_promote_champion` → unpause `team3_scoring`. Training uses the silver readings available from August 24 to October 4, 2026, and records the first and last reading it used.

**MLflow experiment:** every notebook logs to `/Shared/citibike_team3_mlflow` unless the `experiment` parameter names another path.
The identity the jobs run as needs to be able to create that experiment (or pass an existing experiment path).

**What the jobs read:** `citibike_project.citibike.silver_station_status` and `silver_station_info`, the files on the branch
(`config.json`, `inputs/`), and, in `0_build_july_profiles` only, the public July 2026 trip archives (`s3.amazonaws.com/tripdata`)
and `exports/station_info.parquet` in the class bucket (read without credentials).

**Public page:** `4_publish_page` (last task of `team3_scoring`) uploads `index.html` to `contributions/team-3/public/` in the class bucket
with content type `text/html`, using the keys `aws-access-key-id` and `aws-secret-access-key` from the secret scope `team-3-aws`
(read at run time, never printed). Run with `run_mode = dev`, it builds the page from the dev table without uploading.

**Data age:** a scoring run stops if the newest silver reading is older than `max_poll_age_minutes` (60 by default; change it if
silver usually lags more).

**Cost:** measured in Free Edition at about 0.27 DBU per scoring run (about 13.2 DBU a day at 48 runs) in performance-optimized mode, with the earlier model pair (boosting v1 for bikes and docks); the jobs here use Standard mode, which should cost less (a scoring run may start a few minutes later). The official figure comes from billed days in the class workspace. Training takes about a
minute; the setup job runs once.
