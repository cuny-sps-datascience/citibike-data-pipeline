# Team 6 production runbook

- **Document date:** December 18, 2026
- **Workspace:** `CLASS622` (`dbc-57c0626c-7035.cloud.databricks.com`)
- **Catalog/schema:** `citibike_project.team_6`

## System at a glance

The system scores expected trip starts for the next full hour at 31 pinned stations. The hourly job loads the pinned LightGBM bundle and station map from the Unity Catalog `exports` volume, obtains a weather forecast, scores every station, validates cohort and version, then writes forecasts to `team6_station_hourly_forecasts`. The reporting setup creates views for coverage, job history and matured outcomes. The monthly refresh checks official trip releases, stages the verified November archive, prepares the updated October panel and runs the candidate evaluation when prerequisites pass.

## Jobs and order

| Job / task | Trigger | Main inputs | Outputs |
|---|---|---|---|
| `team6_hourly_station_demand` / `score_hour` | Hourly at :10 UTC; schedule currently configured PAUSED | Pinned release in `release.json`, station bundle, live weather forecast, resolved Databricks trigger metadata | 31 station forecasts per successful target hour in `citibike_project.team_6.team6_station_hourly_forecasts`; weather snapshots and run artifacts under `/Volumes/citibike_project/team_6/exports/team6_next_hour/production-20261203` |
| `team6_reporting_setup` / `initialize_reporting` | Manual, one time after first forecast table exists; rerun after changing the first active schedule time | Hourly job identity, workspace ID, release metadata and station bundle | `team6_station_job_history`, `team6_station_hourly_operations`, `team6_station_forecast_history`, `team6_station_forecast_outcomes`, `team6_station_daily_live_accuracy`; Delta support tables for verified counts and release receipts |
| `team6_verified_monthly_training` / `check_sources` then `train_and_test_october` | Manual monthly refresh | October seed, prepared April–October panel, current silver station status/info, official November trip archive | Check record and staged archive under weekly-refresh exports; when fully eligible, a candidate model and October evaluation artifacts under the candidate export directory |

The training task runs only when `check_sources` sets `training_ready=true`. Missing releases remain pending; they are not treated as zero. November trip data verifies the October holdout. It does not mean the current job trains on November targets.

## Data and release locations

- Prepared panel and station map: `/Volumes/citibike_project/team_6/inputs/team6_next_hour/expansion-april-october-20261203`
- October seed and monthly refresh inputs: `/Volumes/citibike_project/team_6/inputs/team6_next_hour/weekly-refresh-20261204`
- Pinned model bundle: `/Volumes/citibike_project/team_6/exports/team6_next_hour/expansion-sept-20261203/models/20261203T123817094397Z/lightgbm`
- Hourly artifacts: `/Volumes/citibike_project/team_6/exports/team6_next_hour/production-20261203`
- Training/candidate artifacts: the `artifact_root` passed to `train_release_aware.py`, configured under `/Volumes/citibike_project/team_6/exports/team6_next_hour/weekly-refresh-20261204`
- Training metrics and model lineage: the Databricks MLflow experiment `/Users/<job owner>/team6-next-hour-dev`; registry runs use `citibike_project.team_6.team6_next_hour_departures`
- Scheduler history source: `system.lakeflow.job_run_timeline`, filtered to the hourly job
- Silver station status/info: `citibike_project.citibike.silver_station_status` and `citibike_project.citibike.silver_station_info`
- Forecast Delta table: `citibike_project.team_6.team6_station_hourly_forecasts`
- Bundle configuration and job definitions: `mvp/databricks/release.json` and `jobs/*.yml`

## Routine operation

1. Confirm the model bundle and its station map match the release version and all 31 station IDs.
2. Run the hourly scoring job manually once. Check the notebook result for 31 saved rows, the requested target hour, expected model version, zero missing stations, weather errors/fallback count and successful Delta readback.
3. Run `team6_reporting_setup` once after the forecast table exists. Keep `schedule_start_utc` blank while hourly scoring is paused. If the instructor authorizes the schedule, set the first active :10 UTC trigger and rerun the reporting setup.
4. Inspect `team6_station_hourly_operations` for scheduled target-hour coverage and scheduler failures. One-time Run Now records are smoke checks, not scheduled coverage.
5. Run the monthly refresh manually after the next official trip release. Review source checks, cohort coverage, October evaluation metrics and MLflow artifacts before changing the pinned release.
6. Do not promote a candidate solely because a job completed. Compare it with the documented baseline and record the exact release/version, cutoff, row counts, metrics and exclusions.

## Failure handling and current status

Scoring fails closed if the model bundle, release version, station cohort or persisted row count does not match the pinned specification. Missing/stale weather can trigger the calendar fallback; count and report those rows. A failed table readback is an unsuccessful run even if predictions appeared in notebook output. Do not enable the hourly schedule until the instructor approves production monitoring.

The latest verified class-workspace record is a successful one-time Run Now on December 17, 2026: 31 of 31 rows for target hour `2026-12-17 23:00 UTC`, no missing stations, weather errors or calendar fallback ([run 761885324132401](https://dbc-57c0626c-7035.cloud.databricks.com/?o=1299131023275469#job/245731437067634/run/761885324132401)). The schedule was still paused, so this is not a four-week production record. The latest monthly refresh record failed in `check_sources` because the reporting operations view did not exist; the training task was skipped ([run 456293385412104](https://dbc-57c0626c-7035.cloud.databricks.com/?o=1299131023275469#job/582036823781998/run/456293385412104)). The reporting setup job is now defined in the Team 6 branch, but this runbook does not claim that the setup or a subsequent refresh succeeded.

## Evidence to retain

Keep Databricks run URLs, task output, release and panel manifests, input archive checksums, and the exact notebook/job Git commit. After actual trip labels mature, retain row counts and MAE/RMSE or Poisson-loss summaries by release and station cohort. Do not present a Run Now smoke check as production performance.
