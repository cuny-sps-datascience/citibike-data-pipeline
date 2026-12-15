# Runbook for the Manhattan Citi Bike forecast

Farhod Ibragimov · DATA 622

## What runs and when

Open the **Manhattan Citi Bike** folder in Databricks Workspace. The job names below are under **Jobs & Pipelines**. The schedules refer to the class project workspace.

| Job | Schedule | What should happen |
|---|---|---|
| Manhattan Citi Bike Hourly Forecast | **:05 each hour, UTC** | `score_hourly` runs `jobs/04_live_forecast_versioned`. It checks station status, fetches weather, scores three hours, and saves one origin with model and weather metadata. |
| Manhattan Citi Bike Daily Release Check | **8:15:41 a.m. New York time daily** | `prepare_releases` checks and ingests trip files. `verify_live_forecasts` evaluates issued forecasts with matching actuals. On the `has_training_data` true branch, `retrain_tweedie` fits and evaluates a new candidate on Databricks serverless GPU (one A10) if there are enough matching hours. |
| Manhattan Citi Bike Tweedie Shadow Forecast | **:35 each hour, UTC** in the project workspace | Scores recent issued inputs into a separate shadow table. After the cutover, check `issued_model_id` before using a shadow row as a Poisson comparison. |
| Manhattan Citi Bike October Replay | On demand | Rebuilds or checks the historical October example. |

## Where to check the outputs

| Item | Location |
|---|---|
| Forecasts and the weather used | `workspace.manhattan_citibike.station_hour_forecasts`. Use `forecast_origin_utc` and `model_id` to find an issued batch. |
| Release status and matched inputs | `trip_release_status` and `live_weather_training_examples` in the same schema. |
| Live accuracy | `live_forecast_verification_metrics` in the same schema. It reports MAE, RMSE and bias by release, model and horizon when actuals match. |
| Runs and logs | **Jobs & Pipelines → Runs**. Open the failed or latest task to see notebook output and error details. |
| Model files and benchmark metrics | `/Volumes/workspace/manhattan_citibike/model_data/tweedie-databricks-benchmark-dec03`. The bundle has the model, feature settings, geography, and May correction profile. |
| New release candidates | `tweedie-release-YYYYMM` in the same volume and run metrics in the `manhattan_citibike_models` MLflow experiment. |
| Chart source | **Manhattan Citi Bike Forecast** in the project workspace. The GitHub package contains the [dashboard definition](manhattan-citibike-forecast.lvdash.json). |

## What to check when a run looks wrong

1. **The hourly run failed.** Open `score_hourly` and check the station and weather feed errors. Check that saved forecast rows equal three times the eligible dock count for that batch. For example, the December 7, 2026, 6:00 p.m. Eastern batch had 670 docks and 2,010 rows. Predictions should be finite and nonnegative. If the origin is already issued, a retry preserves it. If the first target hour has started, check the next fresh origin.
2. **The daily check skipped training.** Check the release log and whether `live_weather_training_examples` has matching rows. Citi Bike publishes trips with a delay. The verification step can succeed while returning no scores if there is no overlap yet.
3. **A new candidate is ready.** Compare its `evaluation.csv` with the current model’s scores on the same holdout hours. Check all three horizons and bias. The `training_device` field records CUDA. The GPU setup passed a small fit and a training-view access check. The first full release-triggered fit still needs verification when matching data arrives. Promotion is a separate change after review.
4. **A model change or rollback is needed.** Run the hourly notebook with `publish_live=false` for a dry run. To route future forecasts back to Poisson, set the hourly task to `active_model=poisson` and keep `publish_live=true`. A separate rehearsal table was used to test that already issued rows are preserved.

[Hourly job template](jobs/manhattan-citi-bike-hourly-forecast.json) · [Release job template](jobs/manhattan-citi-bike-daily-release-check.json) · [Publication guard](jobs/forecast_publication.py)

## One-time check from GitHub main

The [Git-backed dry-run template](jobs/manhattan-citi-bike-hourly-git-dry-run.json) is for the shared course workspace after the approved merge. Set the notebook path to its merged repository location and replace the schema and model volume placeholders. The schema needs the dock and subway mapping tables. The volume needs the saved Tweedie bundle and its correction file. The job identity also needs access to the GitHub repository, those tables, and the volume.

The template has an on-demand run, a 15-minute timeout, and publishing turned off. A successful run should return the model ID, origin, dock count, and three forecast rows per dock. The run details show the Git commit and duration for the review.
