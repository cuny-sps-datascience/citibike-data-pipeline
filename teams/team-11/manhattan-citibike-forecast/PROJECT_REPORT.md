# Forecasting the next three hours of Citi Bike rentals in Manhattan

Farhod Ibragimov · DATA 622

How many bikes are likely to leave a Manhattan dock during each of the next three hours? At first this looks like a model question. The first problem actually comes from the data. A monthly trip file tells us what happened, but by the time the file comes out the forecasts has already been made. Looking back at an old forecast also requires the weather forecast available that hour. This project joins those two timelines and runs the resulting Tweedie model hourly in Databricks.

## What goes into one forecast

| Input | How it is used |
|---|---|
| Citi Bike live station status and Manhattan dock mapping | A dock must be installed, accepting rentals, and reporting recently. The job makes three forecast rows for each eligible dock. |
| Citi Bike monthly trip archives | Departures are counted by dock and target hour. A short gap within a dock's monthly observations can be inferred as a zero. The evaluation keeps track of which zeros were inferred. |
| Open-Meteo ECMWF IFS forecast | The hourly job saves temperature, precipitation, source, and fetch timestamp with its predictions. Historical tests use the archived forecast weather available at the origin. |
| New York local calendar | The model uses target hour, weekday, and month. The forecast origin and target timestamps are saved in UTC. |
| Dock geography and subway links | Latitude, longitude, and distance to the closest linked subway stop describe the dock. The bridge covers stops within 100 meters, so the distance can be missing. |
| Dock demand clusters | Docks are grouped by the shape of their weekly rental pattern using only training rows. |
| MTA subway alerts | The live job saves nearby alerts as context. The selected Tweedie model's prediction inputs are weather, calendar, horizon, dock ID, geography, and demand cluster. |

All three splits came from `workspace.manhattan_citibike.xgb_model_inputs`. Exporting the same dock-hours made it possible to try models on a local GPU and compare them directly with Databricks. The dates below are the first and last forecast origins in each split, in UTC. Each split leaves room for all three target hours at the end.

| Split | Distinct docks | Rows | First origin | Last origin |
|---|---:|---:|---|---|
| Training | 746 | 30,503,724 | Aug 10, 2024 07:00 | Apr 30, 2026 20:00 |
| May validation | 676 | 1,491,894 | May 1, 2026 00:00 | May 31, 2026 20:00 |
| June test | 680 | 1,429,231 | Jun 1, 2026 00:00 | Jun 30, 2026 20:00 |

## What worked in the experiments?

The original Poisson XGBoost training notebook used Databricks serverless GPU for its CUDA fits. The baseline was repeated on a local RTX 4080, where MAE was within 0.004 rentals per dock-hour of Databricks on May and June. The later feature comparisons, Tweedie and CatBoost trials, and weather-adjustment experiments also ran on the local GPU. [Databricks training notebook](training/02_train_model.ipynb)

Geography starts with station coordinates from the live dock list. The borough boundary selects the Manhattan stations. The subway bridge pairs a dock and a subway stop by great-circle distance and keeps links within 100 meters. If several stops qualify, the model gets the smallest distance. A dock without a link keeps a missing distance, since zero would imply that the stop is at the dock. Latitude and longitude are separate model inputs. [Data preparation notebook](training/01_prepare_training_data.ipynb)

Clustering asks a different question. Two docks may be far apart but have a similar weekly rental pattern. Each actual dock-hour is counted once in this step, even if it appeared at multiple forecast horizons. For every dock, average rentals are grouped by local weekday and hour. Missing weekday-hour bins are filled with zero in the profile, and the averages are divided by their sum for that dock. This lets the profiles show when demand usually happens, without the busiest docks deciding the groups just by size. Ward hierarchical clustering groups these profiles and the tree is cut into eight clusters. The dock-to-cluster lookup is saved as a categorical feature. It is fitted on training data, so validation and test rentals cannot change a dock's cluster. [Feature comparison code](training/compare_forecast_features.py)

On May, the original feature set had a mean MAE of **2.4591**. Adding calendar and holiday features together brought it to **2.490**, so the next comparison looked at the other feature groups. Clustering alone got **2.4434**, and clustering plus geography got **2.4400**. Testing the federal holiday flag with clustering gave **2.4493**. That flag didn't help in this comparison. The calendar bundle included day of month and ISO week, and the original month feature stayed in every model.

Then the experiment kept clustering and geography the same and changed the training objective. Tweedie with variance power 1.5 had a May MAE of **2.3079**, compared with **2.4400** for Poisson and **2.3755** for squared error. The first CatBoost configuration scored **2.7726**. Tweedie went forward based on May, and June stayed seperate for the final comparison. [Feature and model comparisons](training/compare_forecast_features.py) · [CatBoost May results](results/catboost-may-validation.csv)

## What can be learned from a late trip file?

June exposed a problem. The original Poisson forecast was roughly **11% low in total rentals**. An adjustment could help when a dock has been busier than expected, but a raw September average would be a poor reference for a cold December hour.

The correction compares each dock’s actual monthly rentals with what an earlier model expected for that month’s weather and calendar. It is calculated per dock and horizon. Low-volume docks get less weight and a month can only be used after its archive cutoff. With a **30-day half-life**, the correction halves for every 30 days since that month ended. December weather still goes into the hourly model directly.

The correction with decay improved Tweedie's May MAE from **2.3079 to 2.2979**. The trend experiment used the change between two available monthly corrections. Trend brought total rentals closer in May and June, and decay alone had the lower MAE in both months. The tests use the current S3 objects' modification timestamps as conservative historical cutoffs. Once the release workflow updates correction profiles, actual successful ingestion is the relevant timestamp. The live bundle currently uses its saved May correction profile. [Correction experiment](training/compare_weather_adjusted_level.py) · [May results](results/tweedie-may-validation.csv)

## June and October results

MAE is the average absolute error in rentals per dock-hour. RMSE gives larger misses more weight. Bias measures how far the total predicted rentals were above or below the total observed. The table shows the mean MAE and RMSE across the three horizons and the range of underprediction across them.

| Evaluation | Model | MAE | RMSE | Underprediction |
|---|---|---:|---:|---:|
| June | Original local Poisson | 2.8934 | 5.1125 | 10.79%–10.94% |
| June | Local Tweedie with decay | 2.7008 | 4.7178 | 6.06%–6.36% |
| June | Databricks Tweedie before correction | 2.7416 | 4.8383 | 9.38%–9.65% |
| June | **Databricks Tweedie with decay** | **2.6931** | **4.7051** | **5.94%–6.14%** |
| October replay | Saved Databricks Poisson | 2.6556 | 4.7224 | 6.61%–6.63% |
| October replay | Frozen local Tweedie with decay | 2.4682 | 4.3571 | 4.76%–4.79% |

June uses **1,429,231** forecast rows across **680 docks**. The October replay uses **1,470,467** matched rows across **676 docks** from the original roster. Each archived weather input was checked against its forecast origin. The October correction used May history, so much of it had faded by then. The model transfer was checked on 288 forecasts. The saved local model gave the same raw and corrected predictions in Databricks to the precision returned by the comparison. [June scores by horizon](results/june-holdout.csv) · [October scores by horizon](results/october-replay-comparison.csv) · [Databricks correction evaluation code](training/05_evaluate_tweedie_correction.py)

## How the production switch went

Tweedie was retrained on the full original training split in Databricks with XGBoost 3.2.0 on CPU and the saved dock clusters and geography. The evaluation used the same correction between the transferred and retrained versions. Tweedie ran alongside Poisson for 24 hours before the switch. All **24 scheduled runs** succeeded. The two models covered the same **47,838 dock-hour forecasts**, with zero missing, extra, duplicate, or invalid Tweedie predictions. Some docks were new to Tweedie. They received forecasts with missing dock-specific features, and their live accuracy will need actuals for those hours.

An isolated Delta table was used to rehearse publishing a Poisson hour, switching to Tweedie, and rolling back to Poisson. A retry from either model preserved the forecasts already published for that hour. The production job switched at the **Dec 5, 2026, 03:00 Eastern forecast origin**. The last Poisson origin was 02:00 Eastern. The same hourly job and forecast table continued through the switch, and `model_id` shows which model issued each row. [Publication guard](jobs/forecast_publication.py) · [Cutover rehearsal](jobs/05_rehearse_tweedie_cutover.py)

## What happens when new actuals arrive?

The daily release job checks for new Citi Bike files, ingests the trip parts, and verifies past forecasts. The retraining task starts when a fully ingested release overlaps saved hourly forecasts. The training view joins the observed rentals to the same dock, target hour, and forecast weather. The retrainer adds eligible rows to the original training data and keeps the latest portion of the new release for chronological evaluation. It compares the candidate and the live model on the same rows and records MAE, RMSE, and bias per horizon.

Each completed candidate gets its own folder and MLflow run. The release record tracks completion so retries can resume after a saved candidate. The production job still points to the approved December bundle. The readiness run correctly skipped training because no ingested release then overlapped the live forecast history. The first real release-triggered fit, MLflow save, and candidate evaluation still need to be checked. Refreshing the live monthly correction and promoting a new candidate are follow-up work. [Training-input view](training/live_weather_training_examples.sql) · [Release retraining notebook](training/06_retrain_tweedie_on_release.py)

Release-triggered fitting now uses Databricks serverless GPU with an A10. A small Databricks test confirmed that XGBoost actually used CUDA and could read the training view. The test did not fit a full new monthly candidate. The hourly job still serves the December benchmark bundle, and its scoring runs on CPU.

## What it looks like to use the dashboard

The dashboard starts with the number of docks forecasted and total expected departures for the next hour. The map shows where those departures are expected. Picking a dock narrows the map and the three-hour forecast chart to that location. For example, one verified live batch for **668 docks** had **2,004 rows**, because each dock got three target hours. The first-horizon predictions summed to about **454 departures**. That number is the model's expectation for that hour. Actuals arrive on their own schedule.

The October page answers a different question. It shows the test where the actual trips are already available. The daily departures chart has Actual, Poisson XGBoost, and the frozen Tweedie replay. All three series use the same **20,579 dock-days** at the one-hour horizon. A reader can pick a dock and a date range and see whether the forecasts follow the day-to-day changes or miss a peak. The RMSE chart is a separate view of the forecasts by horizon. This makes it possible to see how the numbers in the results table relate to the actual shape of demand. [Dashboard source](manhattan-citibike-forecast.lvdash.json)

The following query checks the latest issued batch directly in Databricks. Because the forecasts keep their model ID, the same table can be used to follow the transition through time.

```sql
SELECT model_id, forecast_horizon, COUNT(DISTINCT station_code) AS docks,
       ROUND(SUM(predicted_rentals), 1) AS expected_departures
FROM workspace.manhattan_citibike.station_hour_forecasts
WHERE forecast_origin_utc = (
    SELECT MAX(forecast_origin_utc)
    FROM workspace.manhattan_citibike.station_hour_forecasts
)
GROUP BY model_id, forecast_horizon
ORDER BY forecast_horizon;
```

## Where the pieces live in Databricks

Open **Workspace → Users → your workspace user → Manhattan Citi Bike**. The `jobs/` folder has scoring and operational notebooks. The `training/` folder has the input checks, fitting code and evaluation. **Jobs & Pipelines → Runs** shows execution status, and **Catalog** has the forecast rows.

| What to review or change | Where to go |
|---|---|
| Hourly inputs, published model, or same-origin retry behavior | **Manhattan Citi Bike Hourly Forecast** → `score_hourly` → `jobs/04_live_forecast_versioned`. Current job parameters select Tweedie. The notebook also supports Poisson and a dry run. |
| Release ingestion, evaluation, or retraining | **Manhattan Citi Bike Daily Release Check** → `prepare_releases`, `verify_live_forecasts`, and `retrain_tweedie`. The condition task checks for matching training data. |
| Shadow forecasts and dry checks | **Manhattan Citi Bike Tweedie Shadow Forecast** → `jobs/04_tweedie_shadow_forecast`. See `station_hour_forecast_shadows` for the paired forecasts. |
| Production forecasts and the Poisson to Tweedie cutover | **Catalog** → `workspace.manhattan_citibike.station_hour_forecasts`. Filter by `forecast_origin_utc` and `model_id`. |
| Actuals, weather joins, and evaluation results | **Catalog** → `workspace.manhattan_citibike`. Start with `trip_release_status`, `live_weather_training_examples`, `live_forecast_verification_metrics`, and `october_2026_replay_results`. |
| Saved model and correction files | **Catalog** → `workspace.manhattan_citibike.model_data` volume. The live bundle is `tweedie-databricks-benchmark-dec03`. Release candidates are saved as `tweedie-release-YYYYMM`. |
| Metrics by run | **Experiments** → `manhattan_citibike_models`. The [dashboard source](manhattan-citibike-forecast.lvdash.json) has a live view with next-hour totals, dock filtering, and a map, plus an October backtest with Poisson, Tweedie, and the historical average. |

A model change starts with a separate candidate, so both versions can be compared on the same hours. The dry-run mode checks the feeds and the number of forecasts before changing the hourly job. The source and summary scores are in GitHub, and workspace paths and model files are configured in Databricks.

## What changed from the first version

The first model answered the question well enough to get an hourly job running. The difference became clearer when the results were checked two ways. Tweedie with decay reduced the typical dock-hour miss and got closer to the total rentals, but June still ran low. There is also a difference between a replay and operating live. October shows how the model handled an older month on a fixed roster. It takes the delayed trip releases to tell whether that improvement carries through on the live docks and weather. The useful part of saving the weather and model ID each hour is that this next comparison can be made against the forecasts people would have seen at the time.

## Earlier data work

The five-table weather and subway release came from an earlier class handoff. That release includes the feature data and instructions for the original archive. The Manhattan forecasting work here uses its own labeled rows, model evaluation, and live tables. [Original dataset and source](DATA_RELEASE.md)
