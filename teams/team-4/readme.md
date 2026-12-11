# Team 4 Code Directory

This folder is owned by team 4 and their code files should live here.

## Predicting empty and full Citi Bike stations

Status as of November 7, 2026.

Question: for a station that is not stocked out right now, will it run out of bikes (or run out of open docks) within the next 30 minutes? The original proposal also listed 15 and 60 minute horizons, which are not done yet.

## Files in this folder

* `model_experiments.ipynb`: the instructor's `4-train-sklearn-FE` notebook plus our added cells (held out evaluation, gradient boosting, weather tests). Outputs are cleared. It runs in a Databricks Free Edition workspace and needs the tables described below.
* `station_features.py`: the instructor's feature file plus `cell_x` and `cell_y`.
* `3-gold-features-team_4.ipynb`: builds our gold tables with that feature file.
* `4-train-treeboost-team_4.ipynb`: our version of `4-train-sklearn-FE`, which trains and registers the boosted tree models.
* `5-predict-stations-team_4.ipynb`: scores live stations with the boosted tree models.
* `4-publish-log-loss-chart-team_4.ipynb`: joins our live predictions with what actually happened and charts hourly log loss against the champion's training log loss.

## Data and period

* Source: the weekly silver export of the class GBFS station status and station information logs, from the public bucket `cuny-sps-citibike-archive`. The notebook `1-download-silver-FE` loads it into `workspace.default`.
* Coverage: 73 daily files, August 21 to November 1, 2026. That is 52,254,834 station status rows, or about 2,485 stations reporting per 5 minute poll.
* Station information (138,282 rows) is current only through October 12, so stations added later may be missing capacity and location.
* Inactive stations report 0 bikes and 0 docks. Of all status rows, 96.27% (50,306,744) are from stations that were installed, renting, and returning. 2.91% (1,522,993) were none of those, and 0.81% (425,097) were installed but not renting or returning. The gold notebook sets the stockout flag to null for these rows, so they never count as empty or full events.

## What we ran in Databricks

The repo was added as a Git folder on the `main` branch, and we used the notebooks in `free_edition_models`.

1. `1-download-silver-FE` in production mode, which builds `silver_station_status` and `silver_station_info`.
2. `3-gold-features-FE`, first in dev mode to check the rates and then in production mode to save `gold_station_predictors` (38 columns) and `gold_station_targets` (6 columns), each with 52,254,834 rows.
3. `4-train-sklearn-FE` in dev mode, which trains a logistic regression for bikes and one for docks with time ordered cross validation and a 40 minute gap. It needs `%pip install scikit-lego==0.9.9 skops==0.16.0` and a Python restart first.

## Labels and base rates

A target is 1 if the station is observed stocked out within 30 minutes, 0 if it never is, and null if it is already stocked out, ineligible, or has a coverage gap.

* Bike onsets: 1.87% of 48,117,322 labeled polls.
* Dock onsets: 3.45% of 45,066,194 labeled polls.
* Always predicting no would be 98.1% accurate for bikes and 96.5% for docks, so we use precision, recall, and precision recall AUC.
* For comparison, the share of active rows that are currently empty is 4.14% and currently full is 10.22%.

## Evaluation setup

* A 10% random sample of labeled polls: 4,811,263 bike rows and 4,505,071 dock rows.
* Time ordered split: train before October 24, 23:20, then a 40 minute gap, then test from October 25 to November 1.
* Bike test week: 537,655 polls with 11,996 onsets (2.23%), against 1.82% in training. Dock test base rate: 3.85%.
* About 6 consecutive polls are positive per event, so the bike test week holds roughly 2,000 distinct events.
* Instructor baseline cross validation: bike log loss about 0.05 and dock 0.081, both with C = 0.3, against 0.093 and 0.150 for always predicting the base rate.

## Results on the held out week

PR AUC (higher is better):

| Model | Bikes | Docks |
| --- | --- | --- |
| Base rate | 0.0223 | 0.0385 |
| Logistic regression | 0.3615 | 0.4494 |
| Gradient boosting | 0.3911 | 0.4834 |
| Gradient boosting with raw weather | 0.3544 | not run |
| Gradient boosting with rain flag | 0.3854 | 0.4853 |

Precision and recall when flagging the polls with the highest predicted risk:

| Model | Top 1% | Top 5% |
| --- | --- | --- |
| Bikes, logistic | 0.483, 0.217 | 0.295, 0.661 |
| Bikes, gradient boosting | 0.512, 0.229 | 0.314, 0.704 |
| Docks, logistic | 0.603, 0.156 | 0.438, 0.568 |
| Docks, gradient boosting | 0.651, 0.169 | 0.455, 0.591 |

Gradient boosting beat logistic regression by about 8% in PR AUC for both outcomes. The gradient boosting model uses the same features plus the grid cell split into x and y numbers.

## Weather

We added `workspace.default.weather_hourly_nyc` (1,800 hourly rows, August 20 to November 2, 2026) from the Open Meteo historical archive. It is one citywide series: the requested point near Central Park snapped to a grid cell about 5.3 km away. Times are in UTC so they join cleanly to `fetched_at`. Units are degrees Fahrenheit, inches, and miles per hour.

Result: weather did not help in this window.

* Raw temperature, precipitation, and wind lowered bike PR AUC from 0.3911 to 0.3544.
* A rain yes or no flag left it essentially unchanged (bikes 0.3854, docks 0.4834 to 0.4853).
* Likely reason: every poll in an hour shares the same weather, so the training period has only about 1,550 independent weather observations, and unrestricted trees can memorize specific hours.

## Production setup

Status as of December 1, 2026. Everything below runs in our Free Edition workspace.

Production started with the instructor's geographic logistic regression from `4-train-sklearn-FE`, run unchanged. Since December 2 our boosted tree models run in its place (see "Boosted tree models" below). Weather is still an experiment and is not in production.

### Models

* We ran `4-train-sklearn-FE` in production mode on November 28. It registered `workspace.default.bike_stockout_lr` and `workspace.default.dock_stockout_lr` as version 1, each with the `challenger` alias.
* We promoted version 1 of both to `champion` by hand. We kept the `challenger` alias so dev runs of the predict notebook still have a model to load.
* Settings are the notebook defaults: C = 0.3 from the grid search, a 30 day expanding window, 7 day validation, a 40 minute gap, and a 10% sample.
* Before scheduling it, we removed our experiment cells from the training notebook so a weekly run only trains and registers the two models.

### Jobs

| Job | Notebook | Schedule | Parameters |
| --- | --- | --- | --- |
| live-station-poller | `0-live-station-poller-FE` | every 5 minutes | none |
| predict-stations | `5-predict-stations-FE` | every 30 minutes | `run_mode` = production |
| prediction-data-cleanup | `6-prediction-data-cleanup` | Sundays at 4 AM | none |

All three use serverless compute with retries set to 0, since the next scheduled run covers a failed one. `publish_page` stays at its default of false, so no page is uploaded. Predictions go to `workspace.default.station_predictions`, with one row per station per run.

On December 2 we paused `predict-stations` and replaced it with `predict-stations-hgb`, which runs our boosted tree models (see the next section). The poller and cleanup jobs are unchanged.

The `run_mode` parameter is required. A scheduled job uses each widget's default unless the job passes a value, and the default is dev, which writes to `station_predictions_dev` instead.

### Environment

The predict notebook has to load the models with the same package versions they were trained with. Its environment dependencies are:

`branca`, `scikit-learn==1.7.2`, `pandas==2.3.3`, `skops==0.16.0`, `folium==0.20.0`

The copy of the notebook on `main` pins scikit-learn 1.9.1 and pandas 3.0.6. With those versions, every scheduled run from November 29 to 30 failed with `AttributeError: 'SimpleImputer' object has no attribute '_fill_dtype'`, because the saved imputer was built with 1.7.2 and is missing an attribute that 1.9.1 expects. Pinning the versions above fixed it. Any retrained model needs the same versions, or the predict job will break the same way.

### Status

* Continuous scoring since November 30 at 16:30 UTC, with all 2,519 stations scored every 30 minutes and no gaps so far.
* Each run scores the newest poll, which is about 3 minutes old and well inside the 10 minute staleness limit.
* The poller has not missed a run since November 28.
* Because of the version problem, there are no live predictions between November 29 at 03:47 UTC and November 30 at 16:30 UTC.

### Class workspace

Status as of December 11, 2026. The instructor set up team 4 in the class Databricks workspace. Our jobs there run from the `team-4` branch on GitHub, as the service principal `team-4-sp`. Notebooks cannot be run interactively there, but tables, files, and job runs can be viewed, and SQL runs on `team-4-warehouse`.

| Item | Value |
| --- | --- |
| Silver tables (input) | `citibike_project.citibike.silver_station_status`, `silver_station_info` |
| Our schema (output) | `citibike_project.team_4` |
| AWS secret scope | `team-4-aws` |
| Publish path | `contributions/team-4/public/` (map page and our log loss chart) |

| Job | Tasks | Parameters |
| --- | --- | --- |
| `team-4-train-dev` | `3-gold-features-team_4`, then `4-train-treeboost-team_4` | `run_mode` = production, `schema` = `citibike_project.team_4`; gold also gets `status_table` and `info_table` |
| `team-4-dev` | `5-predict-stations-team_4` | `run_mode` = dev, `publish_page` = false |

Changes made for the class workspace (PR #128, merged into `team-4`):

1. `3-gold-features-team_4` takes `status_table` and `info_table` parameters, so it can read silver from one schema and write gold to another. The defaults are still the Free Edition tables.
2. `5-predict-stations-team_4` and `4-publish-log-loss-chart-team_4` read the AWS keys from the `team-4-aws` secret scope instead of `citibike-export`.
3. Both publish to `contributions/team-4/public/` instead of `exports/live/team-4/`: the map page at `contributions/team-4/public/stockout-predictions.html`, showing our own chart at `contributions/team-4/public/performance.png`. Both moved into `public/` on December 11 at the instructor's request, since only each team's public folder can be opened from the web.

First runs:

* `team-4-train-dev` succeeded on December 10 in 44 minutes and registered version 1 of `citibike_project.team_4.bike_stockout_hgb` and `dock_stockout_hgb` with the `challenger` alias.
* `team-4-dev` succeeded on December 11 and scored all 2,519 stations for the 17:14 UTC poll with version 1 of both models, writing to `citibike_project.team_4.station_predictions_hgb_dev`.

Next, the instructor reviews PR #135 (`team-4` into `main`) and runs the training job, we promote the models to `champion`, and production scoring starts in the class workspace. The Free Edition jobs keep running until then.

## Boosted tree models (team 4 pipeline)

Status as of December 2, 2026. These are our own versions of the instructor's notebooks, running the gradient boosting model from `model_experiments.ipynb` (scikit-learn's `HistGradientBoostingClassifier`, without weather).

### What changed from the instructor's files

* `station_features.py` adds `cell_x = floor((lon + 74) * 84.3)` and `cell_y = floor((lat - 40.7) * 111.2)`. These are the two halves of `geographic_cell` kept as numbers, each about 1 km. Missing locations stay null, which the trees handle.
* `3-gold-features-team_4` writes `gold_station_predictors_team4` and `gold_station_targets_team4`, so the instructor's gold tables are never overwritten.
* `4-train-treeboost-team_4` drops the impute, scale, and one hot steps, since trees split on thresholds and handle missing values themselves. It uses `cell_x` and `cell_y` instead of `geographic_cell`, tunes `max_leaf_nodes` over [15, 31, 63] with `learning_rate` 0.1, `max_iter` 200, and `min_samples_leaf` 100, and registers `bike_stockout_hgb` and `dock_stockout_hgb`. Early stopping is off, because its random holdout would mix future polls into training.
* `5-predict-stations-team_4` loads the hgb models, passes the same columns in the same order as training, and writes to `station_predictions_hgb`. A separate table is needed because the predict notebook skips any poll already in its table, so two jobs sharing one table would block each other.
* Both notebooks pin `scikit-learn==1.7.2`, `pandas==2.3.3`, and `skops==0.16.0` (training also needs `scikit-lego==0.9.9`).

### Comparison with logistic regression

The training notebook also scores the instructor's logistic regression (C = 0.3) on the same sample and the same folds: the expanding window split with a 30 day first fold, 7 day validation folds, and a 40 minute gap. Data runs from August 21 to November 29, which gives 10 folds, and we used a 5% sample to keep the run time down on Free Edition.

Cross validated log loss (lower is better):

| Model | Bikes | Docks |
| --- | --- | --- |
| Base rate | 0.0931 | 0.1402 |
| Logistic regression | 0.0518 | 0.0740 |
| Boosted trees | 0.0575 | 0.0746 |

The boosted trees did not beat logistic regression on log loss, even though they ranked stations better on PR AUC in our earlier experiments. Log loss also rewards calibration, and the grid picked the smallest tree size (15 leaves) for both outcomes, which suggests the trees are too flexible and become overconfident on new weeks. We deployed them anyway so our own model runs end to end, and we plan to retune with smaller trees in the next retrain.

### Live status

* Version 1 of both hgb models was promoted to `champion` on December 1.
* `predict-stations-hgb` has scored all 2,519 stations every 30 minutes since December 2 at 04:30 UTC, using the same live tables as before.
* Cost for a full day with this job is pending and will come from the instructor's system tables query.

### Live performance (Free Edition, December 2 to 10)

`4-publish-log-loss-chart-team_4` in dev with a 216 hour lookback, run on December 10, scored every live prediction against what actually happened in the next 30 minutes.

| | Bikes | Docks |
| --- | --- | --- |
| Evaluated predictions | 957,019 | 973,188 |
| Observed onset rate | 2.61% | 2.51% |
| Base rate log loss (same window) | 0.1210 | 0.1172 |
| Live log loss | 0.0649 | 0.0552 |
| Improvement over base rate | 46.4% | 52.9% |
| Improvement in cross validation | 38.2% | 46.8% |

Improvement is 1 minus model log loss divided by base rate log loss. The live bike log loss is higher than in cross validation (0.0575) only because stockouts were more frequent in this window (2.6% against 1.9%), which raises every model's log loss. Compared with that harder baseline, both models did better live than in cross validation.

Hourly log loss follows a daily cycle, near 0.01 overnight and about 0.10 to 0.15 for bikes during the day, because daytime is when most stockouts happen. There is no upward drift over the nine days. Consecutive predictions for a station overlap in time, so the evaluations are not independent, and the effective sample is closer to nine days of demand patterns.

## Limits

* We compared several variants on the same test week, so gaps are indicative. A new weekly export would give a fresh week to confirm.
* Ten weeks from late summer into fall cannot show seasonal patterns.
* Metrics are per poll, so they understate how many distinct events would be caught.
* Training used observed weather, while a live system would only have forecasts.
* The weather table exists only in one Free Edition workspace and is not yet in the shared class catalog.
* Only the 30 minute horizon has been built.

## Next steps

* Promote the class workspace models to `champion` after the instructor merges PR #135 and runs training, then confirm production scoring there.
* Run the instructor's cost query for a full day of the boosted tree job.
* Rerun the live log loss chart when the production window closes on December 14 for the final numbers.
* Retune the boosted trees with smaller trees, a lower learning rate, and a larger `min_samples_leaf`, and compare with logistic regression on the same folds.
* Test weather features in the boosted tree pipeline on log loss.
* Build a weather archive (raw, then silver) the way the station archive is built.
* Build 15 and 60 minute targets.
* Add station history features, such as typical availability at each hour of the week.
* Evaluate at the event level.
* Publish the weather table to the shared bucket once we need it. The instructor said this is not required for now.

## How to rebuild

1. Create a free Databricks workspace, add the class repo as a Git folder, and run `CREATE VOLUME IF NOT EXISTS workspace.default.citibike` in the SQL editor.
2. Run `free_edition_models/1-download-silver-FE` with `run_mode` set to production.
3. Run `free_edition_models/3-gold-features-FE` with `run_mode` set to production.
4. Optional weather table. Pull the data locally, save it as `nyc_weather_hourly.csv`, upload it to the `citibike` volume, and create the table:

```python
import requests
import pandas as pd

params = {
    "latitude": 40.78, "longitude": -73.97,
    "start_date": "2026-08-20", "end_date": "2026-11-02",
    "hourly": "temperature_2m,precipitation,rain,snowfall,wind_speed_10m",
    "timezone": "UTC",
    "temperature_unit": "fahrenheit",
    "precipitation_unit": "inch",
    "wind_speed_unit": "mph",
}
resp = requests.get("https://archive-api.open-meteo.com/v1/archive", params=params, timeout=60)
resp.raise_for_status()
weather = pd.DataFrame(resp.json()["hourly"])
weather = weather.rename(columns={
    "time": "hour_utc", "temperature_2m": "temperature_f",
    "precipitation": "precipitation_in", "rain": "rain_in",
    "snowfall": "snowfall_in", "wind_speed_10m": "wind_speed_mph",
})
weather.to_csv("nyc_weather_hourly.csv", index=False)
```

```sql
CREATE OR REPLACE TABLE workspace.default.weather_hourly_nyc AS
SELECT CAST(hour_utc AS TIMESTAMP) AS hour_utc, temperature_f, precipitation_in,
       rain_in, snowfall_in, wind_speed_mph
FROM read_files('/Volumes/workspace/default/citibike/nyc_weather_hourly.csv',
                format => 'csv', header => true)
```

5. Open `model_experiments.ipynb` in the Databricks workspace and run it from the top.

The `data` files are generated locally or in Databricks and are not committed to git.
