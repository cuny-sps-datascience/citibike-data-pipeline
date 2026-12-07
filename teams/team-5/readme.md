# Citi Bike station demand with weather

We predict hourly Citi Bike trip starts for each station from calendar, station and past-demand features, plus rain and temperature from the NOAA HRRR forecast.

## What it does

There are two products. The day-ahead product runs once a day on the 00 UTC HRRR cycle (19:00 EST or 20:00 EDT the evening before) and covers every hour of the next New York day. The hourly nowcast runs every hour on the latest HRRR cycle and covers the next 1 to 6 hours. Each product has its own fit of the weather model, called M3 in the code.

The weather columns hold observed rain and temperature up to the issue time and the HRRR forecast after it, so the model is trained on the same kind of weather it sees in production. We also train M0, the same model without weather, and use it only for rows where the forecast is missing.

Each run writes `predictions/<product>/issue=YYYYMMDDHH.parquet` with one row per station and target hour: `station, hour_utc, local_date, issue_time_utc, lead_h, model, pred_starts, fallback, model_tag, version`. `model` is always `M3`, and `fallback` is 1 where the M0 prediction was used.

On the 650 sample stations the weather model has about 6% lower mean Poisson deviance than M0, or about 2 trips per station per day. See [results/](results/README.md).

## Requirements

- Prediction covers the stations in the issue tables. These hold the 650-station sample; the feature table covers all 2,739 stations.
- Live runs need per-station demand counts up to the issue time for the lag features. The only live source is the 5-minute station-status feed, where drops in available bikes count about 64% of true starts, so the counts must be scaled first. On 150 stations over two weeks of October 2026, scaling by station-size decile and hour of day brought deviance to within about 9% of using true starts, but the weather gain also got smaller.
- Prediction loads the models named in `models/<product>/M3/current.json` and `M0/current.json`, so run training once before the first prediction.
- The nowcast uses the HRRR cycle of its issue hour. NOAA publishes it 1 to 1.75 hours late, so the weather refresh must load it before the nowcast runs.

## Layout

```
src/            features, model settings, training, prediction, model store, Databricks entry point
data_pipeline/  station info, rainfall (NOAA MRMS), trips, temperature (RTMA), HRRR forecasts, issue tables
databricks/     bundle with four jobs
tests/          unit tests on synthetic data
results/        short summary of results
```

The scripts in `src/` are numbered in the order you run them: `01_build_features.py`, `02_train.py`, `03_predict.py`.

## Running it

Locally, install `requirements.txt`, copy `.env.example` to `.env` (AWS keys and `DATA_ROOT`), then run `python src/02_train.py full --product dayahead` and `python src/03_predict.py --product dayahead --issue-time latest`. Use `--product nowcast` for the hourly product. A full refit takes about 10 to 13 minutes per model. The tables can be rebuilt from public sources with the scripts in [data_pipeline/](data_pipeline/README.md), which takes several hours.

On Databricks, `databricks/` has four serverless jobs, all paused: `weather_refresh` (hourly), `weekly_training` (Mondays), `daily_dayahead` and `hourly_nowcast`. Set `data_root` to a Unity Catalog volume that holds, or is an external volume over, the S3 prefix under Data below, with the same folder layout (the defaults are catalog `workspace`, schema `team5_weather`, volume `transfer`). The weather jobs need a volume path, while training and prediction can also read the S3 address if AWS keys are in the secret scope `team5`. Run `weekly_training` once so the models exist, check that `weather_refresh` writes new files, then unpause the rest. `weather_refresh` decodes GRIB with `cfgrib` and `eccodes`, which crash on serverless environment version 4, so the job uses version 2 (tested on Free Edition). Use a small classic cluster instead if serverless gives trouble. To roll a model back, point `models/<product>/<model>/current.json` at the previous tag.

## Data

Tables and models are under `s3://cuny-sps-citibike-archive/contributions/team-5/`. [data_pipeline/README.md](data_pipeline/README.md) lists each file with the script that writes it and the code that reads it. Station metadata comes from the course export `exports/station_info.parquet` in the same bucket.
