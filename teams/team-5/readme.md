# Citi Bike station demand with weather

We predict hourly Citi Bike trip starts for each station from calendar, station and past-demand features, plus rain and temperature from the NOAA HRRR forecast.

## What it does

There are two products. The day-ahead product runs once a day on the 00 UTC HRRR cycle (19:00 EST or 20:00 EDT the evening before) and covers every hour of the next New York day. The hourly nowcast runs every hour on the latest HRRR cycle and covers the next 1 to 6 hours. Each product has its own fit of the weather model, called M3 in the code.

The weather columns hold observed rain and temperature up to the issue time and the HRRR forecast after it, so the model is trained on the same kind of weather it sees in production. We also train M0, the same model without weather, and use it only for rows where the forecast, or an observed rain or temperature value, is missing.

Each run writes `predictions/<product>/issue=YYYYMMDDHH.parquet` with one row per station and target hour: `station, hour_utc, local_date, issue_time_utc, lead_h, model, pred_starts, fallback, model_tag, version`. `model` is always `M3`, and `fallback` is 1 where the M0 prediction was used: the forecast for that hour is missing, or any of the rain or temperature values the weather model reads is empty.

On the 650 sample stations the weather model has about 6% lower mean Poisson deviance than M0, or about 2 trips per station per day. See [results/](results/README.md).

## Requirements

- Prediction covers the stations in the issue tables. These hold the 650-station sample; the feature table covers all 2,739 stations.
- Live runs need per-station demand counts up to the issue time for the lag features. Our own poller is the live source: `data_pipeline/08` saves the 5-minute status feed, `09` turns the snapshots into hourly counts, and `10` scales them to trip starts by station-size decile and hour of day. The scale factors are refitted every month against the true trip files. The course's weekly status export is used for history and for that fit, not as the live source. `data_pipeline/11` builds the live rows from these estimates and `03_predict.py` reads them. A missing lag value is taken from the same hour one, two or three weeks earlier; if none exists it stays missing.
- `DATA_ROOT` points at `s3://cuny-sps-citibike-archive/contributions/team-5`. Set it to a `/Volumes/...` path that is an external volume over that prefix. Use a volume path, not the `s3://` address itself: training and prediction can read the address, but the weather jobs, the live rows (`11`), the estimate merge (`12`) and the series bounds need a path they can open like a folder. Every key we use sits under it with the same relative path. The course's own files (`exports/station_status/` and `exports/station_info.parquet`) are outside `DATA_ROOT`, read-only, and read by their full S3 address (`COURSE_STATUS_EXPORT` and `COURSE_STATION_INFO` in `src/config.py`). If `DATA_ROOT` points somewhere new and empty, copy the existing files in first; the scripts stop with a message when files they need are missing.
- Prediction loads the models named in `models/<product>/M3/current.json` and `M0/current.json`, so run training once before the first prediction.
- The nowcast uses the newest HRRR cycle that has been loaded. NOAA publishes a cycle 1 to 1.75 hours late, so the weather refresh has to have loaded it before the nowcast runs. If the newest cycle is too old (more than 6 hours for the nowcast, 12 for the day-ahead), `11_build_live_rows.py` stops instead of predicting from it.
- The poller, the weather refresh, the trip download and the reload of the course export need outbound access from the workspace to these hosts: `gbfs.citibikenyc.com`, `hrrrzarr.s3.amazonaws.com`, `noaa-hrrr-bdp-pds.s3.amazonaws.com`, `noaa-mrms-pds.s3.amazonaws.com`, `noaa-rtma-pds.s3.amazonaws.com`, `mtarchive.geol.iastate.edu`, `s3.amazonaws.com` (trip files), `s3.us-west-2.amazonaws.com` and `cuny-sps-citibike-archive.s3.us-west-2.amazonaws.com` (the course bucket), plus `pypi.org` and `files.pythonhosted.org` for the job libraries. If the workspace cannot read the course bucket directly, set the `course_status_export` variable to a `/Volumes` folder that holds a copy of the status export, and refresh that copy before each monthly run. Training and prediction need no outbound access.

## Layout

```
src/            features, model settings, training, prediction, model store, Databricks entry point
data_pipeline/  station info, rainfall (NOAA MRMS), trips, temperature (RTMA), HRRR forecasts, issue tables
databricks/     bundle with seven scheduled jobs and a manual first_run job
tests/          unit tests on synthetic data
results/        short summary of results
```

The scripts in `src/` are numbered in the order you run them: `01_build_features.py`, `02_train.py`, `03_predict.py`.

## Running it

Locally: install `requirements.txt`, copy `.env.example` to `.env` (AWS keys and `DATA_ROOT`) and load it with `set -a; source .env; set +a`, then run `python src/02_train.py full --product dayahead` and `python src/03_predict.py --product dayahead --issue-time latest`. Use `--product nowcast` for the hourly product. The tables can be rebuilt with the scripts in [data_pipeline/](data_pipeline/README.md) from public sources (NOAA, Citi Bike) and two files the course keeps in the same bucket: the station list and the weekly station-status export.

On Databricks, `databricks/` has seven scheduled serverless jobs and a manual `first_run` job. Deploy with `-t prod` and `--var service_principal=<application id>`, because the prod jobs run as that service principal. The bundle's `dev` target pauses every schedule, while in `prod` the `schedule_status` variable (default UNPAUSED) sets them. Set `data_root` to a Unity Catalog volume that holds, or is an external volume over, the S3 prefix under Data below, with the same folder layout (the defaults are the course workspace's volume over the team's S3 prefix: catalog `citibike_project`, schema `team_5`, volume `transfer`).

For the first start, go in this order, running the commands from the `databricks/` folder:

0. Check that the volume for `data_root` holds the files listed in [data_pipeline/](data_pipeline/README.md), with the same folder layout. On the course workspace it is `/Volumes/citibike_project/team_5/transfer`, connected to the team's S3 prefix. On another workspace, create a volume (an external one over the S3 prefix, or a managed one) and fill it, then add `--var data_root=/Volumes/<catalog>/<schema>/<volume>` to every deploy command below.
1. Deploy with `databricks bundle deploy -t prod --var service_principal=<application id> --var schedule_status=PAUSED`. The service principal needs read and write access to the `data_root` volume.
2. Unpause `demand_poll` and `demand_hourly` right away. The hourly job only counts the last finished hour, so hours before it is unpaused are lost, and its estimate step fails harmlessly until `first_run` has written the correction.
3. Run `weather_refresh` by hand until it succeeds. The weather caches in the bucket end on Dec 4 (HRRR) and Dec 5 (temperature), and the refresh stops when more than about two weeks of days are missing, so this first refresh has to run by about Dec 20, 2026. After that the HRRR days from Dec 5 on are no longer refetched and stay empty in the table.
4. Run `first_run` with `databricks bundle run first_run -t prod`.
5. Unpause the remaining jobs, by resuming each schedule in the Jobs UI or by deploying again without `--var schedule_status=PAUSED` (keep `--var service_principal` and any `--var data_root`).

The hourly and daily jobs need the models and the correction, so keep them paused until step 4 has finished. The weather tables are written under a temporary name and renamed, so the refresh can keep running while `first_run` or the weekly job read them. What runs when (UTC unless noted):

| Job | When | What |
|---|---|---|
| `demand_poll` | every 5 minutes | save the status feed |
| `demand_hourly` | minute 5 | hourly counts, corrected estimates, merge old small files |
| `weather_refresh` | minute 50 | rain, temperature, HRRR |
| `hourly_nowcast` | minute 15 | build live rows, predict the next 1 to 6 hours |
| `daily_dayahead` | 23:30 New York | build live rows, predict the next day |
| `weekly_training` | Monday 04:00 New York | merge estimates into the trips, rebuild tables, retrain both products |
| `demand_monthly` | day 10, 06:00 | newest trip month, reload the status export, refit the correction, redo estimates |

Weekly training uses the true trips up to the last published month plus corrected estimates for the newer weeks (marked, and replaced when the trips arrive). To roll a model back, point `models/<product>/<model>/current.json` at the previous tag.

What has run on Databricks. On a paid workspace, with the data staged in a managed volume and no outbound internet, one job ran the steps of `first_run`, the rebuild of the rain table from `rainfall.csv` and of the temperature and HRRR tables from their cached day files, both fits of both products (the largest peaked at about 8 GB of memory, the day-ahead weather model), and one live-row build and prediction of each kind, with no row on the fallback. A shorter test on a Free Edition workspace ran a real poll, hourly counts, the correction, both row builders, a tiny retrain of the four models, one prediction of each kind and the estimate merge. Not yet run on Databricks: the poller over time, the weather and trip downloads, the schedules, the weekly and monthly jobs as jobs, and an external volume over the S3 prefix.

`weather_refresh` decodes GRIB with `cfgrib` and `eccodes`, which crash on serverless environment version 4, so the job uses version 2 (it ran on Free Edition and on the paid workspace).

## Limits

- Before the poller has run there is a gap (the course export is up to a week behind); the three-week fallback covers it and otherwise lags stay missing.
- Estimated lags make the forecast worse than true lags: on Oct 18-31, 2026 the weather model's deviance was about 5.5% (day-ahead) and 6.1% (nowcast) higher with estimated lags than with true lags, and the weather gain stayed about 4% to 6% ([results](results/README.md)). Weekly training on estimates was not refit and scored.
- Calibration is fitted on only a few months, and missed polls lose counts.
- The nowcast runs at minute 15 on the newest HRRR cycle that has been loaded. That cycle is usually about two hours old, so the first one or two forecast hours are often already over when the run finishes.

## Data

Tables and models live under `DATA_ROOT`, which is the team's S3 prefix `s3://cuny-sps-citibike-archive/contributions/team-5/`. [data_pipeline/README.md](data_pipeline/README.md) lists each file with the script that writes it and the code that reads it. Station metadata comes from the course export `exports/station_info.parquet` in the same bucket.
