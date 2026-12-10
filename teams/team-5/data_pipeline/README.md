# Data

This page lists the files under the team's S3 prefix, including the models and predictions written by `src/`.

`DATA_ROOT` is `s3://cuny-sps-citibike-archive/contributions/team-5` (us-west-2). Set it, for example, to an external volume over that prefix. Every key below sits under it with the same relative path, and the code reads each one as `DATA_ROOT/<key>` (see `src/config.py`), so the same layout also works on a local copy.

The course's own files are outside `DATA_ROOT`: `exports/station_status/` and `exports/station_info.parquet` in the same bucket. We only read them, by their full S3 address (anonymous access). The addresses are the settings `COURSE_STATUS_EXPORT` and `COURSE_STATION_INFO` in `src/config.py`, and both can be changed with an environment variable of the same name.

If `DATA_ROOT` points somewhere new and empty, copy the existing files in first. The scripts that need existing files (`config.require`) stop with a message naming the missing files instead of rebuilding them without telling you.

| Key | What it holds | Written by | Read by |
|---|---|---|---|
| `forecast/issue_time_table.parquet` | Day-ahead rows, one per station, target hour and issue (00 UTC HRRR cycle), leads 4 to 28. Keys `station, hour_utc, local_date, issue_time_utc, lead_h`; target `starts`; calendar, station and demand-lag features; weather columns (`rain_*`, `temp_*`) that are observed up to the issue time and forecast after it; observed weather `obs_*`; raw forecast `fc_*` and `fc_missing`; `outage_day`, `sample_weight`. 650 stations, local dates 2024-01-01 to 2026-10-31, 14.4M rows. | `data_pipeline/07_build_issue_tables.py build`, then `combine` | `src/02_train.py`, `src/03_predict.py`, daily day-ahead and weekly training jobs |
| `forecast/nowcast_table.parquet` | Nowcast rows, one per station, target hour and hourly issue, leads 1 to 6. Same keys, but only the columns that depend on the lead (`starts_issue_*` recent demand, weather, `fc_*`). 631 stations, local dates 2025-01-01 to 2026-10-31, 55.9M rows. | `data_pipeline/07_build_issue_tables.py` | `src/02_train.py`, `src/03_predict.py`, hourly nowcast and weekly training jobs |
| `features/features_sample.parquet` | Station-hour features for the 650 sample stations: calendar, station, demand lags, observed rain and temperature, outage labels, `sample_weight`. Local dates 2024-01-01 to 2026-10-31. The nowcast reader joins its other columns on `station, hour_utc`. | `src/01_build_features.py build` | `src/tables.py` (nowcast training and prediction), `data_pipeline/07_build_issue_tables.py` |
| `models/<product>/<model>/<tag>/` and `models/<product>/<model>/current.json` | `booster.txt.gz` and `meta.json` (training dates, rows, trees, parameters). `current.json` names the tag that prediction loads. `<product>` is `dayahead` or `nowcast`; `<model>` is `M3` (weather model) or `M0` (no-weather fallback for rows without a forecast or with missing rain or temperature). | `src/02_train.py` | `src/03_predict.py` |
| `predictions/<product>/issue=YYYYMMDDHH.parquet` | One row per station and target hour: `station, hour_utc, local_date, issue_time_utc, lead_h, model, pred_starts, fallback, model_tag, version`. `model` is always `M3`; `fallback` is 1 where the forecast or an observed rain or temperature value was missing and M0 was used. | `src/03_predict.py` | other teams, monitoring |
| `status/live/date=YYYY-MM-DD/HHMMSS.parquet` | One station-status snapshot per file: `station_id, fetched_at` (UTC), `num_bikes_available, num_ebikes_available, is_installed, is_renting, last_reported`. | `data_pipeline/08_poll_status.py` | `09_status_to_hourly.py live` |
| `demand/proxy_hourly/date=YYYY-MM-DD.parquet` | Bikes taken per station and UTC hour counted from snapshot drops, before scaling: `station, hour_utc, bikes_taken, n_intervals`. | `data_pipeline/09_status_to_hourly.py` | `10_demand_calibration.py` |
| `reference/demand_calibration.json` | Scale factors by station-size decile and local hour, and each station's decile. | `data_pipeline/10_demand_calibration.py fit` | `10_demand_calibration.py apply` |
| `demand/estimated_starts_hourly/date=YYYY-MM-DD.parquet` | Scaled estimate of trip starts: `station, hour_utc, est_starts, n_intervals`. | `data_pipeline/10_demand_calibration.py apply` | `11_build_live_rows.py`, `12_merge_estimates.py` |
| `forecast/live/<product>/issue=YYYYMMDDHH.parquet` | Live rows for the current issue, in the same columns as the issue tables, built from the corrected 5-minute estimates. `tables.py` reads these first, so `03_predict.py` needs no change. Old files can be deleted. | `data_pipeline/11_build_live_rows.py` | `src/03_predict.py` |
| `trips/trips_with_estimates.parquet` | The trips file plus estimate rows for the hours after the last published trip hour, with a `starts_is_est` flag (starts are float, ends missing for estimate rows). Used only by the weekly build. | `data_pipeline/12_merge_estimates.py` | weekly feature and issue-table builds (`TRIPS_FILE` setting) |
| `trips/series_bounds.json` | `series_end`, `forecast_end`, `trips_end` and `rebuild_from`, used so the builds cover the estimate weeks and redo months that were built from estimates. | `data_pipeline/12_merge_estimates.py` (`07_build_issue_tables.py --rebuild-from auto` moves `rebuild_from` on after a full rebuild) | `src/config.py`, `07_build_issue_tables.py --rebuild-from auto` |
| `status/live/date=YYYY-MM-DD/compacted.parquet` | The small snapshot files of one older day merged into one file (checked, then the small files are deleted). | `data_pipeline/09_status_to_hourly.py` | `09 read_live` |
| `reference/`, `raw/`, `trips/`, `qpe/`, `weather/`, `hrrr/` | Inputs to the tables above. The docstring of each script names its files. `cache/hrrr/` and `cache/rtma/` hold the daily weather files (one per day from 2024-01-01) the hourly refresh rebuilds the HRRR and temperature tables from; they have to be in `DATA_ROOT`, and the refresh stops if old days are missing. | `data_pipeline/` scripts | `data_pipeline/` scripts |

The row counts and date ranges above are those of the tables as uploaded; `first_run` and the weekly job extend them through the newest estimate week. Tables built from `trips/trips_with_estimates.parquet` have float `starts` and an extra `starts_is_est` column. `features/features_sample_stations.csv` records which stations are in the sample. Later builds reuse it, so months that are already built stay consistent; delete the file to draw a new sample.

## Run order

To rebuild everything from public sources and the course's two files (the station list and the status export, both read without a login), set `DATA_ROOT` to a local folder and run these from the repo root:

```
python data_pipeline/00_get_station_info.py
python data_pipeline/01_update_qpe.py --start 2024-01-01
python data_pipeline/02_station_grid_lookup.py
python data_pipeline/03_process_qpe.py
python data_pipeline/04_build_trips.py
python data_pipeline/05_update_rtma.py
python data_pipeline/06_fetch_hrrr.py
python data_pipeline/06_fetch_hrrr.py --assemble
python src/01_build_features.py build
python data_pipeline/07_build_issue_tables.py build
python data_pipeline/07_build_issue_tables.py combine
```

The `first_run` job (`databricks/resources/first_run.job.yml`, no schedule) runs the one-time start below in order, then merges the estimates, rebuilds the feature and issue tables and fits both products; run it once by hand with `databricks bundle run first_run -t prod`, after the other first-start steps in the [main README](../README.md#running-it). The same steps by hand (the course export gives the past of the live demand estimate, the poller gives the rest). The hourly and daily jobs stop with a message until these files exist, so do it before relying on them:

```
python data_pipeline/09_status_to_hourly.py archive --since-days 120     # or --start/--end, reads the course export
python data_pipeline/10_demand_calibration.py fit --latest --days 70
python data_pipeline/10_demand_calibration.py apply --since-trips        # estimates for every day after the last trip count
python src/02_train.py full --product dayahead
python src/02_train.py full --product nowcast
```

The first three create `demand/proxy_hourly/`, `reference/demand_calibration.json` and `demand/estimated_starts_hourly/`. The last two create the models and `models/<product>/<model>/current.json`, and need the issue tables from step 07. `status/live/` fills once the poller runs, `forecast/live/` once the first live rows are built, and `trips/series_bounds.json` once the estimates are merged (by `first_run` or the first weekly run).

After that the jobs keep it going (UTC, unless noted):

| What | When | Script |
|---|---|---|
| Poll the status feed | every 5 minutes | `08_poll_status.py` |
| Hourly counts, then corrected estimates | minute 5 of every hour | `09 live`, then `10 apply` (09 also merges old small files) |
| Weather refresh | minute 50 | `01`, `03`, `05`, `06 --latest` |
| Next-hours rows, then forecast | minute 15 | `11 --product nowcast`, `03_predict.py` |
| Next-day rows, then forecast | 23:30 New York | `11 --product dayahead`, `03_predict.py` |
| Weekly training | Monday 04:00 New York | `12`, `01 --sample-only`, `07 build --rebuild-from auto`, `07 combine`, `02_train.py` |
| Monthly bias correction | day 10, 06:00 | `04 --last latest`, `09 archive --since-days 70`, `10 fit --latest`, `10 apply --since-trips` |

Timing: the poll at minute 0 to 5 finishes before `demand_hourly` at minute 5 reads it, the hourly estimate is ready before the nowcast build at minute 15, and the weather refresh at minute 50 is used by the next hour's forecasts. The day-ahead job uses the newest 00 UTC HRRR cycle, which has been loaded by the weather refreshes before 23:30 New York.

Missing demand hours: a lag value that is missing is taken from the same hour one week earlier, then two, then three (`demand.fill_weeks_back`, original values only, no chaining). If none exists it stays missing, as the models already handle it.

Weekly training data is the true trips up to the last published month plus bias-corrected estimates for the newer weeks. Estimate rows carry `starts_is_est = 1`, and when the next month of trips is published (`12` sets `rebuild_from`) those months are rebuilt from the true trips.

`hrrr_decode.py` decodes the compressed HRRR chunks for `06_fetch_hrrr.py` and is not run on its own. `qpe_grid_cells.csv` is the list of 640 rainfall grid cells that `01_update_qpe.py` reads.

## On Databricks

The bundle in `databricks/` has seven scheduled jobs and a manual `first_run` job. Deploy with `-t prod`, because the `dev` target pauses every schedule; the order for a first start (which jobs to unpause when) is in the [main README](../README.md#running-it). `DATA_ROOT` is the volume path (`/Volumes/<catalog>/<schema>/<volume>`). Volumes do not allow the seeks `np.savez` makes, so the scripts write `.npz` files with `config.save_npz`.

- `01` and `05` read GRIB files with `cfgrib` and `eccodes`. These crash serverless environment version 4 and work on version 2, which the job uses.
- On Free Edition serverless, one day each: `00`, `01`, `02`, `03`, `05`, `06`, and `04` as a dry run. The demand scripts (`08` to `12`) ran there in a short end-to-end test (a real poll, hourly counts, the correction, both row builders, a tiny retrain, one prediction of each kind, the estimate merge).
- On a paid workspace with the data staged in a volume and no outbound internet, one job ran `09 archive`, `10 fit` and `apply`, `12`, `01_build_features.py`, `03`, `05 --assemble`, `06 --assemble`, `07 build` and `combine`, both fits of both products, and one `11` plus `03_predict.py` for each product, all at full size. Not yet run on Databricks: the poller over time, the downloads in `01`, `04`, `05` and `06`, the schedules, the weekly and monthly jobs as jobs, and an external volume over the S3 prefix.

## Live demand estimate

The trip files are published monthly, so the prior-day demand that the lag features need comes from the 5-minute station-status feed. The course's status export on S3 is a weekly batch (the newest day is up to a week old), so it is used for history and for fitting the correction, not as the live source. The public feed only shows the current snapshot, so `08_poll_status.py` saves it every 5 minutes. `09` counts drops in bikes available over the last finished hour (never the hour still in progress, reading from 15 minutes before the hour so no pair is lost). `10` scales that count to trip starts with factors by station-size decile and local hour, refitted each month against the true trips. Missed polls lose counts, and `n_intervals` shows how many pairs an hour had (12 per station when no poll was missed). An hour that `demand_hourly` skips (the job failed) is not counted again later, so the three-week lag rule fills it.

An hour in which the typical station counted fewer than 9 of its 12 five-minute pairs (the poller was down or missed polls) is written as missing in the estimates and left out of the fit, and the three-week lag rule fills it. The nowcast row builder prints a warning when one of the last three hours before the issue has no estimate. Limits: before the poller has run, the only history is the course's weekly export, so there is a gap of up to a week that is filled by the lag rule above. Estimated lags make the forecast worse than true lags (about 5.5% to 6.1% more deviance, see [results](../results/README.md)).
