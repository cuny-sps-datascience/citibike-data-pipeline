# Data

This page lists the files under the team's S3 prefix, including the models and predictions written by `src/`.

All keys are under `s3://cuny-sps-citibike-archive/contributions/team-5/` (us-west-2). The code reads each one as `DATA_ROOT/<key>` (see `src/config.py`), so the same layout works on a local copy or a Unity Catalog volume.

| Key | What it holds | Written by | Read by |
|---|---|---|---|
| `forecast/issue_time_table.parquet` | Day-ahead rows, one per station, target hour and issue (00 UTC HRRR cycle), leads 4 to 28. Keys `station, hour_utc, local_date, issue_time_utc, lead_h`; target `starts`; calendar, station and demand-lag features; weather columns (`rain_*`, `temp_*`) that are observed up to the issue time and forecast after it; observed weather `obs_*`; raw forecast `fc_*` and `fc_missing`; `outage_day`, `sample_weight`. 650 stations, local dates 2024-01-01 to 2026-10-31, 14.4M rows. | `data_pipeline/07_build_issue_tables.py build`, then `combine` | `src/02_train.py`, `src/03_predict.py`, daily day-ahead and weekly training jobs |
| `forecast/nowcast_table.parquet` | Nowcast rows, one per station, target hour and hourly issue, leads 1 to 6. Same keys, but only the columns that depend on the lead (`starts_issue_*` recent demand, weather, `fc_*`). 631 stations, local dates 2025-01-01 to 2026-10-31, 55.9M rows. | `data_pipeline/07_build_issue_tables.py` | `src/02_train.py`, `src/03_predict.py`, hourly nowcast and weekly training jobs |
| `features/features_sample.parquet` | Station-hour features for the 650 sample stations: calendar, station, demand lags, observed rain and temperature, outage labels, `sample_weight`. Local dates 2024-01-01 to 2026-10-31. The nowcast reader joins its other columns on `station, hour_utc`. | `src/01_build_features.py build` | `src/tables.py` (nowcast training and prediction), `data_pipeline/07_build_issue_tables.py` |
| `models/<product>/<model>/<tag>/` and `models/<product>/<model>/current.json` | `booster.txt.gz` and `meta.json` (training dates, rows, trees, parameters). `current.json` names the tag that prediction loads. `<product>` is `dayahead` or `nowcast`; `<model>` is `M3` (weather model) or `M0` (no-weather fallback for rows without a forecast). | `src/02_train.py` | `src/03_predict.py` |
| `predictions/<product>/issue=YYYYMMDDHH.parquet` | One row per station and target hour: `station, hour_utc, local_date, issue_time_utc, lead_h, model, pred_starts, fallback, model_tag, version`. `model` is always `M3`; `fallback` is 1 where the forecast was missing and M0 was used. | `src/03_predict.py` | other teams, monitoring |
| `reference/`, `raw/`, `trips/`, `qpe/`, `weather/`, `hrrr/` | Inputs to the tables above. The docstring of each script names its files. `cache/` holds local download caches and is not uploaded. | `data_pipeline/` scripts | `data_pipeline/` scripts |

## Run order

To rebuild everything from public sources, set `DATA_ROOT` to a local folder and run these from the repo root:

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

After that, train with `src/02_train.py` and predict with `src/03_predict.py`.

`hrrr_decode.py` decodes the compressed HRRR chunks for `06_fetch_hrrr.py` and is not run on its own. `qpe_grid_cells.csv` is the list of 640 rainfall grid cells that `01_update_qpe.py` reads.

## On Databricks

The `weather_refresh` job (hourly) runs `01_update_qpe.py`, `03_process_qpe.py`, `05_update_rtma.py` and `06_fetch_hrrr.py --latest`, one task each, through `src/run_task.py`. The other scripts are run by hand when a table has to be rebuilt: `00` and `02` once, `04` after each new month of trip files, and `07` for new issue tables.

- `DATA_ROOT` is the volume path (`/Volumes/<catalog>/<schema>/<volume>`). Volumes do not allow the seeks `np.savez` makes, so the scripts write `.npz` files with `config.save_npz`.
- `01` and `05` read GRIB files with `cfgrib` and `eccodes`. These crash serverless environment version 4 and work on version 2, which the job uses.
- Checked on Free Edition serverless, one day each: `00`, `01`, `02`, `03`, `05`, `06`, and `04` as a dry run. `07` and `01_build_features.py` were not run there.

