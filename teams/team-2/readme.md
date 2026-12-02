# Team 2: Citi Bike demand during G train closures

This project looks at how Citi Bike trips and station availability around Greenpoint change when the G train is
suspended, compared with normal weekends. It uses Citi Bike trips, station status, hourly weather and MTA service data.

The folder follows the same layout as the main folder: numbered notebooks, where each stage reads what the stage before
it wrote. `pipeline_config.py` holds the run mode, the table locations and the workspace check that every notebook uses.

## Contents

1. [What is in this folder](#what-is-in-this-folder)
2. [Notebooks](#notebooks)
3. [Run order](#run-order)
4. [Tables each stage writes](#tables-each-stage-writes)
5. [Raw files in the volume](#raw-files-in-the-volume)
6. [Where the data lives](#where-the-data-lives)
7. [Python files](#python-files)
8. [The notebooks folder](#the-notebooks-folder)

## What is in this folder

```text
0-citibike-trip-download.ipynb    stage 0: trip files
0-station-export-download.ipynb   stage 0: station status and station information
0-external-data-download.ipynb    stage 0: MTA, weather and live GBFS snapshots
1-bronze-ingest.ipynb             stage 1: raw files into Delta tables
2-silver-prepare.ipynb            stage 2: cleaned and hourly tables
3-gold-study-panels.ipynb         stage 3: study panels, baselines and splits
4-demand-analysis.ipynb           stage 4: the analysis and models
shared-pipeline-setup.ipynb       run first by every notebook with %run
pipeline_config.py                run mode, table names, workspace check
study_definitions.py              study periods, closure notices, thresholds
study_transformations.py          pandas functions behind the panels
notebooks/                        original analysis and proposal notebooks (reference)
.vscode/settings.json             editor settings for this folder
```

## Notebooks

| Stage | Notebook | What it does |
|---|---|---|
| 0 | [0-citibike-trip-download](0-citibike-trip-download.ipynb) | Downloads the monthly trip zip files from the public bucket and unzips them |
| 0 | [0-station-export-download](0-station-export-download.ipynb) | Downloads station status and station information from the main pipeline's public export |
| 0 | [0-external-data-download](0-external-data-download.ipynb) | MTA alerts, ridership and stations, weather, and live GBFS snapshots |
| 1 | [1-bronze-ingest](1-bronze-ingest.ipynb) | Loads the raw files into Delta tables without filtering anything |
| 2 | [2-silver-prepare](2-silver-prepare.ipynb) | Cleans trips, builds hourly demand and station status, weather, G stops and closure windows |
| 3 | [3-gold-study-panels](3-gold-study-panels.ipynb) | Builds the station by hour panels, baselines and the train, validation and test splits |
| 4 | [4-demand-analysis](4-demand-analysis.ipynb) | The analysis: exploration, Poisson and LightGBM models, closure effect and evaluation |

[shared-pipeline-setup](shared-pipeline-setup.ipynb) is not a stage. Every notebook runs it first with `%run`.

## Run order

1. `0-station-export-download`
2. `0-citibike-trip-download`
3. `0-external-data-download` (after the station export, because the weather locations come from the station list)
4. `1-bronze-ingest`
5. `2-silver-prepare`
6. `3-gold-study-panels`
7. `4-demand-analysis`

The first trip download is the slow step, about 11 GB. After that, trip months only reload when their files change. Set
`full_refresh` to `true` in the notebook widgets to reload all of them. Stage 4 also needs `scikit-learn`, `lightgbm`,
`scipy` and `matplotlib` on the cluster.

## Tables each stage writes

All tables go to the schema chosen by `run_mode` (see below).

| Stage | Tables |
|---|---|
| 1 Bronze | `bronze_trips`, `bronze_trips_ingest_log`, `bronze_station_status`, `raw_station_info`, `raw_mta_live_alerts_snapshot`, and the reference file tables: `raw_mta_subway_stations`, `raw_mta_subway_alerts_2026`, `raw_mta_g_alerts_2012_2020`, `raw_mta_g_delay_incidents_monthly`, `raw_mta_g_station_hourly_ridership_2026`, `raw_greenpoint_station_weather_lookup`, `raw_greenpoint_weather_hourly_2026`, `raw_greenpoint_weather_hourly_extended` |
| 2 Silver | `trips`, `trips_ingest_log`, `trips_station_hourly`, `station_status_hourly`, `weather_hourly`, `mta_g_stops`, `mta_g_service_events`, `greenpoint_station_g_stop_distances`, `g_service_closures_confirmed`, `g_service_closures_confirmed_pre_august`, `g_service_reduction_windows_inferred`, `silver_data_quality_checks` |
| 3 Gold | `greenpoint_station_exposure`, `analysis_station_hour_panel`, `trip_hourly_model_stations`, `model_station_sets`, `model_station_g_stop_distances`, `mta_subway_shutdowns`, `shutdown_events`, `stations`, `analysis_station_hour_panel_extended` (the main modeling table), `baseline_accuracy_by_month`, `status_proxy_check`, `shutdown_effect_screening`, `data_quality_checks` |

Stage 4 only reads tables. It does not write any.

## Raw files in the volume

The stage 0 notebooks fill the `datasource` folder of the `raw` volume.

| File or folder | Written by | Read by |
|---|---|---|
| `YYYYMM-citibike-tripdata/` (15 months, 2024-05 to 2026-10) | trip download | Bronze (`bronze_trips`) |
| `station_status/nyc_date=.../` | station export download | Bronze (`bronze_station_status`) |
| `station_info.parquet` | station export download | Bronze, and the weather locations in the external download |
| `MTA_Subway_Stations_20261003.csv`, `mta_subway_alerts_2026.csv`, `mta_g_alerts_2012_2020.csv`, `mta_g_delay_incidents_monthly.csv`, `mta_g_station_hourly_ridership_2026.csv` | external download | Bronze |
| `greenpoint_station_weather_lookup.csv`, `greenpoint_weather_hourly_2026.csv`, `greenpoint_weather_hourly_extended.csv` | external download | Bronze |
| `mta_live_alerts_snapshot.json` | copied from `workspace.citibike` | Bronze (`raw_mta_live_alerts_snapshot`) |
| `mta_live_alerts/`, `gbfs_station_information/`, `gbfs_station_status/`, `station_information.json`, `station_status.json` | external download | nothing yet; these start a history of the live feeds |
| `processed/` | Bronze, Silver and Gold | staging copies used while loading tables |

## Where the data lives

* Workspace: `https://dbc-ea9cccbd-698c.cloud.databricks.com`, ID 7474656759723868. Every notebook checks both before it
  writes anything.
* The `run_mode` widget decides where output goes. `dev` (the default) writes to `workspace.team2_dev` and `production`
  writes to `workspace.team2`. Raw files go to the `raw` volume of the same schema.
* `workspace.citibike` is read only. The only thing we take from it is the existing study files, which
  `0-external-data-download` copies into our own volume the first time. One of them, `mta_live_alerts_snapshot.json`, is a
  snapshot of a live MTA feed, so it cannot be downloaded again. Writing to `workspace.citibike` is blocked.
* Trips come from the public Citi Bike bucket. Station status and station information come from
  `s3://cuny-sps-citibike-archive/exports`, which the main pipeline's `5-weekly-training-export` fills (no credentials
  needed). We only download 2026-08-21 to 2026-10-01, because the latest station snapshot decides which stations the
  study uses.
* There are no job definitions here. If you want to schedule a notebook, create the job in Databricks and set
  `run_mode` to `production`.

## Python files

* `pipeline_config.py`: the run mode, schema names, the list of known tables, the workspace check and the helper that
  reads a table into pandas.
* `study_definitions.py`: the study periods (May to September 2024 and January to September 2026), the Greenpoint area,
  the MTA closure notices and the thresholds.
* `study_transformations.py`: the pandas functions that build the exposure tables, the panels, the baselines and the
  weather time zone conversion.

## The notebooks folder

`notebooks/` holds the original work, kept for reference. These notebooks use a helper package that no longer exists, so
they will not run as they are.

| File | What it is |
|---|---|
| `analysis/02_citibike_demand_analysis.ipynb` and `.pdf` | The full report. Stage 4 is the runnable copy. |
| `analysis/01_data_preparation.ipynb` and `.pdf` | The data preparation section, with the data quality results. Stages 0 to 3 replace its code. |
| `proposal/Project ML In Production - DATA 622.ipynb` | The project proposal. |
