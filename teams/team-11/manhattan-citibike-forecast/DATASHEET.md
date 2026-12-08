# Datasheet for the Manhattan Citi Bike forecast data

Farhod Ibragimov · DATA 622

## Motivation and collection

The dataset was collected to predict departures at a dock during a future hour. The trip file gives the outcome and the weather and station feeds give the inputs available at issue time. Those two times stay separate in the data.

| Source | What is collected and how it is used |
|---|---|
| Citi Bike monthly trips | Monthly ZIPs come from the public trip archive. The job reads each CSV part, counts starts by Manhattan dock and hour, and records completed parts before marking the release ingested. |
| Citi Bike GBFS | Station information provides dock codes, names, IDs, and coordinates. The hourly run checks whether each dock is installed, renting, and recently reporting. |
| NYC Open Data | The pipeline uses the borough boundary to decide which station coordinates are in Manhattan. |
| Open-Meteo ECMWF IFS | Archived forecast runs supply features for training and replay. The live job saves forecast temperature in °F, precipitation in inches, the source, and when it fetched them. |
| MTA stops and GTFS-realtime alerts | Nearby subway stops are linked to docks. Alert counts and severity are saved with live forecasts for later analysis. The alerts are context. Distance to a linked stop is a model input. |

[Citi Bike trip and live data](https://citibikenyc.com/system-data) · [Data preparation notebook](training/01_prepare_training_data.ipynb)

## Composition and fields

The modeling table `workspace.manhattan_citibike.xgb_model_inputs` contains **33,424,849 rows**. Each row is one dock, forecast origin, and target hour at horizon one, two, or three. The same actual dock-hour can occur under more than one forecast origin. Those rows are kept because the forecast weather available at each origin may differ.

| Field or group | What it means |
|---|---|
| `station_code` | Dock code used to join trip counts to forecasts. GBFS status joins through its `station_id`. |
| `forecast_origin_utc`, `target_hour_utc`, `forecast_horizon` | Issue time, start of the hour being predicted, and hours between them. Calendar features use New York local time. |
| `forecast_temperature_f`, `forecast_precipitation_in` | Weather forecast values for the target hour. |
| `rental_count`, `zero_filled` | Count of completed trips starting in that hour, plus a flag for inferred zeros. |
| `data_split` | Training through April 2026, May validation, or June test. No included origin has a target hour crossing its split boundary. |
| Geography and cluster lookups | Station coordinates, closest linked subway stop within 100 meters when available, and groups from training rental patterns. |

The original splits cover **746 distinct training docks**, **676 May validation docks**, and **680 June test docks**. The separate October replay covers **1,470,467 scored forecasts across 676 docks** with matching actuals, from a roster based on September activity. The live mapping snapshot had **690 docks** when checked on December 7, 2026. Of those, **670** were scored in the 6:00 p.m. Eastern batch. The historical and live station counts cover different periods.

The live forecast table stores predictions, their model IDs, and the weather used at issue time. `live_weather_training_examples` later matches those rows to a fully ingested rental release. The five-table [weather and subway release](DATA_RELEASE.md) is the earlier feature handoff and has its own coverage and 200-meter bridge. It is separate from the labeled Manhattan modeling table.

The Manhattan geography table keeps latitude and longitude and the nearest linked stop by great-circle distance, up to 100 meters. Docks outside that radius have a missing distance. The eight rental-pattern groups come from Ward hierarchical clustering. Each dock is described by its average training rentals for the 168 weekday-hour combinations, counting each actual dock-hour once. The profile is normalized by its sum, so the groups reflect the timing of rentals more than the dock's total volume.

## Processing, gaps, and intended uses

Weather inputs are checked against the origin and joined to their target hour. The join uses UTC, and time-of-day features use New York local time. Live verification and the retraining view infer zero rentals inside short gaps of up to seven days bounded by observations. A longer gap stays unmatched because the trip file doesn't say whether the station was active. The live evaluation reports observed-only results and results including inferred zeros.

The derived examples are for short-horizon Manhattan dock forecasts and evaluating those forecasts. They represent observed departures, which can be limited by available bikes. There are gaps where weather, dock IDs, or trip coverage are missing. One Manhattan weather point also misses neighborhood-level conditions. These rows describe docks and hours. The exported project contains aggregate scores without individual trip records.

## Access and maintenance

The derived data is maintained in the `workspace.manhattan_citibike` Databricks schema. The daily release job tracks successful ingestion and the hourly job adds new forecast rows. The GitHub package contains the scripts, aggregate results, and the manifest for the downloadable feature archive. [Release and maintenance workflow](RUNBOOK.md) · [Datasheets for Datasets](https://arxiv.org/abs/1803.09010)
