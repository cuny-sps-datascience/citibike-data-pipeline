# DATA 622 Team 6 dataset datasheet

**Snapshot reviewed December 3, 2026.** This dataset supports one-hour-ahead forecasts of recorded Citi Bike trip starts at 31 Manhattan stations. The course panel covers April 7 through October 31, 2026, in New York time. September 1–30 is the historical evaluation window. The panel includes October weather and operating evidence. Its October labels await closure of the supplying trip-file window. [PR #82](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/82) · [Runbook and artifacts](../databricks/README.md#december-3-evidence-and-restart-point)

## Composition

One row represents the hour beginning at `target_hour_utc` at one string `station_id`. The station map links that trip short ID to the dated GBFS UUID, station location, and one of six ECMWF request classes. Candidate stations came from the archived Manhattan panel with known, conditionally supported departures. The final cohort required at least 30 distinct labeled, weather-eligible training days before the first evaluation cutoff. [Historical station panel](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/65) · [Panel builder](../scripts/build_expansion_panel.py)

| Count | Station-hours |
|---|---:|
| All rows in the April–October panel | 154,752 |
| Eligible released departure labels | 126,695 |
| Supported zeros within eligible labels | 37,582 |
| Released labels with eligible forecast weather | 126,168 |
| Released labels with eligible weather and fresh inventory | 126,035 |
| September weather-matched evaluation | 20,819 |

The September comparison used the same station-hour keys across its four models. The separate extended inventory comparison used 20,736 September hours with a complete set of matching features. September was inspected during development and remains a retrospective evaluation. [Comparison and inventory evidence](../PR_82_HANDOFF.md#validation-evidence)

## Sources and timing

| Source | Contribution and availability |
|---|---|
| Citi Bike monthly trip ZIPs | Count recorded starts by trip short ID and UTC hour. The archived hourly extracts and newer ZIPs retain checksums and source-month evidence. `label_available_at_utc` uses the latest S3 last-modified timestamp among the archived copies supplying a target date. This reconstructs the availability of the versions used. It may be later than a file's first public appearance. [System data](https://citibikenyc.com/system-data) · [Official archive inventory](https://s3.amazonaws.com/tripdata/?list-type=2&prefix=2026) |
| GBFS station status and information | Archived full-feed observations and dated station information support the operation audit and optional pre-issue inventory features. The audit checks a unique dated station identity within 25 m, installed and renting flags, a five-minute maximum poll gap and feed age, and a 15-minute maximum station-report age. Each supported hour is bracketed by valid observations. Historical inventory uses the latest eligible poll at or before the cutoff, with bikes, available docks, and capacity. The live app uses Citi Bike GBFS for status and operating context. [Official feed](https://gbfs.citibikenyc.com/gbfs/gbfs.json) · [ctbk.dev archive](https://github.com/hudcostreets/ctbk.dev) · [Operating-hour audit](../scripts/build_operating_hours.py) |
| Archived ECMWF IFS forecasts | The October 23 handoff and Open-Meteo Single Runs extension cover the six request classes through October. Features include forecast temperature in °F, wind in mph, and precipitation, rain, and snowfall in inches. The selected run must match the exact target hour and have `selected_run_available_utc` strictly before `target_hour_utc − 65 minutes`. Historical availability assumes seven hours after initialization. The audit records that assumption separately from archive retrieval. [Weather handoff](https://github.com/cuny-sps-datascience/citibike-data-pipeline/releases/tag/team-6-weather-subway-2026-10-23) · [Open-Meteo Single Runs](https://open-meteo.com/en/docs/single-runs-api) · [Weather builder](../scripts/prepare_expansion_weather.py) |

`departures` is zero when operation and complete trip data support the hour and no starts were recorded. Missing operation evidence, incomplete release coverage, and ambiguous trip timestamps leave the count null. The panel joins timestamps in UTC and derives calendar fields in `America/New_York`. During the fall clock change, the repeated local hour maps to two UTC hours. When the source starts lack an offset to distinguish them, both UTC bins remain unknown. Calendar and weather features are prepared separately from outcome counts and release metadata. [Label builder](../scripts/build_expansion_panel.py)

The December 3 NYC archive check found a complete, untruncated listing through October. The October ZIP was last modified November 5 at 16:57:04 UTC. The November object was absent and its direct request returned HTTP 404. The panel closes a month after processing the following nominal archive because trip starts can spill across release boundaries. For example, June depends on June and July files and became available August 12 at 16:03:43 UTC under the recorded receipts. September was available October 5 at 19:43:04 UTC. [Official archive inventory](https://s3.amazonaws.com/tripdata/?list-type=2&prefix=2026) · [Release receipt evidence](../databricks/README.md#station-expansion-handoff)

## Shared weather contribution

The managed table `workspace.citibike_3h.external_weather_reference` contributes a separate Open-Meteo ECMWF IFS time series for a Manhattan reference point at 40.75, −73.98. A row is one initialization and valid time. The table includes the returned grid coordinates, assumed availability, an availability verification flag, and precipitation interval endpoints. Temperature is °C, wind is m/s, and precipitation is mm over the preceding hour. The station panel uses its own six-grid weather mapping. The following query shows an example available under the shared table's retrospective timing assumption. [Shared weather field definitions](https://github.com/cuny-sps-datascience/citibike-data-pipeline/blob/121f4bdec449c5780e8db1c4dac42ea8369f17b2/teams/team-6/docs/weather_reference_datasheet.md)

```sql
SELECT initialization_utc, valid_time_utc, assumed_available_at_utc,
       availability_verified, cell_latitude, cell_longitude,
       temperature_2m, wind_speed_10m, precipitation,
       precipitation_interval_start_utc, precipitation_interval_end_utc
FROM workspace.citibike_3h.external_weather_reference
WHERE valid_time_utc = to_timestamp('2026-09-15T14:00:00Z')
  AND assumed_available_at_utc < to_timestamp('2026-09-15T12:55:00Z')
ORDER BY initialization_utc DESC, dataset_version DESC
LIMIT 1
```

## Access, use, and limitations

The compact course panel is staged at `/Volumes/workspace/citibike_3h/inputs/team6_next_hour/expansion-april-october-20261203` with `prepared_frame.parquet`, `station_map.parquet`, `coverage.csv`, and `manifest.json`. Use the authorized course workspace for the volume and shared table. The panel contains aggregated counts, station identifiers, and feature and evidence timestamps. Raw trip logs and archived status payloads remain in working storage. [Panel and reproduction instructions](../databricks/README.md#december-3-evidence-and-restart-point)

The Citi Bike Data Sharing Policy permits analysis under its license and restricts standalone redistribution and linking trip records to identifiable customers. The project uses the public trip and status sources for course analysis. Attribute the weather contribution to **Weather data by Open-Meteo.com, ECMWF IFS** under CC BY 4.0, and identify the project's normalizations and availability assumptions when reusing it. Open-Meteo's free API terms separately limit its use to noncommercial purposes. [Citi Bike Data Sharing Policy](https://citibikenyc.com/data-sharing-policy) · [Open-Meteo terms](https://open-meteo.com/en/terms) · [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)

The station cohort and polling gates favor observed operating hours at selected Manhattan docks. Counts describe recorded trip starts in the publisher's dataset, with coverage shaped by station service and available inventory. Use the panel to study station activity, count forecasts, and timing-safe model evaluation. Claims about unmet demand, stockout probability, other boroughs, or live forecast accuracy require separate evidence.
