# Dataset datasheet: Team 6 station-hour departure panel

- **Document date:** December 18, 2026
- **Dataset purpose:** Train and evaluate next-hour forecasts of observed Citi Bike trip starts for a selected 31-station cohort.

## Motivation and intended uses

The panel joins station-hour trip counts to station operation evidence and archived weather forecasts. It exists to evaluate whether calendar, station history and forecast weather can estimate recorded departures at the time an hourly operational forecast would be made. The resulting model may support a station-level demand-monitoring baseline. It is not a measure of suppressed or unmet demand and is not suitable by itself for causal analysis of service disruptions or rebalancing interventions.

## Sources and composition

| Source | Contents used | Role and provenance |
|---|---|---|
| Citi Bike monthly trip history | Ride start time and start station identifier; records from public monthly archives | Aggregated to observed station-hour starts. Citi Bike describes the downloadable trip files on its [system-data page](https://citibikenyc.com/system-data). |
| Citi Bike GBFS station status and station information | Station status snapshots and station metadata | Read in the class workspace from `citibike_project.citibike.silver_station_status` and `citibike_project.citibike.silver_station_info`; used for current station context and operation evidence. GBFS distinguishes real-time status from relatively static station information ([GBFS overview](https://gbfs.org/get-started/)). |
| Open-Meteo archived forecast data | Forecast values for target-hour weather | Provides training-time weather inputs aligned with the operational weather feed. The historical forecast product archives forecast model output, distinct from a reanalysis of observed weather ([Historical Forecast API](https://open-meteo.com/en/docs/historical-forecast-api)). |
| Prepared station map and station-hour panel | Station identifiers, selected cohort, operation evidence, release-qualified counts, weather mapping | Produced by Team 6 preparation code and staged in the Unity Catalog `inputs` volume. Model and forecasts are stored in `exports`. |

The documented panel covers April 7–October 31, 2026. It contains 154,752 station-hour rows for the 31 selected stations; 126,695 rows have release-qualified departure labels, 37,582 of those labels are zero, and 126,168 rows match the weather and label eligibility rules. These counts are the prepared panel manifest's values, not a claim that every station-hour has a known target.

## Collection and processing

Monthly trip archives are downloaded only after the public listing identifies the month. The staging code checks the published object identity, size and checksum before retaining the file. It selects trips by start station, converts timestamps to UTC station-hours while preserving local dates for release rules, and aggregates counts. The source records are not copied into the model feature table as individual rider-level examples.

Labels are not filled indiscriminately with zero. A zero is used only where the source and operation checks support that station-hour; unknown, inactive, incomplete and ambiguous daylight-saving-time observations remain ineligible. The training process requires the trip label to have been released and operation verified before its cutoff. A five-minute issue buffer is applied. Weather rows must match the target time and be available before scoring. The selected cohort must meet the minimum eligible training-day requirement per station.

## Access, storage and maintenance

The class workspace uses catalog `citibike_project`, schema `team_6`, and volumes `inputs` and `exports`. The hourly forecast log is `citibike_project.team_6.team6_station_hourly_forecasts`. Prepared panels, station maps, archived inputs and model bundles are kept in the volumes at the paths defined by the job YAML and `mvp/databricks/release.json`; binary data are intentionally outside Git. The current silver station tables are instructor-provided class sources.

Trip archives, station data, and forecast weather are public or operational records, but source licensing and access conditions still apply. Retain source checksums and collection dates when republishing derived data. The panel contains station-level counts and no direct personal identifiers, but an upstream trip archive includes ride-level records; those raw records should not be published as part of this project dataset.

## Known gaps

The course requires each team to add an external data source and expose it as a documented shared-catalog table accessible to other teams. The project uses external trip and weather data, but the latest handoff evidence does not verify that a qualifying derived external-data table is documented and readable by another team. The forecast output table is not counted as proof of that requirement. This access check and the intended shareable table should be confirmed with the instructor before claiming the requirement is complete.

The weather archive is a model output, not ground-truth weather. Historical station locations and operation evidence can be incomplete. Weather grid cells are coarser than station locations. Trip archive corrections or publication timing can change which labels qualify. Preserve the original release receipts and panel manifest with every refreshed build.
