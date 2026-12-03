# Team 6 next-hour station demand

[PR #82](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/82) · [Runbook and evidence](databricks/README.md) · [Live station forecast](https://team6-station-demand-7474644096185196.aws.databricksapps.com)

## What to review

The December 3 deployment forecasts recorded departures for the next full New York hour at 31 Citi Bike stations. The workspace-authenticated app shows current bikes, docks, and station report times. The deployed estimate uses calendar and timely ECMWF weather. Current Citi Bike status provides operating context and suppresses a live forecast when fresh status indicates closure. The app can also compare user-entered weather scenarios.

The active Databricks entry points are [training](databricks/train_release_aware.py), [scoring](databricks/score_station_demand.py), and [monitoring](databricks/monitor_station_demand.py). The expanded deployment uses a dated model bundle. The registry's champion alias still identifies the earlier six-station benchmark.

## Validation evidence

The 31-station September holdout has 20,819 matched station-hours. Weather LightGBM achieved MAE 2.111 departures/hour, compared with 2.139 for the training-only historical mean, 2.501 for calendar LightGBM, and 2.321 for cyclic Poisson. The paired raw-inventory comparison used 20,789 rows. Its RMSE improved from 3.369 to 3.305 while its MAE moved from 2.129 to 2.130 and weighted Poisson loss from 1.690 to 1.707. The expanded Databricks training run reproduced the local comparison. A separate live six-station test wrote to Delta and verified the pending-outcome path. [Databricks training](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/695743957231296/run/40868919428508) · [Delta readback](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/582123180340269/run/1058782886804035)

## Research notebook follow-ups

1. Replay bounded saved forecasts as of a chosen time, showing issue and weather freshness and outcome status.
2. Reuse count-error summaries for observed versus predicted departures and signed bias by local hour, station, and forecast precipitation.
3. Select the latest issue in Spark before collecting dashboard data and use the prepared station geometry to plot demand and evidenced operating state.
4. Reuse the release-aware evaluation across comparisons and test capacity fractions and short pre-issue inventory changes on identical rows.

## Submission gaps

The September metrics measure historical holdout performance. The live Delta check provides operational evidence with pending outcomes. Four weeks of recurring production monitoring and measured accuracy still need evidence. October outcomes require the supplying November trip archive before the full October window can be scored. Verify instructor access, assemble the current model card, datasheet, whitepaper, and runbook, and cite the shared weather table `workspace.citibike_3h.external_weather_reference`. [Course project rubric](https://georgehagstrom.github.io/DATA622Fall2026/assignments/project.html)
