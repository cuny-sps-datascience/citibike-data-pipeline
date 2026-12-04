# Team 6 next-hour station demand

[PR #82](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/82) · [Runbook and evidence](databricks/README.md) · [Live station forecast](https://team6-station-demand-7474644096185196.aws.databricksapps.com)

## Final submission documents

- [31-station model card](submission/MODEL_CARD.md)
- [Dataset datasheet and shared weather query](submission/DATASET_DATASHEET.md)
- [Production runbook and grading demo](submission/RUNBOOK.md)
- [Technical whitepaper](submission/WHITEPAPER.md)

## What to review

The December 3 deployment forecasts recorded departures for the next full New York hour at 31 Citi Bike stations. The workspace-authenticated app shows current bikes, docks, and station report times. The deployed estimate uses calendar and timely ECMWF weather. Current Citi Bike status provides operating context and suppresses a live forecast when fresh status indicates closure. The app can also compare user-entered weather scenarios.

The active Databricks entry points are [training](databricks/train_release_aware.py), [scoring](databricks/score_station_demand.py), and [monitoring](databricks/monitor_station_demand.py). The expanded deployment uses a dated model bundle. The registry's champion alias still identifies the earlier six-station benchmark.

## Validation evidence

The 31-station September holdout has 20,819 matched station-hours. Weather LightGBM achieved MAE 2.111 departures/hour, compared with 2.139 for the training-only historical mean, 2.501 for calendar LightGBM, and 2.321 for cyclic Poisson. The paired raw-inventory comparison used 20,789 rows. Its RMSE improved from 3.369 to 3.305 while its MAE moved from 2.129 to 2.130 and weighted Poisson loss from 1.690 to 1.707. The expanded Databricks training run reproduced the local comparison. A separate live six-station test wrote to Delta and verified the pending-outcome path. [Databricks training](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/695743957231296/run/40868919428508) · [Delta readback](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/582123180340269/run/1058782886804035)

## Research notebook improvements

1. Replay bounded saved forecasts as of a chosen time, showing issue and weather freshness and outcome status. Spark selects the latest batch for each model version before collecting rows.
2. Inspect count-error summaries and charts by New York hour, station, and forecast precipitation. Weather LightGBM beat the historical mean MAE at 18 of 31 stations and underforecast by 1.570 departures/hour across September's 4–7 p.m. target hours.
3. Open the replay map to check predicted demand, missing forecasts, and the station states supported by issue-time evidence.
4. Reproduce the inventory ablation using the shared monthly evaluator. On 20,736 matched September rows, capacity fractions and short changes reduced RMSE from 3.419 to 3.305, while MAE rose from 2.123 to 2.137 and weighted log loss rose from 1.671 to 1.716. Those results favor keeping the weather bundle for deployment.

[Replay, diagnostics, and ablation commands](databricks/README.md#replay-and-error-diagnostics)

The implementations adapt the shared notebooks' procedures to departure counts. [Prediction dashboard](../../../research-notebooks/3-prediction-dashboard.ipynb) · [Station-status EDA](../../../research-notebooks/1-station-status-eda.ipynb) · [Prediction maps](../../../research-notebooks/1-stockout-prediction-maps.ipynb)

All 22 local tests passed, including the Spark replay cutoff test. A separate Databricks run saved and replayed 31 forecasts with fresh weather and plotted all 31 stations. All target hours were pending when inspected. [Databricks replay validation](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/462072130354742/run/674802601825896)

## Submission gaps

A separate December 4–11 Databricks workflow checks scoring coverage and the official trip archive each day. It gates October training and testing on a verified November download and successful October label validation. The initial daily check and fresh September benchmark both completed. [Week-long background run](submission/RUNBOOK.md#december-411-background-run)

The September metrics measure historical holdout performance. The live Delta check and hourly job provide operational evidence. Four weeks of production monitoring and measured accuracy still need evidence. The December 3 archive check found no November file, which is needed to complete October outcomes. The shared weather query worked under the operator identity. The instructor was absent from this workspace's member list, so their app, table, and saved-run access remain unverified. [Course project rubric](https://georgehagstrom.github.io/DATA622Fall2026/assignments/project.html)
