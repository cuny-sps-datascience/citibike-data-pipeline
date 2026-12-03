# Model card | Next-hour Citi Bike departures

**Owner** DATA 622 Team 6 · **As of** December 3, 2026

## Model and intended use

The model estimates the expected number of recorded trip starts at one of **31 selected Manhattan Citi Bike stations** in the next full New York clock hour. A forecast issued at 1:05 p.m. estimates starts from 2:00 p.m. up to 3:00 p.m. A station operations analyst can use the estimate and its training-period reference value to flag unusually busy station-hours for human review. Forecasts are expected counts and may be fractional. [PR #82](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/82) · [Live station forecast](https://team6-station-demand-7474644096185196.aws.databricksapps.com)

| Field | Specification |
|---|---|
| App deployment | `team6-station-demand`, release `team6-station-demand-20261203` |
| Model version | `20261203T123817094397Z-lightgbm`, LightGBM 4.7.0 with Poisson objective, calendar and forecast weather |
| Weather-inclusive model checksum | `95fc3a49079b4e2436e5e3ab69423311de166d014f3189489ac5a21557085837` (SHA-256 of `both.txt`) |
| Canonical Unity Catalog bundle | `/Volumes/workspace/citibike_3h/exports/team6_next_hour/expansion-sept-20261203/models/20261203T123817094397Z/lightgbm` |
| Features | Station ID, target New York hour, weekday, month, day of year, weekend and federal holiday flags, and ECMWF temperature, precipitation, rain, snowfall and wind |
| Fallback | Use the calendar model for a missing or stale forecast. A fresh closure flag suppresses the app’s live estimate. The interface identifies stale or unknown station status. |

The app snapshot includes exact copies of the six canonical bundle files. Databricks scoring and replay use the same pinned release. The registry `champion` alias points to an earlier six-station benchmark. The release manifest supplies the canonical path, model version, and individual checksums. [Release manifest](../databricks/release.json) · [Deployment and operations runbook](RUNBOOK.md) · [Expanded Databricks run](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/695743957231296/run/40868919428508)

## Data, fitting, and evaluation

Citi Bike trip starts supply labels. Archived station operation and dated ID evidence identify hours that can support a known count of zero. A zero requires verified operation during the hour and complete trip-file coverage. Hours with ambiguous New York fall-back timestamps or incomplete source evidence stay unknown. Historical weather comes from the Team 6 handoff and Open-Meteo ECMWF Single Runs. The historical selection assumes seven hours between run initialization and availability. The live scorer uses recorded forecast receipt times for the requested target hour. The course catalog contribution is `workspace.citibike_3h.external_weather_reference`. [Dataset datasheet](DATASET_DATASHEET.md) · [Citi Bike data](https://citibikenyc.com/system-data) · [Open-Meteo Single Runs](https://open-meteo.com/en/docs/single-runs-api)

The April 7–October 31, 2026 panel has 154,752 station-hours. The packet contains 126,695 known counts through September 30, including 37,582 supported zeros. The weather-matched fitting pool contains 126,168 rows. Stations qualified using at least 30 distinct days with mature weather-matched labels before the September fold. During that fold, June tuned all learning models and 82,170 mature rows were used for the outer refit. The later app bundle was refit using 126,168 mature rows at the December 3 cutoff. That later fit includes September. The table below evaluates the earlier frozen fold. [Expanded panel and reproducing the holdout](../databricks/README.md#december-3-evidence-and-restart-point)

**September 1–30, 2026 historical holdout.** All four methods use the same 20,819 eligible station-hours, 93.3% of possible hours for the 31-station cohort in that month. MAE and RMSE are departures per hour. Weighted Poisson loss uses a fitting-period station-hour rate to give quieter hours greater influence.

| Model | Poisson log loss | Weighted loss | MAE | RMSE |
|---|---:|---:|---:|---:|
| Historical station, weekday, and hour average | 2.219 | 1.717 | 2.139 | 3.393 |
| Calendar LightGBM | 2.467 | 2.015 | 2.501 | 3.694 |
| Cyclic Poisson with calendar and weather | 2.474 | 1.844 | 2.321 | 3.924 |
| LightGBM with calendar and weather | **2.161** | **1.669** | **2.111** | 3.395 |

The weather model improved on the historical mean at 18 stations by MAE. On 3,008 hours with forecast precipitation above 0.005 inches, its MAE was 1.839 versus 2.560 for the historical mean. On the remaining 17,811 hours it was 2.156 versus 2.068. Across 3,356 hours beginning between 4 p.m. and 7 p.m. inclusive, average signed error was −1.570 departures/hour. These slices describe the same inspected holdout. The separate test of capacity fractions and short inventory changes reduced RMSE and increased MAE and weighted Poisson loss. The app uses inventory for context and closure handling. [Count diagnostics and matched inventory research](../databricks/README.md#replay-and-error-diagnostics)

## Operating evidence and limits

- The December 3 Databricks smoke test saved 31 weather-enabled forecasts for the 2 p.m. New York hour and rendered all 31 locations in a saved-issue replay. It recorded 31 pending target hours and zero evaluated outcomes at review time. This establishes the scoring and monitoring path. Four weeks of measured production accuracy and verified instructor app access remain pending. [Databricks replay](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/462072130354742/run/674802601825896)
- The selected stations have relatively well-observed operations. The results describe those stations and the evaluated period. Station openings, relocations, special events, new neighborhoods, and unusual weather can change error. Compare performance by station, time and weather mode before applying an update outside the audited cohort.
- Recorded starts depend on riders finding available bikes and on which trips appear in the public files. The output should inform analyst review. Stockout risk, unconstrained demand, staffing or truck dispatch, and real-time guarantees of bike availability require separate evidence or models.
- Replay uses immutable forecast records and joins to validated counts after release. Review issue age, weather freshness, calendar fallback, forecast coverage and evaluated counts alongside error. Retraining and promotion are explicit versioned steps. The next independent performance check should use released outcomes from forecasts issued after the new bundle is frozen. [Training, scoring and monitoring runbook](../databricks/README.md#run-the-release-aware-workflow)
