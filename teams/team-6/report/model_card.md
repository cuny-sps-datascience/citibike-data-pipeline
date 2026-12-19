# Model card: Team 6 next-hour station departure forecast

- **Document date:** December 18, 2026
- **Model version:** `20261203T123817094397Z-lightgbm`
- **Release ID:** `team6-station-demand-20261203`
- **Evidence date:** The latest class-workspace execution record available to this document is December 17, 2026.

## Model details

The released estimator is a LightGBM regression model trained with a Poisson objective. It predicts a nonnegative expected count of recorded trip starts for the next full hour at each of 31 selected Manhattan stations. The hourly scoring job requests the weather-enabled model. If a sufficiently recent, valid weather forecast is unavailable, it uses the calendar-only model and records that fallback.

The feature families are station identity and calendar attributes (local hour, weekday, month, day of year, weekend and holiday), plus forecast temperature, precipitation, rain, snowfall and wind speed. The bundle also includes station-by-weekday-by-hour demand curves computed from training-only observations. Weather is accepted only for the requested target hour, when it was received no earlier than three hours before scoring and no later than the issue time.

## Intended use

Use the estimate as a baseline for next-hour station operations and demand monitoring. It may support comparisons between expected and later observed departures after published trip records mature. It is not a prediction of unmet demand, stockout risk, bike availability, station-level causal effects, or an estimate of trips that would occur if more bikes were supplied.

The model covers only its pinned 31-station cohort. It should not be extrapolated to all Citi Bike stations or other cities without new data, evaluation and a newly pinned station bundle.

## Training and evaluation data

The model-development panel covers April 7 through October 31, 2026 for the selected cohort. Rows enter fitting only when labels are supported by trip-release evidence, station operation has been independently verified, weather inputs are eligible, and the configured issue-time cutoff is met. The pinned manifest records 126,168 matched fitting rows and a December 3, 2026 fit cutoff. The model manifest also reports a September 2026 temporal evaluation on 20,819 station-hours; this is a walk-forward evaluation result, not a four-week live-production accuracy result.

The training label is the number of observed trip starts in the station-hour. In the latest available refresh design, November's official trip archive is used to verify October counts; it does not make the October evaluation set into training data. The October refresh had not completed in the latest available class-workspace run record.

## Performance

September 2026 metrics from the pinned bundle's temporal evaluation manifest:

| Model | Rows | MAE (departures/hour) | RMSE | Weighted Poisson loss |
|---|---:|---:|---:|---:|
| Historical station/weekday/hour baseline | 20,819 | 2.139 | 3.393 | 1.717 |
| LightGBM with weather | 20,819 | 2.111 | 3.395 | 1.669 |

The weather model modestly improved MAE and weighted Poisson loss, while RMSE was essentially tied. These results do not establish a large or universal improvement. A separate October candidate comparison recorded MAE 1.90844 against 1.90470 for its baseline; because it did not improve MAE and its refresh workflow had not completed end to end, it was not treated as a promoted replacement.

## Limitations and risks

- A trip count measures completed, served trips, not latent demand. Low availability can suppress recorded starts.
- Weather is spatially coarse relative to individual stations; local weather variation is not represented.
- Model performance may shift by season, station and unusual events. Thanksgiving and other holidays require explicit evaluation.
- Historical release receipts and station-operation evidence constrain the training rows, but do not eliminate all archival and measurement errors.
- No group fairness analysis or four-week scheduled production evaluation is available. The class hourly schedule remained paused in the latest verified status.
- One-time scoring verifies a successful write for one hour; it does not establish long-term reliability or accuracy.

## Monitoring

The intended monitoring outputs are hourly row coverage, model identity, weather freshness/fallback counts, scheduler outcomes, and outcome-based absolute error after labels are released. These are defined by the Team 6 reporting views and monthly refresh workflow. They are not reported as an operational monitoring result until those jobs run successfully on a schedule and mature actuals are joined.

## Contact and reproducibility

The pinned release metadata are in [`mvp/databricks/release.json`](../mvp/databricks/release.json); model training and scoring logic are in [`mvp/databricks/train_release_aware.py`](../mvp/databricks/train_release_aware.py) and [`mvp/databricks/score_station_demand.py`](../mvp/databricks/score_station_demand.py). The model binaries are stored in the Team 6 Unity Catalog exports volume, not Git.
