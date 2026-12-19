# Model Card: Citi Bike Stockout Prediction

## 1. Model Details

- **Project:** Citi Bike Stockout Prediction
- **Course:** DATA 622
- **Developed by:** Team 7
- **Date:** December 18, 2026
- **Model type:** Binary classification using logistic regression
- **Regularization parameter:** C = 1.0
- **Prediction horizon:** 30 minutes
- **Development platform:** Databricks, Apache Spark, Scikit-learn, and MLflow
- **Production platform:** Databricks classroom workspace using serverless SQL compute
- **Production scoring frequency:** Every 30 minutes

## 2. Model Overview

The model predicts the probability that an eligible Citi Bike station will experience a bicycle stockout within the next 30 minutes. A stockout occurs when an operational station has zero bicycles available for rental.

Two logistic regression models were developed during the experimentation phase:

1. A baseline model using station-level, temporal, and geographic predictors.
2. An enhanced model incorporating additional historical weather predictors.

The station-only model was selected as the preferred approach because incorporating weather did not improve overall predictive performance.

## 3. Intended Use

The model is intended to support:

- Identification of stations at elevated risk of bicycle shortages.
- Proactive bicycle redistribution and operational planning.
- Improved understanding of short-term bicycle availability.
- Educational demonstrations of production machine learning systems.
- Monitoring of station availability across the Citi Bike network.

The model is designed to support operational decisions rather than independently determine bicycle redistribution strategies.

### Out-of-Scope Uses

The model should not be used to guarantee bicycle availability, predict individual rider behavior, forecast long-term transportation demand, or predict dock shortages. Stations that are already empty are excluded from the stockout-onset prediction population.

## 4. Training Data

The historical dataset was obtained from the course-provided AWS S3 archive containing actual Citi Bike General Bikeshare Feed Specification (GBFS) station observations.

The historical data acquisition process collected:

- 82,727,035 station-status observations.
- 191,192 station-information observations.
- Historical weather forecasts covering 52 geographic locations.
- Historical station observations spanning August through December 2026.

The original model-training notebook used a 1% sample of historical station predictors within the configured training period of August 22 through October 6, 2026.

The archived dataset is substantially larger than the sampled dataset used for model development.

Historical weather information was collected through the Open-Meteo API using HRRR forecast data. Weather predictors were evaluated experimentally but excluded from the preferred production model.

## 5. Model Features

The station-only model uses the following predictors:

| Feature | Description |
|---|---|
| num_bikes_available | Number of bicycles currently available |
| bike_available_fraction | Available bicycles divided by station capacity |
| bike_change_30min_per_minute_fraction | Recent bicycle availability change rate normalized by station capacity |
| log_capacity | Natural logarithm of station capacity |
| weekend | Weekend indicator |
| hour_sin_1 | First daily sine harmonic |
| hour_cos_1 | First daily cosine harmonic |
| hour_sin_2 | Second daily sine harmonic |
| hour_cos_2 | Second daily cosine harmonic |
| geographic_cell | Geographic grouping derived from station coordinates |

Temporal features capture recurring daily transportation patterns, while geographic features account for differences across station locations.

Recent bicycle availability changes provide information about whether a station is gaining or losing bicycles.

## 6. Target Variable

The binary target variable indicates whether an eligible station experiences an observed bicycle stockout within the subsequent 30-minute prediction window.

- **1:** A bicycle stockout occurs within 30 minutes.
- **0:** No bicycle stockout is observed within 30 minutes, with sufficient observation coverage.
- **Null:** Insufficient observation coverage, an existing stockout, or an ineligible station.

Observations with missing target labels are excluded from supervised model training.

## 7. Model Evaluation

Model performance was evaluated using historical observations and a chronological data partitioning approach to reduce temporal leakage.

The following results were obtained during the original offline model evaluation in Databricks Free Edition.

| Evaluation Metric | Station-Only Model | Station + Weather Model |
|---|---:|---:|
| Accuracy | 0.984 | 0.984 |
| ROC-AUC | 0.969 | 0.969 |
| PR-AUC | 0.377 | 0.372 |
| Precision | 0.606 | 0.570 |
| Recall | 0.117 | 0.102 |
| F1 Score | 0.196 | 0.173 |
| Log Loss | 0.044 | 0.044 |

The station-only model demonstrated stronger precision, recall, F1 score, and precision-recall AUC.

Because stockout events are relatively uncommon, accuracy alone is insufficient for evaluating model effectiveness. Precision-recall AUC, precision, and recall provide additional insight into the model's ability to identify stockout events.

The relatively low recall indicates that many actual stockouts may not be identified at the evaluated classification threshold.

## 8. Model Selection

The station-only logistic regression model was selected because it:

- Demonstrated stronger performance across several classification metrics.
- Eliminated dependencies on external weather data.
- Reduced production pipeline complexity.
- Improved operational maintainability.
- Supported more reliable feature availability.

The weather-enhanced model remains an experimental alternative.

## 9. Production Deployment

The classroom deployment uses shared Citi Bike station data from:

- `citibike_project.citibike.silver_station_status`
- `citibike_project.citibike.silver_station_info`

Team-specific production objects are maintained within:

`citibike_project.team_7`

Due to classroom compute restrictions, a SQL-based scoring implementation was developed as a deployment fallback.

The production scoring function is:

`citibike_project.team_7.team7_stockout_probability`

The production predictions are stored in:

`citibike_project.team_7.team7_live_predictions_sql`

The scheduled production job is:

`Team7_SQL_Live_Predictions`

The job executes every 30 minutes and uses station identifiers and observation timestamps to prevent duplicate prediction records.

## 10. Production Validation

The classroom deployment successfully generated predictions for multiple observation cycles.

| Production Validation Metric | Observed Result |
|---|---:|
| First validated prediction cycle | 2,283 predictions |
| Second validated prediction cycle | 2,286 predictions |
| Combined predictions across two cycles | 4,569 |
| History availability in first validated cycle | 100% |
| Invalid probabilities in first validated cycle | 0 |
| Stations with predicted risk of at least 50% in first cycle | 10 |
| Highest predicted risk in first cycle | 63.62% |
| Scheduled scoring interval | 30 minutes |

These results demonstrate successful prediction generation, historical feature availability, and basic production data integrity.

They do not establish predictive accuracy against subsequently observed stockouts. The offline evaluation metrics should not be interpreted as independently verified performance metrics for the classroom SQL fallback.

## 11. Ethical Considerations

The model uses station-level operational information rather than individual rider records or personally identifiable information.

Nevertheless, geographic differences in bicycle availability and historical service patterns may influence model predictions.

Operational decisions based on the model should consider equitable bicycle access across neighborhoods rather than focusing exclusively on stations with the highest predicted demand or stockout probability.

## 12. Limitations

- Stockout events are relatively rare, creating substantial class imbalance.
- Recall remains limited at the evaluated classification threshold.
- Predictions depend on timely and accurate station observations.
- Missing or invalid station capacity may affect feature availability.
- Special events, service disruptions, and unusual weather conditions may influence predictive performance.
- Historical weather coverage was incomplete during experimentation.
- Classroom compute restrictions required an alternative SQL scoring implementation.
- Equivalence between the SQL fallback and the original fitted model requires additional validation.
- Four weeks of classroom production performance monitoring have not been completed.
- Public HTML publishing remains pending because the required workspace compute and AWS publishing permissions were unavailable.

## 13. Future Improvements

Future development should prioritize:

- Classification threshold optimization to improve recall.
- Probability calibration and validation.
- Automated comparison of predictions against observed stockout outcomes.
- Monitoring of model drift and geographic performance differences.
- Validation of the SQL scoring implementation against the original fitted model.
- Automated model retraining and version management.
- Completion of public HTML publishing.
- Additional experimentation with weather and transportation-related predictors.

## 14. References

- Mitchell, M., et al. (2019). Model Cards for Model Reporting. https://arxiv.org/abs/1810.03993
- Citi Bike System Data. https://citibikenyc.com/system-data
- General Bikeshare Feed Specification. https://gbfs.org/
- Open-Meteo Historical Forecast API. https://open-meteo.com/
- MLflow Documentation. https://mlflow.org/docs/latest/
- Scikit-learn Documentation. https://scikit-learn.org/
- Databricks Documentation. https://docs.databricks.com/
- Skops Model Card Documentation. https://skops.readthedocs.io/en/stable/examples.html
