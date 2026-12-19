# Team 7 – Citi Bike Stockout Prediction

## Project Objective

The objective of this project is to predict whether a Citi Bike station will experience a bike stockout within the next 30 minutes using machine learning.

## Data Sources

- Actual historical Citi Bike station status and station information from the course AWS S3 archive.
- Live Citi Bike station data.
- Historical HRRR weather forecasts collected through the Open-Meteo API.

The historical station dataset contains 82,727,035 station status records. Weather data was collected for 52 geographic locations.

## Methodology

Two logistic regression models were developed and evaluated using Databricks:

- Baseline model using station-level predictors.
- Enhanced model using station-level predictors and weather variables.

Both models were originally registered using MLflow in Free Edition. The classroom training notebook uses only the station-based model.

## Model Performance

The following results are from the original Free Edition offline evaluation, not the classroom deployment.

| Metric | Baseline | Weather-Enhanced |
|---|---:|---:|
| Accuracy | 0.984 | 0.984 |
| ROC-AUC | 0.969 | 0.969 |
| PR-AUC | 0.377 | 0.372 |
| Precision | 0.606 | 0.570 |
| Recall | 0.117 | 0.102 |
| F1-score | 0.196 | 0.173 |
| Log Loss | 0.044 | 0.044 |

The baseline model was selected as the champion model because it achieved better precision, recall, F1-score, and PR-AUC. The weather-enhanced model was registered as the challenger.

## Project Notebooks

| Notebook | Purpose |
|---|---|
| 01-team7-weather-ingestion | Weather data configuration and location mapping |
| 02-team7-historical-weather | Historical weather collection |
| 03-team7-model-training | Model training, evaluation, and MLflow registration |
| 04-team7-live-predictions | Live stockout prediction and storage |
| 05-team7-publish-page | Generate and upload the current predictions page |

Notebooks 01 and 02 are retained for the original weather experiment and are not part of the classroom scoring job.

## Production Deployment

The pipeline has been updated for the classroom Databricks workspace. Live scoring reads the shared station tables:

- `citibike_project.citibike.silver_station_status`
- `citibike_project.citibike.silver_station_info`

Training uses the shared `gold_station_predictors` and `gold_station_targets` tables in `citibike_project.citibike`. The output schema is configurable through the `schema` notebook parameter, with `citibike_project.team_7` as the default.

| Output | Location |
|---|---|
| Training data | `citibike_project.team_7.team7_training_data` |
| Predictions | `citibike_project.team_7.team7_live_predictions` |
| Registered model | `citibike_project.team_7.team7_bike_stockout_baseline` |
| Model alias | `champion` |

The `Team7_Live_Stockout_Pipeline` job is configured to run every 30 minutes using Serverless job compute. Notebook 04 runs first in production mode, followed by Notebook 05 if scoring succeeds. Model training is separate from the scheduled job.

Notebook 05 generates an HTML page of the latest station predictions and is configured to upload it to:

`s3://cuny-sps-citibike-archive/contributions/team-7/public/index.html`

The schedule is currently paused. Classroom model registration, scoring and S3 publishing have not yet been validated. Interactive Python compute was unavailable during setup; job compute execution and bucket access remain untested.

During the earlier Free Edition production test, the pipeline generated 11,588 predictions across five distinct station observation cycles. These counts do not represent classroom deployment results.

## Limitations

- Stockout events are relatively rare, resulting in class imbalance.
- Both models demonstrated low recall despite high overall accuracy.
- Historical weather coverage is incomplete.
- Recent station history was unavailable during the initial live prediction verification.
- Automated weekly retraining has not been fully validated.
- Classroom execution and publishing remain unverified.

## Future Improvements

- Validate classroom training, scoring and HTML publishing before activating the schedule.
- Improve classification thresholds to increase recall.
- Validate recent station history availability.
- Implement and validate automated weekly model retraining.

## Conclusion

The station-only logistic regression model was selected for production because it performed slightly better than the weather-enhanced model. The original pipeline was tested in Free Edition, and the classroom version has been configured for 30-minute scoring and HTML publishing. Classroom execution remains to be validated.


## Final Project Documentation

The following documents constitute the final DATA 622
project documentation submitted on December 18, 2026.

- [Model Card](MODEL_CARD.md) — Model development, intended use, evaluation metrics, and limitations.
- [Dataset Datasheet](DATASHEET.md) — Data sources, composition, collection, and intended uses.
- [Production Runbook](RUNBOOK.md) — Production architecture, scheduling, monitoring, and troubleshooting.
- [Technical Whitepaper](WHITEPAPER.md) — Comprehensive project report, methodology, deployment, results, and reflection.

## Final Deployment Status

The classroom SQL prediction pipeline is operational
and scheduled to execute every 30 minutes.

Initial deployment generated 4,569 predictions across
two observation cycles.

The HTML publishing component has been prepared but
publication remains pending due to classroom compute
and storage access restrictions.

Historical model performance is documented separately
from the SQL fallback, whose predictive performance
has not yet been independently validated.
