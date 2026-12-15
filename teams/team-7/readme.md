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

Both models were registered using MLflow.

## Model Performance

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

## Production Deployment

The project uses Databricks Free Edition and the course-provided data processing notebooks.

The Team7_Live_Stockout_Pipeline workflow is scheduled to run every five minutes. It collects live station data, generates stockout probabilities using the registered champion model, and stores predictions in a Delta table.

Production output table:

`workspace.default.team7_live_predictions`

During initial production testing, the pipeline generated 11,588 predictions across five distinct station observation cycles.

## Limitations

- Stockout events are relatively rare, resulting in class imbalance.
- Both models demonstrated low recall despite high overall accuracy.
- Historical weather coverage is incomplete.
- Recent station history was unavailable during the initial live prediction verification.
- Automated weekly retraining and weather refresh have not been fully validated.

## Future Improvements

- Complete historical weather coverage.
- Improve classification thresholds to increase recall.
- Validate recent station history availability.
- Implement and validate automated weekly model retraining.

## Conclusion

This project demonstrates an operational machine learning pipeline using actual historical and live Citi Bike data, Databricks, MLflow, and scheduled prediction jobs. The station-only logistic regression model was selected for production because it performed slightly better than the weather-enhanced model.