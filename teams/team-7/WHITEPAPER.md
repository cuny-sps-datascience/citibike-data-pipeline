# Predicting Citi Bike Station Stockouts: From Machine Learning Development to Production Deployment

**Course:** DATA 622  
**Team:** Team 7  
**Date:** December 18, 2026

## Executive Summary

Bike-sharing systems provide an important transportation alternative for individuals traveling throughout New York City. However, the effectiveness of these systems depends on the availability of bicycles when and where riders need them. A station that runs out of bicycles can disrupt travel plans, reduce customer satisfaction, and create additional operational challenges.

This project develops a predictive system that estimates the probability of a Citi Bike station experiencing a bicycle stockout within the next 30 minutes. The system combines historical station observations, current bicycle availability, geographic characteristics, and temporal features to identify stations at risk.

Two logistic regression models were developed using historical Citi Bike data: a station-only baseline model and an enhanced model incorporating weather forecasts. Both models achieved a receiver operating characteristic area under the curve (ROC-AUC) of approximately 0.969. However, the station-only model demonstrated slightly stronger precision, recall, and precision-recall performance.

The project progressed from historical model development to an operational Databricks pipeline. Classroom compute restrictions required an alternative SQL-based scoring implementation, which successfully generated and stored predictions on a 30-minute schedule. Initial classroom deployment produced 4,569 predictions across two observation cycles.

The project demonstrates the importance of considering predictive performance, infrastructure limitations, data quality, reproducibility, and operational reliability when developing production machine learning systems.

## 1. Problem Definition

### 1.1 The Transportation Challenge

Citi Bike operates a large network of bicycle-sharing stations throughout New York City and surrounding communities. Riders depend on the availability of bicycles to commute, complete errands, and connect with other forms of transportation.

Unlike traditional transportation services that operate according to fixed schedules, bicycle-sharing systems experience continuously changing inventory levels. Bicycle availability at individual stations depends on rider behavior, commuting patterns, station capacity, geographic location, and operational conditions.

A station located near a residential neighborhood may experience substantial bicycle departures during morning commuting hours. Conversely, stations located near employment centers may experience increasing departures during evening commuting hours.

These patterns create an imbalance between bicycle supply and demand.

When all available bicycles are removed from a station, a bicycle stockout occurs. Although current station availability can be monitored directly, knowing that a station currently has bicycles does not indicate whether those bicycles will remain available in the near future.

This distinction motivates the development of a predictive rather than purely descriptive system.

### 1.2 Project Objective

The objective of this project is to estimate the probability that an operational Citi Bike station with bicycles currently available will experience a bicycle stockout within the next 30 minutes.

The project addresses a binary classification problem:

- A positive outcome represents a bicycle stockout onset within the prediction horizon.
- A negative outcome represents the absence of an observed stockout within the prediction horizon, subject to the target construction and observation coverage requirements.

Rather than generating only a binary classification, the system produces a numerical risk estimate between zero and one.

These estimates allow stations to be ranked according to their predicted risk.

Potential applications include identifying stations requiring additional monitoring, supporting bicycle redistribution planning, and helping riders understand near-term availability risks.

The system is intended as a decision-support tool rather than an autonomous bicycle redistribution system.

## 2. System Design

### 2.1 Data Sources

The project uses historical and live Citi Bike station data collected through the General Bikeshare Feed Specification (GBFS) and maintained through the course data infrastructure.

Historical data was retrieved from the course AWS S3 archive and processed within Databricks.

The original historical dataset included approximately 82.7 million station status observations and 191,192 station information records. These records represent repeated observations over time rather than unique stations.

The archived data covered August through December 2026.

Station status data provided information about available bicycles, available docks, disabled equipment, operational status, and observation timestamps.

Station information data supplied additional characteristics, including station names, geographic coordinates, and station capacity.

Historical weather forecasts were also collected through the Open-Meteo API using High-Resolution Rapid Refresh (HRRR) forecast data.

Weather information was collected for 52 geographic locations and included temperature, relative humidity, precipitation, snowfall, snow depth, wind speed, and cloud cover.

Weather data was incorporated into an experimental model to evaluate whether environmental conditions provided additional predictive value.

### 2.2 Data Processing Architecture

The project follows a layered data processing architecture that separates raw observations, cleaned station information, engineered predictors, and prediction outputs.

The classroom deployment uses shared silver-layer station tables maintained by the course infrastructure:

- `citibike_project.citibike.silver_station_status`
- `citibike_project.citibike.silver_station_info`

Historical gold-layer predictors and targets support machine learning development.

Team-specific production objects are maintained in the assigned schema:

`citibike_project.team_7`

This separation reduces unnecessary duplication of upstream data collection and provides a consistent foundation for production scoring.

### 2.3 Production Architecture

The following diagram illustrates the classroom scoring workflow.

```mermaid
flowchart TD
    A[Citi Bike GBFS Feed] --> B[Shared Classroom Data Pipeline]
    B --> C[Silver Station Status]
    B --> D[Silver Station Information]
    C --> E[Team 7 Live Feature Engineering]
    D --> E
    E --> F[SQL Stockout Risk Function]
    F --> G[Production Predictions Table]
    H[30-Minute Databricks Scheduler] --> F
    G --> I[Production Monitoring]
    G -.-> J[HTML Prediction Page - Pending Publication]
```

The production workflow uses the most recent station observations to construct predictors and generate stockout risk estimates.

Predictions are stored persistently, allowing historical scoring cycles to be reviewed rather than replacing previous results with each execution.

### 2.4 Technology Selection

Databricks was selected as the primary development and deployment platform because it integrates distributed data processing, SQL analytics, machine learning experimentation, model registration, and job scheduling.

Apache Spark supported processing the large historical dataset. MLflow supported experiment tracking and model registration during the original development phase.

GitHub provided version control and a centralized location for source code and project documentation.

AWS S3 supported historical data storage and was identified as the intended destination for the public prediction page.

The combination of these technologies provided experience with both machine learning development and the infrastructure required to operationalize predictive systems.

## 3. Machine Learning Components

### 3.1 Feature Engineering

Feature engineering was designed to represent both the current state of a station and the direction in which bicycle availability was changing.

The station-only model incorporated the following predictors:

| Predictor | Description |
|---|---|
| `num_bikes_available` | Current number of available bicycles. |
| `bike_available_fraction` | Available bicycles relative to station capacity. |
| `bike_change_30min_per_minute_fraction` | Recent bicycle availability change normalized by time and capacity. |
| `log_capacity` | Log-transformed station capacity. |
| `weekend` | Indicator distinguishing weekends from weekdays. |
| `hour_sin_1` | First-order cyclical hour representation. |
| `hour_cos_1` | First-order cyclical hour representation. |
| `hour_sin_2` | Second-order cyclical hour representation. |
| `hour_cos_2` | Second-order cyclical hour representation. |
| `geographic_cell` | Geographic grouping of station locations. |

Current bicycle availability provides an immediate indication of inventory conditions.

However, two stations with the same number of available bicycles may have substantially different stockout risks depending on their recent inventory changes and surrounding demand patterns.

Historical availability changes provide information about whether a station is gaining or losing bicycles.

Cyclical time features represent daily commuting patterns without introducing an artificial discontinuity between midnight and the end of the previous day.

Geographic features allow the model to account for differences in station behavior across locations.

### 3.2 Target Construction

The prediction target was constructed using historical station observations and a 30-minute prediction horizon.

The target identifies whether a station with available bicycles subsequently experiences a stockout within that period.

Historical observations must provide sufficient coverage to determine the outcome reliably. Missing observations and substantial reporting gaps can prevent accurate target construction.

The original gold-layer dataset contained approximately 75.7 million labeled bicycle observations. The observed bicycle stockout onset rate was approximately 1.94%.

This low event rate created a substantial class imbalance, making model evaluation more challenging than a conventional balanced classification problem.

### 3.3 Model Development

Logistic regression was selected as the primary modeling approach because it provides interpretable probability estimates, relatively efficient training, and straightforward deployment compared with more complex machine learning algorithms.

Two models were developed:

**Station-only baseline model:** Used current availability, recent inventory changes, capacity, geographic information, and temporal predictors.

**Weather-enhanced model:** Combined station-level predictors with historical weather forecast information.

The weather experiment investigated whether environmental conditions improved the prediction of near-term bicycle shortages.

Historical observations were sampled to reduce computational requirements during model development. Chronological separation was used for model evaluation to better reflect the future-facing nature of the prediction problem.

The models were evaluated using multiple classification metrics rather than relying exclusively on accuracy.

### 3.4 Model Evaluation

The historical evaluation produced the following results:

| Evaluation Metric | Station-Only Model | Weather-Enhanced Model |
|---|---:|---:|
| Accuracy | 0.984 | 0.984 |
| ROC-AUC | 0.969 | 0.969 |
| Precision-Recall AUC | 0.377 | 0.372 |
| Precision | 0.606 | 0.570 |
| Recall | 0.117 | 0.102 |
| F1 Score | 0.196 | 0.173 |
| Log Loss | 0.044 | 0.044 |

Both models demonstrated strong historical discrimination according to ROC-AUC.

However, accuracy must be interpreted cautiously because stockout events represent a small proportion of observations. A model that frequently predicts the majority class can achieve high accuracy while failing to identify many actual stockouts.

Precision-recall metrics provide additional insight into performance on the minority class.

The station-only model achieved a precision of 60.6% and a recall of 11.7% at the evaluated classification threshold.

Although many positive classifications were correct, the model failed to identify a substantial proportion of actual stockout events at that threshold.

Future threshold optimization could improve recall, although doing so would likely increase false-positive predictions.

### 3.5 Model Selection

The station-only model was selected as the preferred machine learning approach.

The weather-enhanced model did not demonstrate meaningful improvements in the evaluated metrics. In addition, weather integration introduced additional data collection requirements, incomplete historical coverage, and greater operational complexity.

Selecting the simpler model reduced infrastructure dependencies while preserving comparable historical predictive performance.

This decision illustrates an important production machine learning principle: additional predictors and system complexity should be justified by measurable improvements.

The original station-only and weather-enhanced models were registered through MLflow as champion and challenger models, respectively.

## 4. Application Demonstration and Production Deployment

### 4.1 Initial Deployment

The original production implementation was developed using Databricks Free Edition.

The workflow collected current station observations, generated features, applied the fitted machine learning model, and stored station-level predictions.

The original scheduled pipeline operated every five minutes.

Following instructor feedback, the project was migrated to the shared classroom workspace, where station data was already being collected and maintained.

The revised scoring frequency was changed to every 30 minutes.

This change aligned the production workflow with classroom infrastructure requirements and reduced unnecessary duplication of station data collection.

### 4.2 Classroom Deployment Challenges

During classroom migration, the project encountered restrictions affecting Python notebook execution.

Although the classroom workspace provided access to a Serverless SQL Warehouse, the compute resources required to execute the original Python-based machine learning workflow were unavailable.

This created a practical challenge: the original model development process was functional, but its intended deployment mechanism could not be executed using the available classroom resources.

To continue operational deployment, the project implemented an alternative SQL-based scoring workflow.

The classroom implementation uses three primary production objects:

| Production Object | Purpose |
|---|---|
| `team7_live_features` | Generates current station predictors. |
| `team7_stockout_probability` | Calculates stockout risk estimates. |
| `team7_live_predictions_sql` | Stores predictions across observation cycles. |

The SQL implementation is explicitly identified as `sql_fallback` in the prediction records.

Numerical equivalence between this scoring function and the original fitted MLflow model has not been established. Consequently, the historical model evaluation metrics cannot be directly attributed to the SQL fallback.

This distinction is important for maintaining transparency about the system's actual deployment status.

### 4.3 Scheduled Production Scoring

The classroom production job is named:

`Team7_SQL_Live_Predictions`

The job is configured to execute every 30 minutes using the available Serverless SQL Warehouse.

Each execution reads current station features, calculates risk estimates, and inserts previously unscored station observations into the production prediction table.

A SQL MERGE operation prevents duplicate predictions by matching station identifiers and observation timestamps.

The resulting design supports repeated scheduled execution while preserving historical prediction records.

### 4.4 Initial Production Results

The classroom production workflow demonstrated successful scheduled execution on December 18, 2026.

An observed scheduled execution completed in approximately 22 seconds.

The following results were recorded during initial classroom deployment:

| Observation Cycle | Predictions Generated | Unique Stations |
|---|---:|---:|
| Initial cycle | 2,283 | 2,283 |
| Subsequent cycle | 2,286 | 2,286 |
| Total | 4,569 | — |

Initial validation identified zero invalid prediction probabilities.

The subsequent observation cycle demonstrated that the production system could generate additional predictions as newer station data became available.

These results establish initial operational functionality. They do not establish the predictive accuracy of the SQL fallback or long-term production reliability.

### 4.5 Demonstrating the Application

The prediction table can be queried to identify stations with the highest estimated stockout risk during the most recent scoring cycle.

```sql
SELECT
    station_name,
    num_bikes_available,
    ROUND(p_bike_stockout * 100, 2) AS stockout_risk_pct,
    fetched_at,
    prediction_at
FROM citibike_project.team_7.team7_live_predictions_sql
WHERE fetched_at = (
    SELECT MAX(fetched_at)
    FROM citibike_project.team_7.team7_live_predictions_sql
)
ORDER BY p_bike_stockout DESC
LIMIT 20;
```

This query provides an application-level view of the system by presenting the highest-risk stations alongside their current bicycle availability.

An operations analyst could use this information to prioritize stations for additional monitoring or investigate potential redistribution needs.

A separate HTML publishing component was also prepared to present current predictions in a human-readable web page.

The intended publication destination is:

`contributions/team-7/public/index.html`

However, classroom compute restrictions and storage access limitations prevented verification of successful publication.

The publishing component remains available for execution once the necessary permissions and computing resources are provided.

### 4.6 Production Monitoring

Production monitoring is essential because successful execution alone does not guarantee useful predictions.

The project includes SQL validation procedures for monitoring:

- Scheduled job execution.
- Source data freshness.
- Prediction volumes.
- Invalid probability estimates.
- Duplicate prediction records.
- Historical feature availability.

Predictive performance monitoring requires matching stored predictions with subsequently observed stockout outcomes.

Although the system preserves the timestamps and station identifiers necessary to support this analysis, a validated continuous outcome-monitoring workflow has not yet been established.

The classroom deployment also does not represent a completed four-week monitoring period.

These limitations distinguish initial operational success from demonstrated long-term predictive effectiveness.

## 5. Conclusion and Reflection

This project demonstrates the process of transforming a transportation-related machine learning problem into an operational prediction system.

The historical modeling results indicate that station availability, recent inventory changes, temporal characteristics, and geographic information contain useful information for identifying bicycle stockout risk.

The station-only logistic regression model achieved a historical ROC-AUC of approximately 0.969 and performed slightly better than the weather-enhanced alternative across several minority-class evaluation metrics.

However, the relatively low recall demonstrates that strong overall discrimination does not necessarily translate into effective detection of rare operational events.

One of the most important lessons from this project was that machine learning performance represents only one component of a production system.

Data availability, compute permissions, deployment infrastructure, feature consistency, monitoring, and reproducibility all influence whether a predictive model can provide practical value.

The classroom deployment highlighted this distinction directly. Although the original Python-based workflow encountered compute restrictions, an alternative SQL implementation enabled scheduled scoring and persistent prediction storage.

This adaptation demonstrated the importance of designing systems that can respond to infrastructure constraints while clearly documenting changes in implementation and validation status.

The project also demonstrated the importance of evaluating whether additional complexity is justified. Weather information introduced additional dependencies without improving historical model performance, supporting the selection of a simpler station-only approach.

Future work should focus on validating the SQL scoring implementation against the original fitted model, deploying the registered machine learning model within the classroom environment, improving minority-class recall, and establishing automated predictive performance monitoring.

Additional improvements could include probability calibration, threshold optimization, geographic performance analysis, model drift detection, and validated periodic retraining.

Completing the public HTML prediction page would further improve accessibility by allowing users to interact with current station-level risk information outside the Databricks environment.

Ultimately, the project provides a foundation for a predictive decision-support system that moves beyond describing current bicycle availability toward anticipating potential shortages.

While additional validation and infrastructure improvements are necessary, the successful initial classroom scoring workflow represents meaningful progress toward an operational machine learning application.

## References

1. Citi Bike. System Data. https://citibikenyc.com/system-data

2. MobilityData. General Bikeshare Feed Specification. https://gbfs.org/

3. Open-Meteo. Historical Forecast API. https://open-meteo.com/en/docs/historical-forecast-api

4. Databricks. Databricks Documentation. https://docs.databricks.com/

5. Apache Spark. Spark Documentation. https://spark.apache.org/docs/latest/

6. MLflow. MLflow Documentation. https://mlflow.org/docs/latest/

7. Mitchell, M., et al. (2019). Model Cards for Model Reporting. https://arxiv.org/abs/1810.03993

8. Gebru, T., et al. (2021). Datasheets for Datasets. https://arxiv.org/abs/1803.09010

9. Saito, T., & Rehmsmeier, M. (2015). The Precision-Recall Plot Is More Informative than the ROC Plot When Evaluating Binary Classifiers on Imbalanced Datasets. https://doi.org/10.1371/journal.pone.0118432

10. CUNY School of Professional Studies. Citi Bike Data Pipeline Course Repository. https://github.com/cuny-sps-datascience/citibike-data-pipeline

## Supporting Project Documentation

- [Model Card](MODEL_CARD.md)
- [Dataset Datasheet](DATASHEET.md)
- [Production Runbook](RUNBOOK.md)
- [Project README](readme.md)
