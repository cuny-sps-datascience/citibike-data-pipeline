# Production Runbook: Citi Bike Stockout Prediction

## 1. System Overview

- **Project:** Citi Bike Stockout Prediction
- **Course:** DATA 622
- **Team:** Team 7
- **Last Updated:** December 18, 2026
- **Production Environment:** Databricks Classroom Workspace
- **Production Schema:** `citibike_project.team_7`
- **Prediction Horizon:** 30 minutes
- **Scoring Frequency:** Every 30 minutes
- **Primary Objective:** Predict bicycle stockout onset at operational Citi Bike stations.

The production system generates station-level bicycle stockout risk estimates using current bicycle availability, recent changes in inventory, station characteristics, geographic information, and temporal patterns.

The original implementation was developed using Databricks Free Edition and MLflow. Following migration to the classroom workspace, a SQL-based scoring implementation was deployed to accommodate the available computing resources.

## 2. Production Architecture

The production pipeline consists of the following components:

1. Shared classroom Citi Bike data collection infrastructure.
2. Silver station status and station information tables.
3. SQL-based feature engineering.
4. Station-level stockout probability calculation.
5. Persistent prediction storage.
6. Automated scoring every 30 minutes.
7. Prediction monitoring and validation.
8. HTML-based prediction reporting.

### Data Flow

    Citi Bike GBFS Feed
            |
            v
    Shared Classroom Data Collection
            |
            v
    Silver Station Status + Station Information
            |
            v
    Team 7 Live Feature Engineering View
            |
            v
    SQL Stockout Probability Function
            |
            v
    Team 7 Live Predictions Table
            |
            +------------------------+
            |                        |
            v                        v
    Production Monitoring       HTML Publishing
                                (Pending Execution)

The production system relies on shared classroom station observations rather than independently collecting duplicate live station data.

## 3. Repository Structure

The project is maintained in the course GitHub repository:

https://github.com/cuny-sps-datascience/citibike-data-pipeline

Team 7 project files are located under:

`teams/team-7/`

### Project Components

| Component | Purpose |
|---|---|
| `01-team7-weather-ingestion` | Collects weather information for experimental model development. |
| `02-team7-historical-weather` | Processes historical weather observations and supports station-weather integration. |
| `03-team7-model-training` | Develops and evaluates machine learning models. |
| `04-team7-live-predictions` | Original Python-based live model scoring implementation. |
| `04-team7-live-predictions-sql` | Classroom SQL-based live scoring implementation prepared in the workspace. |
| `05-team7-publish-page` | Generates an HTML representation of current predictions and supports class bucket publication. |
| `readme.md` | Project overview and implementation summary. |
| `MODEL_CARD.md` | Model documentation and performance characteristics. |
| `DATASHEET.md` | Dataset documentation and provenance. |
| `RUNBOOK.md` | Production operation and troubleshooting instructions. |
| `WHITEPAPER.md` | Technical project report and reflection. |

The SQL implementation was developed within the classroom workspace. Workspace changes and GitHub repository changes must be synchronized separately.

The original weather notebooks are retained for reproducibility and experimental analysis. They are not required for the active classroom scoring job.

## 4. Production Environment and Dependencies

### Required Resources

| Resource | Configuration |
|---|---|
| Platform | Databricks Classroom Workspace |
| Catalog | `citibike_project` |
| Shared source schema | `citibike_project.citibike` |
| Team output schema | `citibike_project.team_7` |
| Active scoring compute | Serverless Starter SQL Warehouse |
| Warehouse size observed during deployment | 2X-Small |
| Scheduling mechanism | Databricks Jobs and Pipelines |
| Version control | GitHub |
| Timestamp standard | UTC |
| Local reporting time zone | America/New_York |

### Compute Limitations

During classroom deployment, Python notebook execution encountered workspace compute restrictions.

The workspace indicated that classic compute was unavailable. Consequently, the production scoring workflow was adapted to execute through the available Serverless SQL Warehouse.

This approach allowed the project to continue generating and storing predictions without requiring unavailable Python notebook compute.

The SQL implementation is identified separately from the original MLflow model to avoid incorrectly representing the two implementations as identical.

## 5. Source Data and Production Objects

### Shared Input Tables

| Table | Purpose |
|---|---|
| `citibike_project.citibike.silver_station_status` | Current and historical station availability observations. |
| `citibike_project.citibike.silver_station_info` | Station names, capacity, and geographic coordinates. |
| `citibike_project.citibike.gold_station_predictors` | Historical engineered predictors for model development. |
| `citibike_project.citibike.gold_station_targets` | Historical stockout prediction targets. |

### Team 7 Production Objects

| Object | Type | Purpose |
|---|---|---|
| `citibike_project.team_7.team7_live_features` | SQL View | Generates current station-level predictors. |
| `citibike_project.team_7.team7_stockout_probability` | SQL Function | Calculates station-level stockout risk estimates. |
| `citibike_project.team_7.team7_live_predictions_sql` | Table | Stores production predictions across observation cycles. |

All active Team 7 SQL production objects are maintained within the assigned classroom schema.

The Python notebook configuration uses a schema parameter to support deployment across environments. The active SQL implementation explicitly references the classroom schema.

## 6. Scheduled Production Jobs

### Active Classroom Job

| Configuration | Value |
|---|---|
| Job Name | `Team7_SQL_Live_Predictions` |
| Job ID | `421137366503164` |
| Trigger | Scheduled |
| Frequency | Every 30 minutes |
| Compute | Serverless Starter Warehouse |
| Execution Type | SQL Query |
| Prediction Horizon | 30 minutes |
| Output Table | `citibike_project.team_7.team7_live_predictions_sql` |

The scheduled job reads current station features, calculates stockout risk estimates, and inserts new predictions into the production table.

The job is configured to execute twice per hour.

A successful execution does not necessarily insert new predictions. If the upstream station observations have not changed, the duplicate prevention logic may correctly result in zero inserted records.

### Original Free Edition Pipeline

The original implementation used the following scheduled job:

`Team7_Live_Stockout_Pipeline`

Its workflow consisted of:

1. Live station polling.
2. Python-based model scoring.
3. Prediction storage.

The original scoring frequency was every five minutes.

Following instructor feedback, the classroom implementation was configured to execute every 30 minutes.

The classroom SQL job is the primary production workflow described in this runbook.

### Model Retraining

Historical model training is performed through the model training notebook.

Automated periodic retraining was investigated during development but has not been validated as an active classroom production workflow.

Model retraining should therefore be treated as a manual maintenance procedure until appropriate compute resources and scheduling configurations are available.

## 7. Feature Engineering Process

The `team7_live_features` view derives current predictors from the shared classroom silver tables.

The feature engineering process performs the following operations:

1. Identifies the latest available station observation timestamp.
2. Retrieves up to 45 minutes of recent station observations.
3. Calculates elapsed time between observations.
4. Identifies unacceptable gaps in historical observations.
5. Constructs rolling 30-minute historical availability features.
6. Selects the most recent observation for each station.
7. Matches station information using station identifiers and historical timestamps.
8. Filters for operational stations with bicycles currently available.
9. Calculates temporal, geographic, capacity, and availability predictors.

The production scoring implementation uses the following predictors:

- `num_bikes_available`
- `bike_available_fraction`
- `bike_change_30min_per_minute_fraction`
- `log_capacity`
- `weekend`
- `hour_sin_1`
- `hour_cos_1`
- `hour_sin_2`
- `hour_cos_2`
- `geographic_cell`

Weather variables are excluded from the active production scoring workflow.

## 8. Prediction Generation and Storage

The production SQL query invokes the following function:

`citibike_project.team_7.team7_stockout_probability`

The resulting stockout risk estimate is stored in:

`citibike_project.team_7.team7_live_predictions_sql`

Each prediction includes:

| Field | Description |
|---|---|
| `station_id` | Unique station identifier. |
| `station_name` | Station name. |
| `fetched_at` | Timestamp of the source station observation. |
| `lat` | Station latitude. |
| `lon` | Station longitude. |
| `num_bikes_available` | Current bicycle availability. |
| `p_bike_stockout` | Estimated stockout probability. |
| `prediction_at` | Timestamp when scoring occurred. |
| `horizon_minutes` | Prediction horizon of 30 minutes. |
| `model_version` | Scoring implementation identifier. |
| `history_available` | Indicates whether the historical availability change feature was available. |

### Duplicate Prevention

The production scoring query uses a SQL MERGE operation.

The matching condition combines:

- `station_id`
- `fetched_at`

New records are inserted only when a matching station observation does not already exist in the prediction table.

This design allows scheduled jobs to execute repeatedly without unnecessarily duplicating previously scored observations.

Existing predictions are not overwritten during routine scoring.

## 9. Model Management and Performance Storage

### Original Machine Learning Models

Two logistic regression models were developed during the original implementation:

1. A station-only baseline model.
2. A station-and-weather enhanced model.

The original models were registered using MLflow in Databricks Free Edition.

| Registered Model | Version | Alias |
|---|---:|---|
| `workspace.default.team7_bike_stockout_baseline` | 1 | champion |
| `workspace.default.team7_bike_stockout_weather` | 1 | challenger |

The station-only model was selected as the preferred machine learning approach because weather information did not improve the evaluated predictive performance.

### Historical Model Performance

| Metric | Station-Only Model | Weather-Enhanced Model |
|---|---:|---:|
| Accuracy | 0.984 | 0.984 |
| ROC-AUC | 0.969 | 0.969 |
| Precision-Recall AUC | 0.377 | 0.372 |
| Precision | 0.606 | 0.570 |
| Recall | 0.117 | 0.102 |
| F1 Score | 0.196 | 0.173 |
| Log Loss | 0.044 | 0.044 |

These metrics were obtained during historical model evaluation and were recorded through MLflow.

They are not measurements of the classroom SQL fallback implementation's predictive accuracy.

### Classroom Scoring Implementation

The active classroom prediction records use the following model version identifier:

`sql_fallback`

The SQL scoring function is stored in the Team 7 classroom schema.

Numerical equivalence between the original fitted MLflow model and the SQL fallback has not been established through a documented parity test.

The SQL implementation therefore requires independent predictive validation before historical MLflow performance metrics can be attributed to it.

## 10. Production Monitoring

Production monitoring is performed using Databricks Jobs and Pipelines, SQL query results, and the persistent prediction table.

### 10.1 Verify Scheduled Job Execution

1. Open the classroom Databricks workspace.
2. Navigate to Jobs and Pipelines.
3. Select `Team7_SQL_Live_Predictions`.
4. Open the Runs section.
5. Review recent execution statuses.
6. Inspect failed executions and query outputs when necessary.

Expected execution status: `Succeeded`.

### 10.2 Verify Prediction Generation

Execute the following query in the SQL Editor:

```sql
SELECT
    fetched_at,
    COUNT(*) AS predictions,
    COUNT(DISTINCT station_id) AS unique_stations,
    MAX(prediction_at) AS scored_at
FROM citibike_project.team_7.team7_live_predictions_sql
GROUP BY fetched_at
ORDER BY fetched_at DESC;
```

Expected results include multiple observation cycles as new source data becomes available.

### 10.3 Validate Prediction Probabilities

```sql
SELECT
    COUNT(*) AS total_predictions,
    SUM(
        CASE
            WHEN p_bike_stockout IS NULL
              OR p_bike_stockout NOT BETWEEN 0 AND 1
            THEN 1 ELSE 0
        END
    ) AS invalid_predictions
FROM citibike_project.team_7.team7_live_predictions_sql;
```

Expected result: zero invalid prediction probabilities.

### 10.4 Monitor Historical Feature Availability

```sql
SELECT
    fetched_at,
    COUNT(*) AS total_predictions,
    SUM(
        CASE WHEN history_available
        THEN 1 ELSE 0 END
    ) AS stations_with_history,
    ROUND(
        100.0 * AVG(
            CASE WHEN history_available
            THEN 1.0 ELSE 0.0 END
        ), 2
    ) AS history_available_pct
FROM citibike_project.team_7.team7_live_predictions_sql
GROUP BY fetched_at
ORDER BY fetched_at DESC;
```

A declining percentage of stations with usable historical information may indicate upstream reporting interruptions, missing observations, or changes in data collection frequency.

### 10.5 Monitor Upstream Data Freshness

```sql
SELECT
    MAX(fetched_at) AS latest_observation,
    CURRENT_TIMESTAMP() AS checked_at,
    TIMESTAMPDIFF(
        MINUTE,
        MAX(fetched_at),
        CURRENT_TIMESTAMP()
    ) AS data_age_minutes
FROM citibike_project.citibike.silver_station_status;
```

Source data freshness should be reviewed regularly.

A successful scoring job may still produce outdated predictions if the shared upstream station data has not been refreshed.

### 10.6 Check for Duplicate Predictions

```sql
SELECT
    station_id,
    fetched_at,
    COUNT(*) AS duplicate_count
FROM citibike_project.team_7.team7_live_predictions_sql
GROUP BY station_id, fetched_at
HAVING COUNT(*) > 1;
```

Expected result: no rows returned.

## 11. Confirmed Production Deployment Results

The classroom SQL production workflow was successfully scheduled and executed on December 18, 2026.

### Observed Scheduled Execution

| Measure | Observed Result |
|---|---|
| Job Status | Succeeded |
| Launch Method | Scheduler |
| Observed Execution Time | Approximately 22 seconds |
| Compute | Serverless Starter Warehouse |
| Configured Frequency | Every 30 minutes |

### Confirmed Prediction Cycles

| Observation Cycle | Predictions | Unique Stations |
|---|---:|---:|
| Initial cycle | 2,283 | 2,283 |
| Subsequent cycle | 2,286 | 2,286 |
| Total predictions | 4,569 | — |

The initial prediction validation identified zero invalid probabilities.

The subsequent prediction cycle demonstrated that the system could generate additional predictions when newer station observations became available.

These results establish initial operational functionality, including scheduled execution, prediction generation, and persistent storage.

They do not establish long-term reliability or predictive accuracy against observed stockout outcomes.

## 12. Logs and Operational Records

| Record Type | Storage Location |
|---|---|
| Scheduled execution history | Databricks Jobs and Pipelines |
| SQL execution results | Databricks SQL Query History |
| Job failures and execution details | Individual Databricks job runs |
| Production predictions | `citibike_project.team_7.team7_live_predictions_sql` |
| Current engineered features | `citibike_project.team_7.team7_live_features` |
| Original fitted models | Databricks Free Edition MLflow Model Registry |
| Historical evaluation metrics | Original MLflow experiment runs |
| Source code and documentation | Course GitHub repository |
| Intended public prediction page | Class AWS S3 bucket |

Production predictive performance monitoring against actual stockout outcomes remains an area for further implementation and validation.

## 13. HTML Prediction Publishing

The project includes an HTML publishing notebook:

`05-team7-publish-page`

The intended purpose of this notebook is to generate a human-readable web page containing current station-level stockout predictions.

The intended publication location is:

`contributions/team-7/public/index.html`

The publishing component is designed to provide information such as:

- Latest prediction timestamp.
- Number of stations scored.
- Current bicycle availability.
- Estimated bicycle stockout risk.
- Highest-risk stations.
- Geographic station information.

### Publication Status

The HTML publishing code was prepared but not executed successfully in the classroom workspace.

The following restrictions were identified:

- Python notebook compute was unavailable.
- Access to the `citibike-export` secret scope was denied when attempting to list available secrets.
- No accessible external storage locations were returned.
- No Team 7 storage volume was identified during the access checks.

Publication to the class bucket therefore remains pending appropriate compute and storage permissions.

The HTML publishing notebook should be executed only after the necessary permissions and supported compute resources have been confirmed.

AWS credentials must not be hardcoded into notebooks or committed to GitHub.

## 14. Troubleshooting Guide

### Issue 1: Scheduled Job Fails

**Possible causes:**

- SQL Warehouse unavailable.
- Changes to source table structure.
- Missing production objects.
- Insufficient permissions.
- SQL execution errors.

**Resolution:**

1. Open the failed job run.
2. Review the error message and query output.
3. Confirm the SQL Warehouse is available.
4. Verify that the required source tables and Team 7 production objects exist.
5. Correct the underlying issue.
6. Manually rerun the job and verify the output.

### Issue 2: Job Succeeds but Inserts Zero Rows

**Possible causes:**

- The latest station observations were already scored.
- No new upstream observations are available.
- No stations satisfy the current eligibility requirements.

**Resolution:**

Compare the latest source observation timestamp with the latest timestamp stored in the prediction table.

If the timestamps match and the observations have already been scored, zero inserted rows may be expected behavior.

Do not remove duplicate prevention logic solely to force additional prediction records.

### Issue 3: Historical Features Are Missing

**Possible causes:**

- Insufficient recent station observations.
- Observation gaps exceeding the accepted limit.
- Missing station capacity.
- Invalid station availability records.

**Resolution:**

Review upstream observation frequency and calculate the percentage of stations with usable history.

Investigate whether the issue affects individual stations or the entire network.

Do not replace missing historical information with zero without validating the effect on scoring behavior.

### Issue 4: Invalid Prediction Probabilities

**Possible causes:**

- Unexpected feature values.
- Missing-value handling errors.
- Changes to the SQL scoring function.
- Numerical calculation issues.

**Resolution:**

1. Identify the affected prediction records.
2. Inspect the corresponding feature values.
3. Review the stockout probability function.
4. Correct and test the scoring logic before resuming normal production execution.

If invalid predictions are widespread, pause the scheduled job until the issue has been resolved.

### Issue 5: Python Notebook Cannot Execute

**Possible cause:**

The classroom workspace does not provide the compute resources required by the notebook.

**Resolution:**

Continue using the validated SQL scoring workflow for routine prediction generation.

Contact the workspace administrator or course instructor regarding supported Python compute options.

Do not assume that SQL Warehouse access automatically provides Python notebook execution capabilities.

### Issue 6: HTML Publishing Fails

**Possible causes:**

- Unavailable Python compute.
- Insufficient secret scope permissions.
- Missing AWS credentials.
- Insufficient S3 write permissions.
- Incorrect bucket configuration.

**Resolution:**

Request appropriate access from the course instructor or workspace administrator.

Confirm the authorized bucket, publication prefix, and credential configuration before executing the publishing notebook.

After execution, verify that the expected HTML object exists and is accessible through the intended class publication mechanism.

## 15. Maintenance and Recovery Procedures

### Manual Job Execution

To manually execute the production scoring workflow:

1. Open Jobs and Pipelines.
2. Select `Team7_SQL_Live_Predictions`.
3. Select Run Now.
4. Wait for the execution to complete.
5. Confirm that the execution succeeded.
6. Validate the prediction table using the monitoring queries.

### Pause Production Scoring

The scheduled job should be paused when:

- Invalid predictions are repeatedly generated.
- Source data structures change unexpectedly.
- Scoring logic requires significant modification.
- Upstream data is confirmed to be unreliable.

Pausing the job preserves previously stored predictions while preventing additional potentially incorrect records.

### Recovery and Rollback

Source code changes should be maintained through GitHub version control.

If a scoring change introduces an error:

1. Pause the scheduled job.
2. Identify the last known working scoring implementation.
3. Restore the previous validated SQL logic.
4. Test the restored implementation.
5. Verify prediction probabilities and duplicate prevention.
6. Resume scheduled execution.

Historical prediction records should not be deleted without investigating the cause of the problem and determining the appropriate recovery procedure.

## 16. Recommended Monitoring Schedule

| Monitoring Activity | Recommended Frequency |
|---|---|
| Automated prediction generation | Every 30 minutes |
| Scheduled job status review | Daily |
| Source data freshness review | Daily |
| Invalid probability checks | Daily |
| Duplicate prediction checks | Daily |
| Historical feature availability review | Daily |
| Predictive performance evaluation | Weekly, once outcome matching is available |
| Model drift assessment | Weekly or monthly |
| Model retraining review | Monthly or when performance deteriorates |
| Documentation updates | After significant system changes |

These monitoring frequencies are recommended operational practices. Except for the configured 30-minute scoring schedule, they should not be interpreted as independently automated production jobs.

## 17. Operational Limitations and Future Improvements

The current production implementation demonstrates successful scheduled scoring and persistent prediction storage.

Several areas remain available for improvement:

- Enable supported Python notebook compute in the classroom workspace.
- Deploy and validate the fitted MLflow model within the classroom schema.
- Verify numerical parity between Python and SQL scoring implementations.
- Automate matching predictions with observed future stockout outcomes.
- Implement ongoing production accuracy monitoring.
- Evaluate geographic and temporal differences in predictive performance.
- Establish a validated periodic retraining workflow.
- Parameterize the active SQL deployment where supported.
- Complete HTML publication to the class bucket.
- Synchronize classroom workspace changes with the course GitHub repository.
- Collect a longer production monitoring history.

The current deployment does not establish a completed four-week classroom monitoring period.

These limitations are documented to distinguish verified production functionality from planned enhancements.

## 18. Conclusion

The Team 7 Citi Bike Stockout Prediction system demonstrates the transition from historical machine learning experimentation to an operational prediction pipeline.

The classroom deployment uses shared station data, SQL-based feature engineering, persistent prediction storage, and automated scoring every 30 minutes.

Initial deployment results confirmed successful scheduled execution and the generation of 4,569 predictions across two distinct observation cycles.

Although classroom compute and storage permissions limited the deployment of certain Python-based components, the SQL implementation provided a functional alternative for continuing production scoring.

Future work should prioritize predictive outcome validation, model equivalence testing, automated monitoring, and completion of the public HTML reporting component.

## 19. References

1. Databricks Documentation. https://docs.databricks.com/

2. MLflow Documentation. https://mlflow.org/docs/latest/

3. Apache Spark Documentation. https://spark.apache.org/docs/latest/

4. Citi Bike System Data. https://citibikenyc.com/system-data

5. CUNY School of Professional Studies. Citi Bike Data Pipeline Course Repository. https://github.com/cuny-sps-datascience/citibike-data-pipeline
