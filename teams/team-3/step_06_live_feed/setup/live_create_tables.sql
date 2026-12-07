-- Live feed tables for one run label: the five step 7 tables plus two for the extra methods.
-- Replace `example_label` with the run label (`live_v1` for the live feed, `dev_...` for a development test) before running.
-- readings_v2, interval_runs_v2, scores_v2, selections_v2 and outcomes_v2 have the same columns as step 7a.
-- method_scores_v1: Risk Scores from logistic regression, birth-death and the two candidate boosting models (one row per station, outcome and method).
-- neighbor_readings_v1: bike and dock counts at stations within 500 m of a cohort station (inputs for the nearby-station model).
CREATE SCHEMA workspace.citibike_team3_example_label;

CREATE TABLE workspace.citibike_team3_example_label.readings_v2 (
    interval_id STRING NOT NULL, fetched_at TIMESTAMP NOT NULL, station_id STRING NOT NULL, fetch_index INT,
        available_at TIMESTAMP, station_reported_at TIMESTAMP, status_last_updated TIMESTAMP, num_bikes_available INT,
        num_docks_available INT, capacity INT, is_installed BOOLEAN, is_renting BOOLEAN, is_returning BOOLEAN,
        run_label STRING, task_run_id STRING, written_at TIMESTAMP
) USING DELTA;

CREATE TABLE workspace.citibike_team3_example_label.interval_runs_v2 (
    run_label STRING NOT NULL, interval_id STRING NOT NULL, status STRING NOT NULL, task_run_id STRING,
        job_run_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP, start_delay_seconds DOUBLE, fetches INT, details STRING
) USING DELTA;

CREATE TABLE workspace.citibike_team3_example_label.scores_v2 (
    interval_id STRING NOT NULL, variant STRING NOT NULL, station_id STRING NOT NULL, outcome STRING NOT NULL,
        run_label STRING, reading_fetched_at TIMESTAMP, decision_at TIMESTAMP, target_at TIMESTAMP, current_count INT, capacity INT,
        usable_now BOOLEAN, warm BOOLEAN, eligible BOOLEAN, ineligible_reason STRING, risk_score DOUBLE, model_name STRING,
        model_version STRING, bike_model_version STRING, dock_model_version STRING, acs_table STRING, acs_version BIGINT,
        acs_sha256 STRING, cohort_sha256 STRING, code_version STRING, scored_at TIMESTAMP
) USING DELTA;

CREATE TABLE workspace.citibike_team3_example_label.selections_v2 (
    interval_id STRING NOT NULL, variant STRING NOT NULL, outcome STRING NOT NULL, method STRING NOT NULL,
        station_id STRING NOT NULL, rank INT, risk_score DOUBLE, current_count INT, model_version STRING, run_label STRING,
        selected_at TIMESTAMP
) USING DELTA;

CREATE TABLE workspace.citibike_team3_example_label.outcomes_v2 (
    interval_id STRING NOT NULL, variant STRING NOT NULL, station_id STRING NOT NULL, outcome STRING NOT NULL,
        target_at TIMESTAMP, status STRING NOT NULL, label INT, matched_fetched_at TIMESTAMP, matched_count INT,
        run_label STRING, evaluated_at TIMESTAMP
) USING DELTA;

CREATE TABLE workspace.citibike_team3_example_label.method_scores_v1 (
    interval_id STRING NOT NULL, station_id STRING NOT NULL, outcome STRING NOT NULL, method STRING NOT NULL,
        risk_score DOUBLE, run_label STRING, model_version STRING
) USING DELTA;

CREATE TABLE workspace.citibike_team3_example_label.neighbor_readings_v1 (
    interval_id STRING NOT NULL, fetched_at TIMESTAMP NOT NULL, station_id STRING NOT NULL, num_bikes_available INT,
        num_docks_available INT, run_label STRING
) USING DELTA;
