# Databricks notebook source
# MAGIC %md
# MAGIC # Initialize Team 6 class-workspace reporting
# MAGIC Creates the Team 6 outcome tables and reporting views from the class Unity Catalog forecast log. Historical Free Edition runs are not imported. Keep the hourly schedule paused until the instructor approves production monitoring.

# COMMAND ----------

import json
from datetime import datetime, timezone
from pathlib import Path

dbutils.widgets.text("job_id", "", "Hourly scoring job ID; blank looks it up by name")
dbutils.widgets.text("hourly_job_name", "DATA622 Team 6 hourly station demand", "Hourly scoring job name")
dbutils.widgets.text("workspace_id", "", "Databricks workspace ID")
dbutils.widgets.text("schedule_start_utc", "", "First active :10 UTC trigger; leave blank while schedule is paused")
release = json.loads(Path("release.json").read_text())
job_id = dbutils.widgets.get("job_id").strip()
workspace_id = dbutils.widgets.get("workspace_id").strip()
if not job_id:
    from databricks.sdk import WorkspaceClient

    job_name = dbutils.widgets.get("hourly_job_name").strip()
    matches = [job.job_id for job in WorkspaceClient().jobs.list(name=job_name)]
    if len(matches) != 1:
        raise ValueError(f"Expected one job named {job_name!r}, found {len(matches)}; set job_id instead.")
    job_id = str(matches[0])
if not job_id.isdigit() or not workspace_id.isdigit():
    raise ValueError("Set job_id and workspace_id to the class workspace's numeric IDs.")
schedule_start = dbutils.widgets.get("schedule_start_utc").strip()

if schedule_start:
    start = datetime.fromisoformat(schedule_start)
    if start.tzinfo is None or start.utcoffset() is None:
        raise ValueError("The first trigger must include a UTC offset.")
    start = start.astimezone(timezone.utc)
    if (start.minute, start.second, start.microsecond) != (10, 0, 0):
        raise ValueError("Use the first active hourly trigger at :10 UTC.")
    first_trigger_sql = f"TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}'"
else:
    # The schedule is paused, so no scheduled target hours are due yet.
    first_trigger_sql = "CAST(NULL AS TIMESTAMP)"

catalog, schema, table = release["predictions_table"].split(".")
if not all(name.replace("_", "").isalnum() for name in (catalog, schema, table)):
    raise ValueError("Expected a nonquoted qualified Unity Catalog table.")
namespace = f"{catalog}.{schema}"
forecasts = release["predictions_table"]
model = release["model_version"]
model_dir = release["model_dir"].rstrip("/")
station_bundle = f"{model_dir}/stations.parquet"
spark.conf.set("spark.sql.session.timeZone", "UTC")

if not model_dir.startswith("/Volumes/"):
    raise ValueError("The class model bundle must be stored in a Unity Catalog volume.")
station_count = spark.read.parquet(station_bundle).select("station_id").distinct().count()
if station_count != int(release["expected_station_count"]):
    raise ValueError("The pinned station bundle does not match the expected cohort size.")

# COMMAND ----------

def create_view(name, statement):
    spark.sql(f"CREATE OR REPLACE VIEW {namespace}.team6_station_{name} AS {statement}")


spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {namespace}.team6_station_verified_counts (
        station_id STRING NOT NULL, hour_utc TIMESTAMP NOT NULL, departures BIGINT
    ) USING DELTA
""")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {namespace}.team6_station_release_receipts (
        target_month STRING NOT NULL, label_available_at_utc TIMESTAMP NOT NULL
    ) USING DELTA
""")

create_view("job_history", f"""
    SELECT run_id, trigger_type, min(period_start_time) AS started_at_utc,
           max(period_end_time) AS last_recorded_at_utc,
           max_by(result_state, CASE WHEN result_state IS NULL THEN NULL ELSE period_end_time END) AS result_state,
           max_by(termination_code, CASE WHEN termination_code IS NULL THEN NULL ELSE period_end_time END) AS termination_code
    FROM system.lakeflow.job_run_timeline
    WHERE workspace_id = '{workspace_id}' AND job_id = '{job_id}'
    GROUP BY run_id, trigger_type
""")

create_view("hourly_operations", f"""
    WITH bounds AS (
        SELECT {first_trigger_sql} AS first_trigger,
               date_trunc('hour', current_timestamp() - INTERVAL 10 MINUTE) + INTERVAL 10 MINUTE AS last_trigger
    ), due AS (
        SELECT explode(CASE WHEN first_trigger IS NOT NULL AND last_trigger >= first_trigger
                       THEN sequence(first_trigger, last_trigger, INTERVAL 1 HOUR) ELSE array() END) AS trigger_time
        FROM bounds
    ), roster AS (
        SELECT sort_array(collect_set(CAST(station_id AS STRING))) AS expected_station_ids
        FROM parquet.`{station_bundle}`
    ), saved AS (
        SELECT target_hour_utc, sort_array(collect_set(station_id)) AS station_ids,
               max(issued_at_utc) AS last_issue_at_utc, count(DISTINCT station_id) AS timely_stations,
               count(DISTINCT CASE WHEN model_used = 'calendar' THEN station_id END) AS calendar_fallback_stations,
               count(DISTINCT CASE WHEN timestampdiff(SECOND, received_at_utc, issued_at_utc)
                                        BETWEEN 0 AND 10800 THEN station_id END) AS fresh_weather_stations,
               max(timestampdiff(SECOND, received_at_utc, issued_at_utc)) AS oldest_weather_at_issue_seconds
        FROM {forecasts}
        WHERE model_version = '{model}' AND lower(trigger_type) = 'periodic'
          AND issued_at_utc >= triggered_at_utc AND issued_at_utc < target_hour_utc
          AND target_hour_utc = date_trunc('hour', triggered_at_utc) + INTERVAL 1 HOUR
        GROUP BY target_hour_utc
    ), history AS (
        SELECT date_trunc('hour', started_at_utc) + INTERVAL 1 HOUR AS target_hour_utc,
               max_by(result_state, started_at_utc) AS latest_scheduler_result,
               count(*) AS recorded_runs,
               count_if(result_state IS NOT NULL AND result_state <> 'SUCCEEDED') AS unsuccessful_runs
        FROM {namespace}.team6_station_job_history
        WHERE trigger_type IN ('CRON', 'PERIODIC')
        GROUP BY 1
    )
    SELECT trigger_time AS expected_trigger_at_utc, due.target_hour_utc,
           size(expected_station_ids) AS expected_stations,
           coalesce(timely_stations, 0) AS timely_stations,
           array_except(expected_station_ids, coalesce(station_ids, array())) AS missing_station_ids,
           last_issue_at_utc, coalesce(fresh_weather_stations, 0) AS fresh_weather_stations,
           oldest_weather_at_issue_seconds, coalesce(calendar_fallback_stations, 0) AS calendar_fallback_stations,
           coalesce(recorded_runs, 0) AS recorded_runs, coalesce(unsuccessful_runs, 0) AS unsuccessful_runs,
           latest_scheduler_result,
           CASE WHEN timely_stations = size(expected_station_ids) THEN 'complete'
                WHEN current_timestamp() < due.target_hour_utc THEN 'awaiting_deadline'
                WHEN timely_stations > 0 THEN 'partial' ELSE 'missing' END AS coverage_status
    FROM (SELECT trigger_time, date_trunc('hour', trigger_time) + INTERVAL 1 HOUR AS target_hour_utc FROM due) due
    CROSS JOIN roster
    LEFT JOIN saved USING (target_hour_utc)
    LEFT JOIN history USING (target_hour_utc)
""")

# This view starts with class-workspace forecasts only. The old Free Edition
# smoke-test tables and Parquet exports are intentionally not referenced.
columns = ("station_id, target_hour_utc, issued_at_utc, model_name, model_version, requested_model, "
           "model_used, received_at_utc, predicted_departures")
create_view("forecast_history", f"""
    SELECT 'pinned_release' AS source, trigger_type, {columns}
    FROM {forecasts}
""")

create_view("forecast_outcomes", f"""
    WITH outcomes AS (
        SELECT station_id, hour_utc, max(departures) AS departures
        FROM {namespace}.team6_station_verified_counts
        GROUP BY station_id, hour_utc
        HAVING count(*) = 1 AND max(departures) >= 0
    ), receipts AS (
        SELECT target_month, max(label_available_at_utc) AS label_available_at_utc
        FROM {namespace}.team6_station_release_receipts GROUP BY target_month
    ), issues AS (
        SELECT station_id, target_hour_utc, issued_at_utc, model_version, trigger_type, predicted_departures,
               row_number() OVER (PARTITION BY station_id, target_hour_utc, model_version, trigger_type
                                  ORDER BY issued_at_utc) AS issue_rank
        FROM {forecasts}
        WHERE model_version = '{model}' AND issued_at_utc < target_hour_utc
    ), joined AS (
        SELECT issues.*, departures, label_available_at_utc,
               CASE WHEN target_hour_utc + INTERVAL 1 HOUR > current_timestamp() THEN 'pending_hour'
                    WHEN label_available_at_utc IS NULL OR label_available_at_utc >= current_timestamp()
                        THEN 'pending_release'
                    WHEN departures IS NULL THEN 'awaiting_validated_count' ELSE 'scored' END AS outcome_status
        FROM issues
        LEFT JOIN outcomes ON issues.station_id = outcomes.station_id AND target_hour_utc = hour_utc
        LEFT JOIN receipts ON date_format(from_utc_timestamp(target_hour_utc, 'America/New_York'), 'yyyy-MM') = target_month
        WHERE issue_rank = 1
    )
    SELECT station_id, target_hour_utc, issued_at_utc, model_version, trigger_type, predicted_departures,
           outcome_status, CASE WHEN outcome_status = 'scored' THEN departures END AS actual_departures,
           CASE WHEN outcome_status = 'scored' THEN abs(predicted_departures - departures) END AS absolute_error
    FROM joined
""")

create_view("daily_live_accuracy", f"""
    SELECT date(from_utc_timestamp(target_hour_utc, 'America/New_York')) AS target_date_ny,
           model_version, trigger_type, count(*) AS forecast_rows,
           count_if(outcome_status = 'pending_hour') AS pending_hour_rows,
           count_if(outcome_status = 'pending_release') AS pending_release_rows,
           count_if(outcome_status = 'awaiting_validated_count') AS awaiting_validated_rows,
           count(absolute_error) AS scored_rows, avg(absolute_error) AS mae_departures_per_hour
    FROM {namespace}.team6_station_forecast_outcomes
    GROUP BY 1, 2, 3
""")

for view in ("job_history", "hourly_operations", "forecast_history", "forecast_outcomes", "daily_live_accuracy"):
    print(f"Verified {namespace}.team6_station_{view}")
    display(spark.table(f"{namespace}.team6_station_{view}").limit(12))
