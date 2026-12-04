# Databricks notebook source
# MAGIC %md
# MAGIC # Team 6 production grading demo
# MAGIC Open the [live app](https://team6-station-demand-7474644096185196.aws.databricksapps.com) and select Fulton St & William St.
# MAGIC The app's interactive forecast and the scheduled forecast use the same pinned release and each has its own issue time.

# COMMAND ----------

import json
from pathlib import Path

release = json.loads(Path("release.json").read_text())
namespace = release["predictions_table"].rsplit(".", 1)[0]
print(f"PINNED_MODEL={release['model_version']}")
print(f"BUNDLE={release['model_dir']}")

# COMMAND ----------

display(spark.sql(f"""
    SELECT station_id, issued_at_utc, target_hour_utc, model_version, received_at_utc,
           model_used, predicted_departures, job_run_id, trigger_type
    FROM {release["predictions_table"]}
    WHERE station_id = '5137.11'
    ORDER BY issued_at_utc DESC LIMIT 5
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT * FROM {namespace}.team6_station_hourly_operations ORDER BY target_hour_utc DESC LIMIT 24
"""))
display(spark.sql(f"""
    SELECT count(*) AS past_deadline_hours, sum(expected_stations) AS expected_station_forecasts,
           sum(timely_stations) AS timely_station_forecasts,
           try_divide(sum(timely_stations), sum(expected_stations)) AS timely_forecast_rate
    FROM {namespace}.team6_station_hourly_operations WHERE target_hour_utc <= current_timestamp()
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT * FROM {namespace}.team6_station_daily_live_accuracy ORDER BY target_date_ny DESC LIMIT 20
"""))
display(spark.sql(f"""
    SELECT source, date(from_utc_timestamp(target_hour_utc, 'America/New_York')) AS target_date_ny,
           count(*) AS forecast_rows, count(DISTINCT target_hour_utc) AS target_hours,
           count(DISTINCT issued_at_utc) AS issues
    FROM {namespace}.team6_station_forecast_history GROUP BY 1, 2 ORDER BY 2, 1
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Historical September holdout
# MAGIC This comparison uses the same archived station-hour keys for each model.

# COMMAND ----------

manifest = json.loads((Path(release["model_dir"]).parent / "manifest.json").read_text())
metrics = ["model", "rows", "mae", "rmse", "poisson_log_loss", "weighted_poisson_log_loss"]
display(spark.createDataFrame(
    [tuple(row[field] for field in metrics) for row in manifest["metrics"]],
    "model STRING, matched_rows INT, mae DOUBLE, rmse DOUBLE, poisson_log_loss DOUBLE, weighted_poisson_log_loss DOUBLE",
))
