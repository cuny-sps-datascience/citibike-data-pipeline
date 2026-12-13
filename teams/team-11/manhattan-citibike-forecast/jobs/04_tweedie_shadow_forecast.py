# Databricks notebook source
# MAGIC %pip install xgboost==3.2.0

# COMMAND ----------

# MAGIC %run ../training/tweedie_scoring

# COMMAND ----------

import json
from pathlib import Path

from pyspark.sql import functions as F

dbutils.widgets.text("candidate_directory", "tweedie-databricks-benchmark-dec03")
dbutils.widgets.text("model_data", "/Volumes/workspace/manhattan_citibike/model_data")
candidate_id = dbutils.widgets.get("candidate_directory")
candidate = Path(dbutils.widgets.get("model_data")) / candidate_id
metadata = json.loads((candidate / "features.json").read_text())
spark.sql("SET TIME ZONE 'UTC'")

issued = "workspace.manhattan_citibike.station_hour_forecasts"
shadow = "workspace.manhattan_citibike.station_hour_forecast_shadows"
keys = ["forecast_origin_utc", "target_hour_utc", "station_code", "forecast_horizon"]
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {shadow} (
        forecast_origin_utc TIMESTAMP, target_hour_utc TIMESTAMP, station_code STRING,
        forecast_horizon INT, candidate_id STRING, issued_model_id STRING,
        weather_fetched_at_utc TIMESTAMP, forecast_temperature_f DOUBLE,
        forecast_precipitation_in DOUBLE, issued_rentals DOUBLE, candidate_raw_rentals DOUBLE,
        candidate_rentals DOUBLE, scored_at_utc TIMESTAMP
    ) USING DELTA
""")

# Revisit the last six hours so a delayed production run can still be compared.
recent = spark.table(issued).where(F.col("forecast_origin_utc") >= F.expr("current_timestamp() - INTERVAL 6 HOURS"))
completed = spark.table(shadow).where(F.col("candidate_id") == candidate_id).select(*keys)
pending = (recent.select(
    *keys, "weather_fetched_at_utc", "forecast_temperature_f", "forecast_precipitation_in",
    F.col("model_id").alias("issued_model_id"), F.col("predicted_rentals").alias("issued_rentals"),
).join(completed, keys, "left_anti").toPandas())

if pending.empty:
    dbutils.notebook.exit(json.dumps({"status": "no_pending_rows", "candidate": candidate_id}))
if pending[keys].isna().any().any() or pending.duplicated(keys).any():
    raise ValueError("Issued forecasts contain missing or duplicate shadow keys.")
if not np.isfinite(pending[["forecast_temperature_f", "forecast_precipitation_in", "issued_rentals"]]).all().all():
    raise ValueError("Issued forecasts contain non-finite weather or predictions.")

geography = pd.read_parquet(candidate / "geography.parquet")
rows = add_local_time(pending.merge(geography, on="station_code", how="left", validate="many_to_one"),
                      metadata["timezone"])
raw = score_bundle(candidate / "model.ubj", bundled_inputs(rows, metadata))
profiles = [("2026-05", "2026-06-04T15:24:19Z", read_level(candidate / "level-2026-05.parquet"))]
level, _, age = correction_inputs(rows, profiles, metadata["timezone"])
adjusted = decay_correction(raw, level, age, metadata["half_life_days"])
if not np.isfinite(adjusted).all() or (adjusted < 0).any():
    raise ValueError("Shadow model produced invalid adjusted forecasts.")

rows = pending.assign(candidate_id=candidate_id, candidate_raw_rentals=raw,
                      candidate_rentals=adjusted, scored_at_utc=pd.Timestamp.now(tz="UTC"))
spark.createDataFrame(rows).createOrReplaceTempView("new_tweedie_shadow_forecasts")
match = " AND ".join(f"saved.{key} = new.{key}" for key in [*keys, "candidate_id"])
spark.sql(f"""
    MERGE INTO {shadow} AS saved
    USING new_tweedie_shadow_forecasts AS new ON {match}
    WHEN NOT MATCHED THEN INSERT *
""")
summary = {
    "status": "scored", "candidate": candidate_id, "rows": len(rows),
    "origins": int(rows["forecast_origin_utc"].nunique()),
    "latest_origin": str(rows["forecast_origin_utc"].max()),
    "horizons": {int(h): int(n) for h, n in rows.groupby("forecast_horizon").size().items()},
    "unknown_station_rows": int((~rows["station_code"].isin(metadata["station_categories"])).sum()),
    "output_table": shadow,
}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
