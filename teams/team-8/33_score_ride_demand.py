# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# 33. Score ride demand for a location already scored by the dock model (30_score_location).
#
# In a job, set request_id = {{tasks.score_location.values.request_id}}, where score_location is the upstream task name. For manual testing, copy the request_id printed by 30_score_location.
#
# The new station's capacity is the dock model's suggested docks (pred_docks), so ride demand is
# predicted for the station we would actually build.
#
# Writes ({schema}, production only): gold_candidate_ride_demand
# (one row per request_id + ride model version; re-scoring updates the same row)

# COMMAND ----------

import json, os, sys
import pandas as pd
from pyspark.sql import functions as F

sys.path.append(os.getcwd())
from knn_demand import KNNDemand, site_features

dbutils.widgets.text("request_id", "")
dbutils.widgets.dropdown("force", "false", ["false", "true"])
dbutils.widgets.dropdown("run_mode", "dev", ["dev", "production"])
dbutils.widgets.text("schema", "workspace.team_8")

# COMMAND ----------

REQUEST_ID = dbutils.widgets.get("request_id").strip()
FORCE = dbutils.widgets.get("force") == "true"
SCHEMA = dbutils.widgets.get("schema")
WRITE_TABLES = dbutils.widgets.get("run_mode") == "production"
VOLUME_DIR = f"/Volumes/{SCHEMA.replace('.', '/')}/ride_demand"
PRED_TABLE = f"{SCHEMA}.gold_candidate_ride_demand"
if not REQUEST_ID:
    raise ValueError("Pass the request_id from 30_score_location. Run 30 in production mode first.")
print("request_id:", REQUEST_ID, "| Write tables:", WRITE_TABLES)

# COMMAND ----------

# Load the saved settings from 22_model_ride_demand and the candidate saved by 30_score_location
params = json.load(open(f"{VOLUME_DIR}/model_params.json"))
MODEL_VERSION = params.get("model_version", "unversioned")

candidates = (spark.table(f"{SCHEMA}.gold_candidate_predictions")
              .filter(F.col("request_id") == F.lit(REQUEST_ID)).toPandas())
if len(candidates) != 1:
    raise ValueError(f"Expected one saved candidate for {REQUEST_ID}; found {len(candidates)}.")
candidate = candidates.iloc[0]

key_filter = ((F.col("request_id") == F.lit(REQUEST_ID)) &
              (F.col("ride_model_version") == F.lit(MODEL_VERSION)))
already_scored = (spark.catalog.tableExists(PRED_TABLE) and
                  spark.table(PRED_TABLE).filter(key_filter).limit(1).count() > 0)
print("Ride demand model:", MODEL_VERSION, "| already scored:", already_scored)

# COMMAND ----------

if already_scored and not FORCE:
    row = spark.table(PRED_TABLE).filter(key_filter).toPandas()
    if len(row) != 1:
        raise ValueError("Duplicate cached rows for this request and ride model version.")
    print("Using saved result. Set force = true to re-score.")
else:
    ctx = spark.table(f"{SCHEMA}.gold_ride_station_context").toPandas()
    sub = spark.table(f"{SCHEMA}.ref_subway_entrances").toPandas()
    lat, lon = float(candidate["lat"]), float(candidate["lon"])
    capacity = int(candidate["pred_docks"])         

    model = KNNDemand(params["k"], params["weights"]).fit(ctx, ctx["target"])
    site = site_features(lat, lon, capacity, ctx, sub["lat"], sub["lon"])
    pred = model.predict(site).iloc[0]
    f_lo, f_hi = params["interval"]                 

    row = pd.DataFrame({
        "request_id": [REQUEST_ID], "site_name": [str(candidate.get("site_name", ""))],
        "lat": [lat], "lon": [lon], "capacity_used": [capacity],
        "pred_monthly_trips": [round(pred["pred"], 1)],
        "pred_low": [round(pred["pred"] * f_lo, 1)], "pred_high": [round(pred["pred"] * f_hi, 1)],
        "pred_first_year_trips": [round(pred["pred"] * 12)],
        "dock_model_version": [str(candidate["model_version"])],
        "ride_model_version": [MODEL_VERSION],
        "scored_at": [pd.Timestamp.now(tz="UTC").tz_localize(None)]})
display(row)
print("Trips are per month at an average citywide month (seasons and growth removed).")

# COMMAND ----------

# Save (production only) and pass the request_id on
if WRITE_TABLES and not (already_scored and not FORCE):
    new_row = spark.createDataFrame(row)
    if not spark.catalog.tableExists(PRED_TABLE):
        new_row.write.format("delta").saveAsTable(PRED_TABLE)
    else:
        new_row.createOrReplaceTempView("new_ride_prediction")
        spark.sql(f"""
            MERGE INTO {PRED_TABLE} AS t
            USING new_ride_prediction AS s
            ON t.request_id = s.request_id AND t.ride_model_version = s.ride_model_version
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *""")
    print("Wrote", REQUEST_ID, "and", MODEL_VERSION, "to", PRED_TABLE)
elif not WRITE_TABLES:
    print("Dev mode: nothing written. Set run_mode = production to save.")

try:
    dbutils.jobs.taskValues.set(key="request_id", value=REQUEST_ID)
    dbutils.jobs.taskValues.set(key="ride_model_version", value=MODEL_VERSION)
except Exception:
    print("Task values unavailable in this session; request_id is printed above.")
dbutils.notebook.exit(REQUEST_ID)