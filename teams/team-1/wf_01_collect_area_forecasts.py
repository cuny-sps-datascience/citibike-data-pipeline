# Databricks notebook source
# MAGIC %md
# MAGIC # wf_01 · Collect area weather forecasts (Open-Meteo)
# MAGIC Schedule as a job **every hour**. Each run:
# MAGIC
# MAGIC 1. Reads the latest station coordinates (`live_station_info` from `01_live_collector`).
# MAGIC 2. Groups stations into areas on a `WEATHER_GRID_DEG` grid (about 2 km) and saves the station → area mapping.
# MAGIC 3. Downloads a 24-hour hourly forecast for every area and **appends** it to `WEATHER_FORECAST_TABLE`,
# MAGIC    stamped with the time it was retrieved. `citibike_lib.add_forecast_features()` later uses only snapshots
# MAGIC    retrieved at or before each prediction time.
# MAGIC
# MAGIC Source: Open-Meteo Forecast API, free for non-commercial use (no key), limit 10,000 calls/day; data CC BY 4.0.
# MAGIC One call per area per run, so an hourly schedule uses `areas × 24` calls a day.

# COMMAND ----------

import os, sys, time, datetime as dt
sys.path.insert(0, os.getcwd())
import importlib, config as C, citibike_lib as L
importlib.reload(C); importlib.reload(L)
L.init_spark(spark)
import pandas as pd
import requests
from pyspark.sql import functions as F

VARIABLES = ["temperature_2m", "apparent_temperature", "relative_humidity_2m", "precipitation", "snowfall",
             "wind_speed_10m", "wind_gusts_10m", "cloud_cover", "visibility"]
PARAMS = {"hourly": ",".join(VARIABLES), "models": C.WEATHER_API_MODEL, "forecast_hours": C.WEATHER_FORECAST_HOURS,
          "timezone": "GMT", "temperature_unit": "celsius", "wind_speed_unit": "kmh", "precipitation_unit": "mm"}
RUN_STARTED = time.time()

# COMMAND ----------

# MAGIC %md ## 1 · Station coordinates → areas

# COMMAND ----------

info_table = next((t for t in (C.T["live_info"], "workspace.default.live_station_info") if spark.catalog.tableExists(t)), None)
if info_table is None:
    raise ValueError("No live_station_info table found. Run 01_live_collector once first.")
stations = (spark.table(info_table)
                 .where(F.col("lat").isNotNull() & F.col("lon").isNotNull())
                 .select(F.col("station_id").cast("string").alias("station_id"), "lat", "lon")
                 .dropDuplicates(["station_id"])
                 .toPandas())
print(f"stations with coordinates: {len(stations):,} (from {info_table})")

g = C.WEATHER_GRID_DEG
stations["forecast_lat"] = ((stations["lat"] / g).round() * g).round(2)
stations["forecast_lon"] = ((stations["lon"] / g).round() * g).round(2)
stations["forecast_location_id"] = stations["forecast_lat"].astype(str) + "_" + stations["forecast_lon"].astype(str)
locations = (stations[["forecast_location_id", "forecast_lat", "forecast_lon"]]
             .drop_duplicates().sort_values("forecast_location_id").reset_index(drop=True))
print(f"forecast areas: {len(locations):,}  ->  {len(locations) * 24:,} API calls/day at an hourly schedule (limit 10,000)")

spark.createDataFrame(locations).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(C.WEATHER_LOCATIONS_TABLE)
spark.createDataFrame(stations[["station_id", "forecast_location_id"]]).write.mode("overwrite") \
     .option("overwriteSchema", "true").saveAsTable(C.WEATHER_MAPPING_TABLE)

# COMMAND ----------

# MAGIC %md ## 2 · Download one forecast per area

# COMMAND ----------

def fetch(lat, lon, retries=3):
    last = None
    for attempt in range(retries):
        try:
            r = requests.get(C.WEATHER_API_URL, params={**PARAMS, "latitude": lat, "longitude": lon}, timeout=60,
                             headers={"User-Agent": "cuny-data622-group1"})
            r.raise_for_status()
            js = r.json()
            if "hourly" not in js:
                raise ValueError(f"unexpected payload: {str(js)[:200]}")
            return js
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 ** attempt)
    raise RuntimeError(f"Open-Meteo failed for {lat},{lon}: {type(last).__name__}: {last}")

frames, failed = [], []
for loc in locations.itertuples():
    try:
        js = fetch(loc.forecast_lat, loc.forecast_lon)
    except RuntimeError as e:
        failed.append(loc.forecast_location_id)
        print(e)
        continue
    f = pd.DataFrame(js["hourly"]).rename(columns={"time": "valid_at_utc"})
    f["valid_at_utc"] = pd.to_datetime(f["valid_at_utc"], utc=True).dt.tz_localize(None)
    f["forecast_location_id"] = loc.forecast_location_id
    f["retrieved_at_utc"] = pd.Timestamp.now(tz="UTC").tz_localize(None)
    f["model"] = C.WEATHER_API_MODEL
    f["grid_latitude"], f["grid_longitude"] = js["latitude"], js["longitude"]
    frames.append(f)
    time.sleep(0.2)                       # stay well under 600 calls/minute

if not frames:
    raise RuntimeError("No forecasts downloaded.")
if len(failed) > 0.2 * len(locations):
    raise RuntimeError(f"{len(failed)} of {len(locations)} areas failed; not saving a partial run.")
all_fc = pd.concat(frames, ignore_index=True)
for c in VARIABLES:
    all_fc[c] = pd.to_numeric(all_fc[c], errors="coerce").astype("float64")

# COMMAND ----------

# MAGIC %md ## 3 · Append to the forecast history

# COMMAND ----------

(spark.createDataFrame(all_fc).write.format("delta").mode("append")
      .option("mergeSchema", "true").saveAsTable(C.WEATHER_FORECAST_TABLE))
print(f"appended {len(all_fc):,} rows for {all_fc.forecast_location_id.nunique()} areas "
      f"({len(failed)} failed) in {time.time() - RUN_STARTED:.0f}s; units: {js.get('hourly_units')}")
