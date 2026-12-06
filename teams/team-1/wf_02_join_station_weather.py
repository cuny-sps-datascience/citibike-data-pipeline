# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # wf_02 · Check the station → weather join
# MAGIC The join itself lives in `citibike_lib.add_forecast_features()` so training (`13`, `12`) and live scoring (`04`)
# MAGIC use the same code. This notebook only **checks** it on recent live rows: coverage, no look-ahead, and what the
# MAGIC features look like. It writes nothing.
# MAGIC
# MAGIC | Feature | Meaning |
# MAGIC |---|---|
# MAGIC | `wx_temp_c`, `wx_wind_kmh`, `wx_gust_kmh` | forecast at the hour nearest t + 15 min |
# MAGIC | `wx_precip_now_mm` / `wx_precip_next_mm` | forecast rain in the hour containing t / the hour after |
# MAGIC | `wx_rain_now`, `wx_rain_next` | those hours are rainy (≥ 0.1 mm) |
# MAGIC | `wx_rain_starting` / `wx_rain_stopping` | dry now and rainy next / rainy now and dry next |
# MAGIC | `wx_rain_intensity_mm` | the larger of the two hourly amounts |
# MAGIC | `wx_rain_x_tod_sin`, `wx_rain_x_tod_cos`, `wx_rain_x_peak` | rain × time of day; rain × weekday rush hour (7–10, 16–20 local) |
# MAGIC | `wx_forecast_age_min` | minutes between the forecast's retrieval and t |

# COMMAND ----------

import os, sys, datetime as dt
sys.path.insert(0, os.getcwd())
import importlib, config as C, citibike_lib as L
importlib.reload(C); importlib.reload(L)
L.init_spark(spark)
from pyspark.sql import functions as F

DAYS = 3
since = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None) - dt.timedelta(days=DAYS)

def first_table(*names):
    return next((n for n in names if spark.catalog.tableExists(n)), None)

# Project tables (01_live_collector) if this workspace has them, else the course poller's tables in workspace.default.
status_table = first_table(C.T["live_status"], "workspace.default.live_station_status")
info_table = first_table(C.T["live_info"], "workspace.default.live_station_info")
if status_table is None or info_table is None:
    raise ValueError("No live station tables in this workspace (neither the project's nor workspace.default's).")
print(f"live status: {status_table} | station info: {info_table}")

live = spark.table(status_table)
if "snapshot_ts" not in live.columns:                     # course poller's column names
    live = live.withColumnRenamed("fetched_at", "snapshot_ts").withColumnRenamed("station_reported_at", "last_reported")
for c in ("is_installed", "is_renting", "is_returning"):
    live = live.withColumn(c, F.col(c).cast("int"))
live = (live.withColumn("station_id", F.col("station_id").cast("string")).select(*L.STD_STATUS_COLS)
            .where(F.col("snapshot_ts") >= F.lit(since)))
if spark.catalog.tableExists(C.T["mvp_stations"]):
    live = live.join(spark.table(C.T["mvp_stations"]).select("station_id"), "station_id")
info = (spark.table(info_table).withColumn("station_id", F.col("station_id").cast("string"))
             .dropDuplicates(["station_id"]).select("station_id", F.col("capacity").cast("int").alias("capacity")))

fl = L.build_features_labels(live, info, C, with_labels=False).where("eligible = 1")
wx = L.add_forecast_features(fl)

# COMMAND ----------

cov = L.weather_coverage(wx)
print(cov)
assert cov["forecast_after_t"] == 0, "look-ahead: a forecast retrieved after t was used"
assert wx.count() == fl.count(), "the join changed the number of rows"
display(wx.groupBy(F.to_date("prediction_time_utc").alias("day"))
          .agg(F.count("*").alias("rows"), F.avg(F.col("wx_retrieved_at_utc").isNotNull().cast("int")).alias("share_with_forecast"),
               F.avg("wx_rain_now").alias("share_raining"), F.avg("wx_forecast_age_min").alias("mean_forecast_age_min"))
          .orderBy("day"))
display(wx.select("station_id", "prediction_time_utc", *L.WEATHER_FEATURES).orderBy(F.desc("prediction_time_utc")).limit(20))

# COMMAND ----------

from pyspark.sql import functions as F
fc = spark.table(C.WEATHER_FORECAST_TABLE)
print("forecast table:", C.WEATHER_FORECAST_TABLE)
display(fc.groupBy("model").agg(F.count("*").alias("rows"),
        F.min("retrieved_at_utc").alias("first_retrieved"), F.max("retrieved_at_utc").alias("last_retrieved"),
        F.countDistinct("forecast_location_id").alias("areas")))
m = spark.table(C.WEATHER_MAPPING_TABLE)
print("mapping rows:", m.count())
print("stations in rows that have a mapping:",
      fl.select("station_id").distinct().join(m.select(F.col("station_id").cast("string")), "station_id").count(),
      "of", fl.select("station_id").distinct().count())
display(live.groupBy(F.to_date("snapshot_ts").alias("day"))
            .agg(F.count("*").alias("snapshots"), F.countDistinct("snapshot_ts").alias("distinct_times"))
            .orderBy("day"))

# COMMAND ----------

fl_ids = fl.select("station_id", "prediction_time_utc")
mm = m.select(F.col("station_id").cast("string").alias("station_id"), "forecast_location_id")
runs = fc.where("model = 'gfs_seamless'").select("forecast_location_id", "retrieved_at_utc").distinct()

# 1) do the area IDs line up?
print("areas in mapping:", mm.select("forecast_location_id").distinct().count(),
      "| of those, also in forecast table:", mm.select("forecast_location_id").distinct().join(runs.select("forecast_location_id").distinct(), "forecast_location_id").count())
print("example IDs  mapping:", [r[0] for r in mm.select("forecast_location_id").distinct().limit(3).collect()],
      " forecasts:", [r[0] for r in runs.select("forecast_location_id").distinct().limit(3).collect()])

# 2) for each row, how old is the newest forecast retrieved before it?
print("row times:", fl.agg(F.min("prediction_time_utc"), F.max("prediction_time_utc")).first())
last_fc = (fl_ids.join(mm, "station_id").join(runs, "forecast_location_id")
                 .where(F.col("retrieved_at_utc") <= F.col("prediction_time_utc"))
                 .groupBy("station_id", "prediction_time_utc").agg(F.max("retrieved_at_utc").alias("last_forecast")))
display(fl_ids.join(last_fc, ["station_id", "prediction_time_utc"], "left")
              .withColumn("forecast_age_h", (F.unix_timestamp("prediction_time_utc") - F.unix_timestamp("last_forecast")) / 3600)
              .groupBy(F.date_trunc("hour", "prediction_time_utc").alias("hour"))
              .agg(F.count("*").alias("rows"), F.min("forecast_age_h").alias("forecast_age_h"))
              .orderBy("hour"))