# Databricks notebook source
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
mvp = spark.table(C.T["mvp_stations"]).select("station_id")
live = (spark.table(C.T["live_status"]).select(*L.STD_STATUS_COLS)
             .where(F.col("snapshot_ts") >= F.lit(dt.datetime.utcnow() - dt.timedelta(days=DAYS)))
             .join(mvp, "station_id"))
fl = L.build_features_labels(live, spark.table(C.T["live_info"]), C, with_labels=False).where("eligible = 1")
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
