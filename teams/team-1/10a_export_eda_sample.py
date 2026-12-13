# Databricks notebook source
# MAGIC %md
# MAGIC # 10a · Export a training sample for the EDA report (`10_eda.qmd`)
# MAGIC Writes one Parquet file with **training rows only** (before the validation week, minus the embargo), sampled by
# MAGIC whole station-days so it is the same every run. Download it from Catalog → workspace → citibike → raw →
# MAGIC `exports/`, and put it next to `10_eda.qmd`.

# COMMAND ----------

dbutils.widgets.dropdown("scope", "full", ["mvp", "full"], "Station scope")
dbutils.widgets.text("max_rows", "400000", "Max rows")
import os, sys, datetime as dt
os.environ["CITIBIKE_SCOPE"] = dbutils.widgets.get("scope")
sys.path.insert(0, os.getcwd())
import importlib, config as C, citibike_lib as L
importlib.reload(C); importlib.reload(L)
L.init_spark(spark)
from pyspark.sql import functions as F

max_rows = int(dbutils.widgets.get("max_rows"))
split_row = spark.table(C.T["split_config"]).first().asDict()
train_cut = split_row["val_start_utc"] - dt.timedelta(minutes=split_row["embargo_min"])
fl = spark.table(C.T["features_labels"]).where("eligible = 1").where(F.col("prediction_time_utc") < F.lit(train_cut))
n_train = fl.count()
sample, frac = L.sample_station_days(fl, max_rows, C.RANDOM_STATE, n=n_train)
stations = spark.table(C.T["mvp_stations"]).select("station_id", "selection_stratum")
pdf = (sample.join(stations, "station_id", "left")
             .select("station_id", "prediction_time_utc", "selection_stratum", *L.FEATURE_COLS_SPARK, "empty_label", "full_label")
             .toPandas())
pdf["scope"], pdf["train_rows_total"], pdf["sample_fraction"] = C.SCOPE, n_train, frac

path = f"{C.VOLUME_PATH}/exports/eda_train_sample_{C.SCOPE}.parquet"
os.makedirs(os.path.dirname(path), exist_ok=True)
pdf.to_parquet(path, index=False)
print(f"{len(pdf):,} rows ({frac:.1%} of {n_train:,} training rows; {pdf.station_id.nunique():,} stations) -> {path}")
print(f"training period: {pdf.prediction_time_utc.min()} to {pdf.prediction_time_utc.max()} (cut {train_cut})")
