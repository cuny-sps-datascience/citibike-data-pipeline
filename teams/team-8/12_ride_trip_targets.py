# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# 12. Citi Bike trip history -> monthly trips per station -> first-year demand target
#
# Reads the public trip files (bucket "tripdata": monthly zips like 202501-citibike-tripdata.zip,
# and yearly zips for some years), keeps only trips per start station per month, and builds:
#   * normalized trips: each station's trips divided by ALL trips that month in the city, so
#     growth over the years, seasons and partial months do not distort comparisons
#   * the target: average normalized monthly trips in a station's first (up to) 12 months
#   * station ids merged across Citi Bike's id changes (so an old station is not seen as "new")
#
# Use the FULL history if you can: set first_month early (for example 202101). Safe to re-run:
# every file is processed once and saved as a small parquet. dry_run = true (default) only lists
# what would be downloaded and how big it is.
#
# Writes ({schema}, production only): ride_monthly_station_trips, ride_station_targets, ride_seasonal_share
# Raw monthly parquet files are cached in the {schema}.ride_demand volume.

# COMMAND ----------

import gc, glob, os, sys, tempfile
import boto3
import pandas as pd
from botocore import UNSIGNED
from botocore.config import Config

sys.path.append(os.getcwd())
from trips_io import (zip_to_monthly, combine_monthly, build_targets, seasonal_share, normalize_station_id,
                      plan_sources, merge_station_ids, add_normalized)

dbutils.widgets.text("first_month", "202101")
dbutils.widgets.text("last_month", "202610")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"])
dbutils.widgets.text("schema", "workspace.team_8")
dbutils.widgets.dropdown("run_mode", "dev", ["dev", "production"])

FIRST, LAST = dbutils.widgets.get("first_month"), dbutils.widgets.get("last_month")
DRY_RUN = dbutils.widgets.get("dry_run") == "true"
SCHEMA = dbutils.widgets.get("schema")
VOLUME_DIR = f"/Volumes/{SCHEMA.replace('.', '/')}/ride_demand"
WRITE_TABLES = dbutils.widgets.get("run_mode") == "production"
print("Schema:", SCHEMA, "| Volume:", VOLUME_DIR, "| Write tables:", WRITE_TABLES)
MONTHLY_DIR = f"{VOLUME_DIR}/monthly"
BUCKET = "tripdata"

months = pd.period_range(pd.Period(FIRST, "M"), pd.Period(LAST, "M"), freq="M")
s3 = boto3.client("s3", region_name="us-east-1", config=Config(signature_version=UNSIGNED))

# COMMAND ----------

# Find the files: a monthly zip when there is one, otherwise the yearly zip
keys = []
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
    keys += [(o["Key"], o["Size"]) for o in page.get("Contents", [])]
sources, missing = plan_sources(keys, months)

total_gb = sum(v["size"] for v in sources.values()) / 1e9
for key, v in sources.items():
    print(f"{key:40s} {v['size'] / 1e6:8.0f} MB   months: {min(v['tags'])} to {max(v['tags'])} ({len(v['tags'])})")
print(f"\n{len(sources)} files, {total_gb:.1f} GB in total.  Months with no file: {missing}")

if DRY_RUN:
    dbutils.notebook.exit("dry run finished: set dry_run = false to download and aggregate")

# COMMAND ----------

# Download one file at a time, aggregate it, delete the zip. Only small parquet files are kept.
spark.sql(f"CREATE VOLUME IF NOT EXISTS {SCHEMA}.ride_demand")
os.makedirs(MONTHLY_DIR, exist_ok=True)

for key, v in sources.items():
    todo = sorted(t for t in v["tags"] if not os.path.exists(f"{MONTHLY_DIR}/{t}.parquet"))
    if not todo:
        print(key, "already done")
        continue
    with tempfile.TemporaryDirectory() as tmp:
        local = os.path.join(tmp, "src.zip")
        s3.download_file(BUCKET, key, local)
        monthly = zip_to_monthly(local)
    if len(v["tags"]) == 1:                       # monthly file: keep every row it holds
        monthly.to_parquet(f"{MONTHLY_DIR}/{todo[0]}.parquet")
    else:                                         # yearly file: one parquet per month
        for tag in todo:
            part = monthly[monthly["month"] == pd.Timestamp(f"{tag[:4]}-{tag[4:]}-01")]
            if len(part):
                part.to_parquet(f"{MONTHLY_DIR}/{tag}.parquet")
    print(key, f"{monthly['trips'].sum():,} trips, {monthly['start_station_id'].nunique()} station ids")
    del monthly
    gc.collect()

# COMMAND ----------

# Combine, merge ids, normalize, build targets, save
tags = {p.strftime("%Y%m") for p in months}
files = [f for f in sorted(glob.glob(f"{MONTHLY_DIR}/*.parquet")) if os.path.basename(f)[:6] in tags]
frames = [pd.read_parquet(f) for f in files]
for f in frames:
    f["start_station_id"] = normalize_station_id(f["start_station_id"])
monthly = combine_monthly(frames)

mapping = merge_station_ids(monthly)             # one key per physical station, across id changes
print(f"station ids: {len(mapping)}  ->  stations: {len(set(mapping.values()))}")
monthly["start_station_id"] = monthly["start_station_id"].map(mapping).fillna(monthly["start_station_id"])
monthly = add_normalized(combine_monthly([monthly]))

targets = build_targets(monthly, history_start=months[0].to_timestamp())
season = seasonal_share(monthly).rename("share").reset_index()

if WRITE_TABLES:
    for name, df in [("ride_monthly_station_trips", monthly), ("ride_station_targets", targets),
                     ("ride_seasonal_share", season)]:
        spark.createDataFrame(df).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SCHEMA}.{name}")
    print("Wrote ride_monthly_station_trips, ride_station_targets, ride_seasonal_share to", SCHEMA)
else:
    print("Dev mode: tables not written. Set run_mode = production to save.")

# COMMAND ----------

# Sanity checks. The number of NEW stations is what makes the backtest meaningful.
print("citywide trips per month (look for odd months):")
print(monthly.groupby("month")["trips"].sum().to_string())
print("\nstations with a target:", len(targets))
print("already open at history start (used as neighbors only):", int(targets["is_pre_history"].sum()))
new = targets[~targets["is_pre_history"]]
print("opened during the history (possible test stations):", len(new))
print("  with at least 6 months of first-year data:", int((new["n_months"] >= 6).sum()))
display(new.sort_values("first_month").head(20))