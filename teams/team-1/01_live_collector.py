# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Live snapshot loader
# MAGIC Reads the classroom archive's `station_status` files (saved every 5 minutes in
# MAGIC `/Volumes/citibike_project/citibike/raw/station_status`) and appends one snapshot per station to
# MAGIC `live_station_status`; refreshes `live_station_info` from the classroom silver table. No GBFS calls.
# MAGIC
# MAGIC * **Idempotent:** MERGE on `(station_id, snapshot_ts)`, so a retried or duplicated run never double-counts.
# MAGIC * **Auditable:** every run writes a row to `collector_runs`, success or failure, naming the newest file read.
# MAGIC * **Schedule:** Lakeflow Job, every 15 minutes (see RUNBOOK.md). Free Edition allows 5 concurrent job tasks.

# COMMAND ----------

import os, sys, json, uuid, glob, gzip, datetime as dt
sys.path.insert(0, os.getcwd())
import importlib, config as C, citibike_lib as L
importlib.reload(C); importlib.reload(L)
L.init_spark(spark)
from pyspark.sql import functions as F
from pyspark.sql import Window

run_id = str(uuid.uuid4())
fetched_at = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None, microsecond=0)

# COMMAND ----------

# Safe to run before 00_setup: create the schema and volume if they don't exist yet.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {C.CATALOG}.{C.SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {C.CATALOG}.{C.SCHEMA}.{C.VOLUME}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {C.T['live_status']} (
  station_id STRING NOT NULL, snapshot_ts TIMESTAMP NOT NULL, last_reported TIMESTAMP,
  num_bikes_available INT, num_ebikes_available INT, num_docks_available INT,
  num_bikes_disabled INT, num_docks_disabled INT,
  is_installed INT, is_renting INT, is_returning INT,
  feed_last_updated TIMESTAMP, fetched_at TIMESTAMP NOT NULL, source_url STRING, run_id STRING NOT NULL
) CLUSTER BY (snapshot_ts, station_id)
COMMENT 'Live Citi Bike GBFS station_status snapshots, one row per station per feed update. Source: Citi Bike / Lyft GBFS.'
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {C.T['collector_runs']} (
  run_id STRING, fetched_at TIMESTAMP, status STRING, source_url STRING,
  feed_last_updated TIMESTAMP, stations_in_payload INT, rows_inserted BIGINT,
  feed_age_sec DOUBLE, error STRING
)""")

def log_run(status, source_url=None, feed_ts=None, n_payload=None, n_inserted=None, error=None):
    age = (fetched_at - feed_ts).total_seconds() if feed_ts else None
    spark.createDataFrame(
        [(run_id, fetched_at, status, source_url, feed_ts, n_payload, n_inserted, age, (error or "")[:4000])],
        "run_id string, fetched_at timestamp, status string, source_url string, feed_last_updated timestamp, "
        "stations_in_payload int, rows_inserted bigint, feed_age_sec double, error string",
    ).write.mode("append").saveAsTable(C.T["collector_runs"])

# COMMAND ----------

try:
    # Read the classroom archive's latest snapshots (one file every 5 minutes) instead of calling GBFS.
    days = [(fetched_at - dt.timedelta(days=d)).strftime("year=%Y/month=%m/day=%d") for d in (1, 0)]
    files = sorted(p for d in days for p in glob.glob(f"{C.RAW_STATUS_PATH}/{d}/status_*.json.gz"))[-13:]
    rows = []
    for path in files:
        with gzip.open(path, "rt") as f:
            rows += L.parse_status_payload(json.load(f)["payload"], fetched_at, path, run_id)
    if not rows:
        raise ValueError(f"No station_status files found under {C.RAW_STATUS_PATH} for {days}.")
    feed_ts, url = rows[-1][11], files[-1]
except Exception as e:
    log_run("FAILED", error=repr(e))
    raise   # fail the job run so the job's failure notification fires

# COMMAND ----------

batch = spark.createDataFrame(rows, L.LIVE_STATUS_SCHEMA).dropDuplicates(["station_id", "snapshot_ts"])
batch.createOrReplaceTempView("batch")
before = spark.table(C.T["live_status"]).count()
spark.sql(f"""
MERGE INTO {C.T['live_status']} t
USING batch s
ON t.station_id = s.station_id AND t.snapshot_ts = s.snapshot_ts
WHEN NOT MATCHED THEN INSERT *
""")
inserted = spark.table(C.T["live_status"]).count() - before

# station_information: latest row per station from the classroom silver table (no GBFS call)
latest = Window.partitionBy("station_id").orderBy(F.desc("fetched_at"))
(spark.table(C.SOURCE_INFO_TABLE)
    .withColumn("r", F.row_number().over(latest)).where("r = 1")
    .select("station_id", "name", "capacity", "lat", "lon", "fetched_at")
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(C.T["live_info"]))

n_stations = len({r[0] for r in rows})      # distinct stations across the files read
log_run("OK", url, feed_ts, n_stations, inserted)
print(f"run {run_id}: {n_stations} stations, {len(rows)} rows from {len(files)} files (newest {url}); feed_ts={feed_ts}; inserted={inserted} "
      f"({'duplicate feed version, nothing new' if inserted == 0 else 'new snapshot'})")
