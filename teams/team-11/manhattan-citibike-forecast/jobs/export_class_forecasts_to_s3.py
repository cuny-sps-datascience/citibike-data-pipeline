# Databricks notebook source
import json
from datetime import date
from pathlib import Path
from uuid import uuid4

import boto3
from pyspark.sql import functions as F

dbutils.widgets.text("s3_bucket", "cuny-sps-citibike-archive")
dbutils.widgets.text("staging_volume", "/Volumes/citibike_project/team_11/model_data")
dbutils.widgets.text("export_date_utc", "")
dbutils.widgets.dropdown("publish_s3", "false", ["false", "true"])

bucket = dbutils.widgets.get("s3_bucket").strip()
staging_volume = dbutils.widgets.get("staging_volume").strip()
requested_date = dbutils.widgets.get("export_date_utc").strip()
publish = dbutils.widgets.get("publish_s3") == "true"

spark.sql("SET TIME ZONE 'UTC'")
source = spark.table("citibike_project.team_11.station_hour_forecasts")
export_date = (
    date.fromisoformat(requested_date)
    if requested_date
    else source.agg(F.to_date(F.max("forecast_origin_utc")).alias("day")).first().day
)
if export_date is None:
    dbutils.notebook.exit(json.dumps({"status": "empty_forecast_table"}))

rows = source.where(F.to_date("forecast_origin_utc") == F.lit(export_date)).select(
    "forecast_origin_utc",
    "target_hour_utc",
    "station_code",
    "station_name",
    F.col("forecast_horizon").alias("forecast_horizon_hours"),
    "predicted_rentals",
    "model_id",
)
row_count = rows.count()
key = f"contributions/team-11/public/forecasts-{export_date.isoformat()}.parquet"
result = {"status": "dry_run", "date_utc": export_date.isoformat(), "rows": row_count, "key": key}
if not publish or row_count == 0:
    dbutils.notebook.exit(json.dumps(result))

if not bucket or not staging_volume.startswith("/Volumes/"):
    raise ValueError("Set the class S3 bucket and a writable Unity Catalog staging volume.")

staging_path = Path(staging_volume) / "forecast-export-staging" / uuid4().hex
try:
    rows.coalesce(1).write.mode("errorifexists").parquet(str(staging_path))
    (part,) = staging_path.glob("part-*.parquet")
    s3 = boto3.client(
        "s3",
        aws_access_key_id=dbutils.secrets.get("team-11-aws", "aws-access-key-id"),
        aws_secret_access_key=dbutils.secrets.get("team-11-aws", "aws-secret-access-key"),
        region_name="us-west-2",
    )
    s3.upload_file(str(part), bucket, key)
finally:
    dbutils.fs.rm(str(staging_path), recurse=True)

result.update(status="exported", destination=f"s3://{bucket}/{key}")
dbutils.notebook.exit(json.dumps(result))
