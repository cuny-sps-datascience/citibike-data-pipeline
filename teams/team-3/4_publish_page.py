# Databricks notebook source
# MAGIC %md
# MAGIC # Team 3: publish the public predictions page
# MAGIC Runs as the last task of the production scoring job. Each run:
# MAGIC 1. reads the newest poll from the predictions table written by `3_predict_team3`;
# MAGIC 2. reads each station's latest name and location from the station information table;
# MAGIC 3. builds one HTML page: a map of every scored station and the current alerts per area for bikes and open docks;
# MAGIC 4. in production, uploads it as `index.html` to `contributions/team-3/public/` in the class bucket (content type `text/html`), with the keys from the `team-3-aws` secret scope.
# MAGIC
# MAGIC In `dev` mode it reads the dev predictions table and only builds the page (no upload). The keys are read at run time and never printed.

# COMMAND ----------

## Packages and shared definitions
from datetime import datetime, timezone

import boto3
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F

import team3_page as P

spark.conf.set('spark.sql.session.timeZone', 'UTC')

# COMMAND ----------

## Job parameters (defaults are the class workspace values)
dbutils.widgets.dropdown('run_mode', 'dev', ['dev', 'production'])
dbutils.widgets.text('info_table', 'citibike_project.citibike.silver_station_info')
dbutils.widgets.text('schema', 'citibike_project.team_3')
dbutils.widgets.text('bucket', 'cuny-sps-citibike-archive')
dbutils.widgets.text('public_prefix', 'contributions/team-3/public')
dbutils.widgets.text('secret_scope', 'team-3-aws')
IS_PRODUCTION = dbutils.widgets.get('run_mode') == 'production'
INFO_TABLE = dbutils.widgets.get('info_table')
PREDICTIONS_TABLE = f"{dbutils.widgets.get('schema')}.team3_station_predictions" + ('' if IS_PRODUCTION else '_dev')
KEY = f"{dbutils.widgets.get('public_prefix').rstrip('/')}/index.html"
print({'run_mode': dbutils.widgets.get('run_mode'), 'predictions_table': PREDICTIONS_TABLE, 'info_table': INFO_TABLE,
       'upload_to': dbutils.widgets.get('bucket') + '/' + KEY if IS_PRODUCTION else 'none (dev)'})

# COMMAND ----------

## Newest poll and station names and locations
# Confirm scoring has written the predictions table.
assert spark.catalog.tableExists(PREDICTIONS_TABLE), f'{PREDICTIONS_TABLE} does not exist yet: run 3_predict_team3 first'
preds = spark.table(PREDICTIONS_TABLE)
newest = preds.agg(F.max('fetched_at')).first()[0]
latest = preds.where(F.col('fetched_at') == F.lit(newest)).toPandas()
newest_info = Window.partitionBy('station_id').orderBy(F.desc('fetched_at'))
stations = (spark.table(INFO_TABLE).withColumn('r', F.row_number().over(newest_info)).where('r = 1')
            .select('station_id', 'name', 'lat', 'lon').toPandas())
# Confirm one row per station and outcome for the newest poll.
assert len(latest) and not latest.duplicated(['station_id', 'outcome']).any(), 'Newest poll is empty or has repeated rows'
print(f'{latest.station_id.nunique()} stations at {newest:%Y-%m-%d %H:%M} UTC; {int(latest.alert.sum())} alerts')

# COMMAND ----------

## Build the page
page = P.build_page(latest, stations, datetime.now(timezone.utc))
# Confirm the page is a complete HTML document.
assert page.startswith('<!DOCTYPE html>') and page.rstrip().endswith('</html>')
print(f'Page built: {len(page) / 1024:.0f} KB')

# COMMAND ----------

## Upload to the class bucket (production only)
if IS_PRODUCTION:
    scope = dbutils.widgets.get('secret_scope')
    s3 = boto3.client('s3', region_name='us-west-2',
                      aws_access_key_id=dbutils.secrets.get(scope, 'aws-access-key-id'),
                      aws_secret_access_key=dbutils.secrets.get(scope, 'aws-secret-access-key'))
    s3.put_object(Bucket=dbutils.widgets.get('bucket'), Key=KEY, Body=page.encode('utf-8'),
                  ContentType='text/html; charset=utf-8', CacheControl='max-age=60')
    print(f"Uploaded s3://{dbutils.widgets.get('bucket')}/{KEY}")
else:
    print('dev mode: page built, not uploaded')
