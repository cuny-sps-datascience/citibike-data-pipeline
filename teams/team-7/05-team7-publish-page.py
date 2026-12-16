# Databricks notebook source
import html
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.conf.set('spark.sql.session.timeZone', 'UTC')
dbutils.widgets.text('schema', 'citibike_project.team_7')
dbutils.widgets.dropdown('publish', 'true', ['true', 'false'])
SCHEMA = dbutils.widgets.get('schema')
TABLE = f'{SCHEMA}.team7_live_predictions'
BUCKET = 'cuny-sps-citibike-archive'
KEY = 'contributions/team-7/public/index.html'

# COMMAND ----------
if not spark.catalog.tableExists(TABLE):
    raise RuntimeError(f'Run production scoring first: {TABLE} does not exist.')
preds = spark.table(TABLE)
latest_time = preds.agg(F.max('prediction_at')).first()[0]
if latest_time is None:
    raise RuntimeError('No predictions available to publish.')
w = Window.partitionBy('station_id').orderBy(F.col('fetched_at').desc())
latest = (preds.filter(F.col('prediction_at') == F.lit(latest_time))
          .withColumn('_rank', F.row_number().over(w)).filter('_rank = 1')
          .select('station_id', 'station_name', 'fetched_at', 'num_bikes_available',
                  'p_bike_stockout', 'model_version', 'history_available', 'horizon_minutes')
          .orderBy(F.col('p_bike_stockout').desc_nulls_last()).toPandas())
latest = latest[latest['p_bike_stockout'].between(0, 1)].copy()
if latest.empty:
    raise RuntimeError('No valid predictions available.')

def local_time(value):
    return pd.to_datetime(value, utc=True).tz_convert('America/New_York').strftime('%Y-%m-%d %I:%M %p %Z')

def esc(value):
    return html.escape(str(value))

rows = ''.join(
    f'<tr><td>{esc(r.station_name)}</td><td>{esc(r.num_bikes_available)}</td>'
    f'<td>{r.p_bike_stockout:.1%}</td><td>{esc(local_time(r.fetched_at))}</td></tr>'
    for r in latest.itertuples(index=False)
)
flagged = int((latest['p_bike_stockout'] >= 0.5).sum())
history_pct = latest['history_available'].fillna(False).mean()
versions = esc(', '.join(sorted(latest['model_version'].astype(str).unique())))

# COMMAND ----------
PAGE = f'''<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Team 7 | Citi Bike stockout forecasts</title>
<style>
body{{font:15px Arial,sans-serif;margin:24px;color:#222;background:white}}
main{{max-width:1100px;margin:auto}}
table{{border-collapse:collapse;width:100%}}
th,td{{padding:8px;border:1px solid #ccc;text-align:left}}
th{{background:#eee}} .table{{overflow-x:auto}}
</style></head><body><main>
<p><strong>Citi Bike: 30-minute stockout risk</strong></p><p>DATA 622 - Team 7 | Logistic regression</p>
<p>Latest scoring run: <strong>{esc(local_time(latest_time))}</strong><br>Newest station observation: {esc(local_time(latest['fetched_at'].max()))}</p>
<p>Stations scored: {len(latest):,}<br>
Stations with risk of 50% or higher: {flagged:,}<br>
Recent history available: {history_pct:.1%}<br>
Model version: {versions}</p>
<p>Estimated probability of a bike stockout within 30 minutes of observation. Stations already empty are excluded.</p>

<div class="table"><table><thead><tr><th>Station</th><th>Bikes available</th><th>Stockout probability</th><th>Observation time (NY)</th></tr></thead><tbody>{rows}</tbody></table></div>
<footer>Source: classroom Citi Bike archive. Live accuracy has not been validated.</footer>
</main></body></html>'''
print(f'Generated HTML for {len(latest):,} stations.')
displayHTML(PAGE)

# COMMAND ----------
if dbutils.widgets.get('publish') == 'true':
    import boto3
    s3 = boto3.client('s3')
    s3.put_object(Bucket=BUCKET, Key=KEY, Body=PAGE.encode('utf-8'),
                  ContentType='text/html; charset=utf-8', CacheControl='max-age=60')
    print(f'Published s3://{BUCKET}/{KEY}')
else:
    print('publish=false: preview only; no S3 upload.')
