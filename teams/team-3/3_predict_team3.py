# Databricks notebook source
# MAGIC %md
# MAGIC # Team 3: score every station with the champion model
# MAGIC Run every 30 minutes as a job. Each run:
# MAGIC 1. reads station status from the last `max_poll_age_minutes` plus 40 minutes (100 minutes by default) and the station information table;
# MAGIC 2. keeps every station in the station-to-area file (2,526 stations with ACS rows) and applies the usable-reading and warm-up rules the model was trained with;
# MAGIC 3. loads the bike and dock models from MLflow by alias (`champion` in production, `challenger` in dev);
# MAGIC 4. scores every eligible station, marks the five highest risks per area and outcome as alerts (Bronx, Brooklyn, Manhattan, Queens, and Jersey City and Hoboken), and appends one row per station and outcome to one predictions table;
# MAGIC 5. logs the run to MLflow: model names and versions, the poll time, counts of scored stations and alerts.
# MAGIC
# MAGIC The table and schema names are job parameters. The defaults are the class workspace (silver tables, `citibike_project.team_3`); Free Edition passes its own names.

# COMMAND ----------

## Packages and shared definitions
from datetime import datetime, timezone
import json
from pathlib import Path

import mlflow
import pandas as pd
from mlflow import MlflowClient
from pyspark.sql import functions as F

import team3_features as T

spark.conf.set('spark.sql.session.timeZone', 'UTC')
mlflow.set_registry_uri('databricks-uc')

# COMMAND ----------

## Job parameters (defaults are the class workspace values)
dbutils.widgets.dropdown('run_mode', 'dev', ['dev', 'production'])
dbutils.widgets.text('status_table', 'citibike_project.citibike.silver_station_status')
dbutils.widgets.text('info_table', 'citibike_project.citibike.silver_station_info')
dbutils.widgets.text('schema', 'citibike_project.team_3')
dbutils.widgets.text('experiment', '')  # Empty: the Team 3 experiment (team3_features.DEFAULT_EXPERIMENT)
dbutils.widgets.text('max_poll_age_minutes', '60')  # Oldest allowed newest poll (the silver table lags the feed; 10 suits a 5-minute poller)
RUN_MODE = dbutils.widgets.get('run_mode')
IS_PRODUCTION = RUN_MODE == 'production'
STATUS_TABLE = dbutils.widgets.get('status_table')
INFO_TABLE = dbutils.widgets.get('info_table')
SCHEMA = dbutils.widgets.get('schema')
MAX_POLL_AGE = float(dbutils.widgets.get('max_poll_age_minutes'))
# Confirm the age limit is a positive number of minutes.
assert MAX_POLL_AGE > 0, 'max_poll_age_minutes must be positive'
CFG = json.loads(Path('config.json').read_text())
MODEL_NAMES = {o: f"{SCHEMA}.{CFG['model_names'][o]}" for o in T.COUNT}
MODEL_ALIAS = 'champion' if IS_PRODUCTION else 'challenger'
PREDICTIONS_TABLE = f"{SCHEMA}.team3_station_predictions" + ('' if IS_PRODUCTION else '_dev')
print({'run_mode': RUN_MODE, 'status_table': STATUS_TABLE, 'info_table': INFO_TABLE,
       'model_alias': MODEL_ALIAS, 'predictions_table': PREDICTIONS_TABLE, 'max_poll_age_minutes': MAX_POLL_AGE})

# COMMAND ----------

## Recent readings for every station
areas = T.read_areas(CFG['areas_file'])
# Confirm the station-to-area file is the reviewed one.
assert T.cohort_fingerprint(areas.station_id) == CFG['areas_sha256'], 'Station area file differs from the reviewed file'
stations = list(areas.station_id)
now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
# Read far enough back for the 30-minute warm-up reading of the oldest allowed poll.
window_start = now_utc - pd.Timedelta(minutes=MAX_POLL_AGE + CFG['history_minutes'])
status_cols = T.STATUS_COLUMNS + [c for c in T.QUALITY_FLAGS if c in spark.table(STATUS_TABLE).columns]
status = (spark.table(STATUS_TABLE).where(F.col('fetched_at') >= F.lit(window_start))
          .where(F.col('station_id').isin(stations)).select(*status_cols).toPandas())
info = (spark.table(INFO_TABLE).where(F.col('station_id').isin(stations))
        .select('station_id', 'fetched_at', 'capacity').toPandas())
for frame in (status, info):
    frame['fetched_at'] = pd.to_datetime(frame.fetched_at, utc=True)
status['station_reported_at'] = pd.to_datetime(status.station_reported_at, utc=True)
# Confirm there are recent readings before scoring.
assert len(status), f'No readings since {window_start:%Y-%m-%d %H:%M} UTC in {STATUS_TABLE}'

# COMMAND ----------

## Latest poll, usable-reading and warm-up rules
# One reading per station and poll (as in training), so a repeated row in the source table cannot stop the warm-up step
status = T.drop_flagged(status).drop_duplicates(['station_id', 'fetched_at'])
readings = T.add_warmup(T.usable(T.add_capacity(status, info)))
latest_poll = readings.fetched_at.max()
# Confirm the newest poll is recent enough to score.
age_min = (pd.Timestamp(now_utc, tz='UTC') - latest_poll).total_seconds() / 60
assert age_min <= MAX_POLL_AGE, f'Newest poll is {age_min:.1f} minutes old (limit {MAX_POLL_AGE:g})'
now = readings[readings.fetched_at == latest_poll].drop_duplicates('station_id').reset_index(drop=True)
now = now.merge(areas[['station_id', 'area']], on='station_id', how='left', validate='one_to_one')
print(f'{len(now)} stations at {latest_poll:%Y-%m-%d %H:%M:%S} UTC; {int(now.both_ok.sum())} usable, {int(now.warm.sum())} warmed up')

# COMMAND ----------

## Load the models by alias and score
client = MlflowClient()
prediction_time = datetime.now(timezone.utc)
rows = []
for outcome, count in T.COUNT.items():
    version = client.get_model_version_by_alias(MODEL_NAMES[outcome], MODEL_ALIAS).version
    # Load the exact version the alias pointed to, so the scores and the recorded version always match
    model = mlflow.pyfunc.load_model(f'models:/{MODEL_NAMES[outcome]}/{version}')
    frame = now.assign(outcome=outcome, eligible=T.eligible(now, outcome), current_count=now[count])
    frame['risk_score'] = float('nan')
    if frame.eligible.any():
        frame.loc[frame.eligible, 'risk_score'] = model.predict(T.model_input(frame.loc[frame.eligible]))
    alerts = T.top_five(frame, by='area')
    frame = frame.merge(alerts[['station_id', 'alert_rank']], on='station_id', how='left', validate='one_to_one')
    rows.append(frame.assign(model_name=MODEL_NAMES[outcome], model_alias=MODEL_ALIAS, model_version=str(version)))
predictions = pd.concat(rows, ignore_index=True)
predictions = predictions.assign(prediction_time=prediction_time, target_at=predictions.fetched_at + T.HORIZON,
                                 horizon_minutes=60, alert=predictions.alert_rank.notna(), status_table=STATUS_TABLE)
predictions = predictions[['prediction_time', 'fetched_at', 'target_at', 'horizon_minutes', 'station_id', 'area', 'outcome',
                           'current_count', 'capacity', 'eligible', 'risk_score', 'alert', 'alert_rank',
                           'model_name', 'model_alias', 'model_version', 'status_table']]
# Confirm one row per station and outcome, and at most five alerts per area and outcome.
assert not predictions.duplicated(['station_id', 'outcome']).any()
assert predictions.groupby(['outcome', 'area']).alert.sum().le(5).all()

# COMMAND ----------

## Append to the one predictions table inside this scoring run's MLflow record (a rerun for the same poll adds nothing)
mlflow.set_experiment(dbutils.widgets.get('experiment') or T.default_experiment())
versions = {o: str(predictions.loc[predictions.outcome == o, 'model_version'].iloc[0]) for o in T.COUNT}
with mlflow.start_run(run_name=f'team3 scoring {latest_poll:%Y-%m-%d %H:%M} UTC'):
    mlflow.set_tags({'team': 'team-3', 'purpose': 'scoring', 'run_mode': RUN_MODE, 'model_alias': MODEL_ALIAS,
                     'status_table': STATUS_TABLE, 'predictions_table': PREDICTIONS_TABLE, 'areas_sha256': CFG['areas_sha256'],
                     'append': 'not yet', **{f'{o}_model': MODEL_NAMES[o] for o in T.COUNT},
                     **{f'{o}_model_version': v for o, v in versions.items()}})
    mlflow.log_params({'poll_time_utc': str(latest_poll), 'horizon_minutes': 60, 'max_poll_age_minutes': MAX_POLL_AGE,
                       **{f'{o}_model': MODEL_NAMES[o] for o in T.COUNT}, **{f'{o}_model_version': v for o, v in versions.items()}})
    mlflow.log_metrics({'stations_read': len(now), 'poll_age_minutes': age_min,
                        **{f'{o}_eligible': int(predictions[(predictions.outcome == o)].eligible.sum()) for o in T.COUNT},
                        **{f'{o}_alerts': int(predictions[(predictions.outcome == o)].alert.sum()) for o in T.COUNT}})
    new = spark.createDataFrame(predictions.astype({'alert_rank': 'float64'}))
    if spark.catalog.tableExists(PREDICTIONS_TABLE):
        seen = spark.table(PREDICTIONS_TABLE).where(F.col('fetched_at') == F.lit(latest_poll.to_pydatetime())).limit(1).count()
        if seen:
            appended, disposition = 0, 'skipped: poll already scored'
        else:
            new.write.mode('append').option('mergeSchema', 'true').saveAsTable(PREDICTIONS_TABLE)
            appended, disposition = len(predictions), 'appended'
    else:
        new.write.saveAsTable(PREDICTIONS_TABLE)
        appended, disposition = len(predictions), 'created table'
    mlflow.set_tag('append', disposition)
    mlflow.log_metric('rows_appended', appended)
print(f'{disposition}: {appended} rows, {PREDICTIONS_TABLE}')
# An empty alert list is normal (for example in the first 30 minutes after polling starts).
print(predictions[predictions.alert].sort_values(['outcome', 'area', 'alert_rank']).to_string(index=False) if predictions.alert.any() else 'No alerts this poll (no eligible station)')
print('Logged the scoring run to MLflow')
