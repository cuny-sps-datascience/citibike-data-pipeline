# Databricks notebook source
# MAGIC %md
# MAGIC # Team 3: promote the trained `challenger` to `champion`
# MAGIC Run by hand (or as a job task) after `1_train_team3` has registered both models as `challenger`. The official methods were chosen by
# MAGIC the December 4–11 live comparison (bikes: boosting with July trip profiles; open docks: boosting v1); training refits those methods
# MAGIC on the class silver tables. For both outcomes this notebook:
# MAGIC 1. finds the version that holds `challenger` and the Team 3 training run that produced it;
# MAGIC 2. loads the registered model and scores the newest readings (last day only), checking there is one probability per reading;
# MAGIC 3. records the version, its holdout results and the dates it was trained on in an MLflow run.
# MAGIC
# MAGIC Only when both outcomes pass does it move `champion`, for both; if a move fails it tries to put every earlier champion back and
# MAGIC names any it could not restore (scoring should be paused while this runs).

# COMMAND ----------

## Packages and shared definitions
import json
from pathlib import Path

import mlflow
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from pyspark.sql import functions as F

import team3_features as T

spark.conf.set('spark.sql.session.timeZone', 'UTC')
mlflow.set_registry_uri('databricks-uc')

# COMMAND ----------

## Job parameters (defaults are the class workspace values)
dbutils.widgets.text('schema', 'citibike_project.team_3')
dbutils.widgets.text('status_table', 'citibike_project.citibike.silver_station_status')
dbutils.widgets.text('info_table', 'citibike_project.citibike.silver_station_info')
dbutils.widgets.text('experiment', '')  # Empty: the Team 3 experiment (team3_features.DEFAULT_EXPERIMENT)
SCHEMA = dbutils.widgets.get('schema')
STATUS_TABLE, INFO_TABLE = dbutils.widgets.get('status_table'), dbutils.widgets.get('info_table')
OUTCOMES = sorted(T.COUNT)  # Always both outcomes: the bike and dock champions move together or not at all
CFG = json.loads(Path('config.json').read_text())
print({'schema': SCHEMA, 'outcomes': OUTCOMES})

# COMMAND ----------

## Newest readings of every station, for the score check
areas = T.read_areas(CFG['areas_file'])
# Confirm the station-to-area file is the reviewed one.
assert T.cohort_fingerprint(areas.station_id) == CFG['areas_sha256'], 'Station area file differs from the reviewed file'
stations = list(areas.station_id)
recent = pd.Timestamp.now(tz='UTC') - pd.Timedelta(days=1)  # newest day only: never the reserved October 5-11 week
status = (spark.table(STATUS_TABLE).where(F.col('station_id').isin(stations))
          .where(F.col('fetched_at') >= F.lit(recent.to_pydatetime()))
          .orderBy(F.col('fetched_at').desc()).limit(6000).select(*T.STATUS_COLUMNS).toPandas())
info = spark.table(INFO_TABLE).where(F.col('station_id').isin(stations)).select('station_id', 'fetched_at', 'capacity').toPandas()
for frame in (status, info):
    frame['fetched_at'] = pd.to_datetime(frame.fetched_at, utc=True)
status['station_reported_at'] = pd.to_datetime(status.station_reported_at, utc=True)
check = T.add_capacity(status, info)
check = check[check.capacity > 0]
# Confirm there are readings to score.
assert len(check) >= 1000, 'Too few recent readings for the score check'

# COMMAND ----------

## Check every outcome's challenger first (no alias moves yet)
client = MlflowClient()
mlflow.set_experiment(dbutils.widgets.get('experiment') or T.default_experiment())
staged = {}
for outcome in OUTCOMES:
    name = f"{SCHEMA}.{CFG['model_names'][outcome]}"
    version = client.get_model_version_by_alias(name, 'challenger')
    training = client.get_run(version.run_id)
    holdout = {'auc': training.data.metrics.get('holdout_auc'), 'average_precision': training.data.metrics.get('holdout_average_precision')}
    problems = []
    if (training.info.status != 'FINISHED' or training.data.tags.get('team') != 'team-3'
            or training.data.tags.get('purpose') != 'training' or training.data.tags.get('outcome') != outcome):
        problems.append('challenger did not come from a finished Team 3 training run for this outcome')
    scores = np.asarray(mlflow.pyfunc.load_model(f'models:/{name}/{version.version}').predict(T.model_input(check)), dtype=float)
    if scores.shape != (len(check),):
        problems.append(f'registered model gave {scores.shape} scores for {len(check)} readings')
    elif not (np.isfinite(scores).all() and ((scores >= 0) & (scores <= 1)).all()):
        problems.append('registered model gave a score that is not a probability')
    with mlflow.start_run(run_name=f'team3 {outcome} promote challenger') as run:
        mlflow.set_tags({'team': 'team-3', 'outcome': outcome, 'purpose': 'promote champion', 'registered_model': name,
                         'registered_version': str(version.version), 'training_run_id': version.run_id,
                         'promotion_check': 'passed' if not problems else 'failed', 'promotion': 'not moved',
                         'data_first_reading': training.data.params.get('data_first_reading', ''),
                         'data_last_reading': training.data.params.get('data_last_reading', '')})
        mlflow.log_metrics({**{f'holdout_{k}': v for k, v in holdout.items() if v is not None}, 'rows_scored': len(scores)})
        if problems:
            mlflow.set_tag('problems', '; '.join(problems)[:5000])
    staged[outcome] = {'model': name, 'version': version.version, 'run_id': run.info.run_id, **holdout, 'problems': problems}
failed = {o: r['problems'] for o, r in staged.items() if r['problems']}
# Confirm every challenger passed before any alias moves.
assert not failed, f'Promotion check failed {failed}: champion was not moved'

# COMMAND ----------

## Move `champion` for every outcome together; if any move fails, put the earlier champions back
def current_champion(name):
    """The version that holds `champion` now, or None when the model has no champion (any other error stops the notebook)."""
    aliases = client.get_registered_model(name).aliases or {}
    if not isinstance(aliases, dict):  # Some MLflow versions list alias objects instead of a mapping
        aliases = {a.alias: a.version_num for a in aliases}
    version = aliases.get('champion')
    return None if version is None else str(version)


before = {o: current_champion(r['model']) for o, r in staged.items()}
try:
    for outcome, r in staged.items():
        client.set_registered_model_alias(r['model'], 'champion', r['version'])
        client.set_model_version_tag(r['model'], r['version'], 'promoted_by', '2_register_champion')
except Exception as err:
    not_restored = []
    for outcome, version in before.items():  # Try every restore, even if one fails
        name = staged[outcome]['model']
        try:
            if version is not None:
                client.set_registered_model_alias(name, 'champion', version)
            elif current_champion(name) is not None:
                client.delete_registered_model_alias(name, 'champion')
        except Exception as restore_err:
            not_restored.append(f'{outcome} (should be {version}): {restore_err}')
    raise RuntimeError(f'champion move failed ({err}); earlier champions restored'
                       + (f' except {not_restored}: set these by hand before scoring' if not_restored else '')) from err
for outcome, r in staged.items():
    with mlflow.start_run(run_id=r['run_id']):
        mlflow.set_tags({'promotion': 'champion', 'previous_champion': str(before[outcome])})
print(json.dumps({o: {**r, 'previous_champion': before[o]} for o, r in staged.items()}, indent=2, default=str))
