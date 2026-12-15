# Databricks notebook source
# MAGIC %md
# MAGIC # Team 3: train the bike and dock models and register them as `challenger`
# MAGIC Can be run by hand or as a job. Each run:
# MAGIC 1. reads station status and station information for the 100 cohort stations on the training and holdout dates (never October 5–11, 2026, the reserved test week);
# MAGIC 2. builds the examples with the approved definitions in `team3_features.py`: usable readings, 15- and 30-minute warm-up, a shortage 60 minutes later;
# MAGIC 3. sorts the examples by poll time, then station, and fits histogram gradient boosting with the approved settings, one model for bikes and one for open docks; the bike model also uses the July trip profiles (`0_build_july_profiles`);
# MAGIC 4. uses the readings available in the window (it records the first and last reading it used) and checks, before fitting anything, that training and holdout rows exist with both classes for **both** outcomes; logs parameters, data windows, holdout metrics, a signature and an input example to MLflow; registers both models, and only when both are registered moves the alias `challenger` to them. The ACS rows (and, for bikes, the July trip profiles) for every station (2,526) are stored with the model so it can score any station.
# MAGIC
# MAGIC If a step fails: a failed preflight writes nothing; a failure while fitting or logging leaves MLflow runs but no registered version; a failure while registering the second model leaves the first as a new version without an alias. The `challenger` alias moves only at the very end, for both outcomes together.
# MAGIC
# MAGIC Moving a version to `champion` is a separate, manual step (`2_register_champion`).

# COMMAND ----------

## Packages and shared definitions
import json
import tempfile
from pathlib import Path

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
import sklearn
from mlflow import MlflowClient
from mlflow.models import infer_signature
from pyspark.sql import functions as F
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, log_loss, roc_auc_score

import team3_features as T

spark.conf.set('spark.sql.session.timeZone', 'UTC')
mlflow.set_registry_uri('databricks-uc')

# COMMAND ----------

## Job parameters (defaults are the class workspace values and the approved training window)
dbutils.widgets.text('status_table', 'citibike_project.citibike.silver_station_status')
dbutils.widgets.text('info_table', 'citibike_project.citibike.silver_station_info')
dbutils.widgets.text('acs_table', 'citibike_project.team_3.acs_station_features_500m_v1')
dbutils.widgets.text('trips_table', 'citibike_project.team_3.team3_july_profiles_v2')
dbutils.widgets.text('schema', 'citibike_project.team_3')
dbutils.widgets.text('experiment', '')  # Empty: the Team 3 experiment (team3_features.DEFAULT_EXPERIMENT)
dbutils.widgets.text('train_start', '2026-08-24')
dbutils.widgets.text('train_end', '2026-09-28')
dbutils.widgets.text('holdout_days', '7')
STATUS_TABLE, INFO_TABLE = dbutils.widgets.get('status_table'), dbutils.widgets.get('info_table')
ACS_TABLE, SCHEMA = dbutils.widgets.get('acs_table'), dbutils.widgets.get('schema')
TRIPS_TABLE = dbutils.widgets.get('trips_table')
NY = 'America/New_York'
TRAIN_START = pd.Timestamp(dbutils.widgets.get('train_start'), tz=NY).tz_convert('UTC')
TRAIN_END = pd.Timestamp(dbutils.widgets.get('train_end'), tz=NY).tz_convert('UTC')
HOLDOUT_END = TRAIN_END + pd.Timedelta(days=int(dbutils.widgets.get('holdout_days')))
CFG = json.loads(Path('config.json').read_text())
RESERVED = (pd.Timestamp('2026-10-05', tz=NY).tz_convert('UTC'), pd.Timestamp('2026-10-12', tz=NY).tz_convert('UTC'))
# Confirm the training and holdout dates never touch the reserved October 5-11 test week.
assert HOLDOUT_END <= RESERVED[0] or TRAIN_START >= RESERVED[1], 'Dates overlap the reserved test week'
# Confirm the holdout starts after training ends.
assert TRAIN_START < TRAIN_END < HOLDOUT_END
print({'train': (str(TRAIN_START), str(TRAIN_END)), 'holdout_end': str(HOLDOUT_END), 'status_table': STATUS_TABLE})

# COMMAND ----------

## Read the cohort, the ACS rows and the readings
cohort = pd.read_csv('inputs/cohort_v1.csv', dtype=str).station_id
# Confirm these are the approved 100 cohort stations.
assert T.cohort_fingerprint(cohort) == CFG['cohort_sha256'], 'Cohort file differs from the approved cohort'
areas = T.read_areas(CFG['areas_file'])
# Confirm the station-to-area file is the reviewed one.
assert T.cohort_fingerprint(areas.station_id) == CFG['areas_sha256'], 'Station area file differs from the reviewed file'
acs = spark.table(ACS_TABLE).select('station_id', *T.ACS_COLS).toPandas()
# Confirm one ACS row for every station the model may score (stored with the model).
assert acs.station_id.is_unique and set(acs.station_id) == set(areas.station_id), 'ACS rows do not match the station list'
print(f'{len(acs):,} ACS rows; {T.incomplete_acs_stations(acs)} stations have some missing ACS values (scored as missing, as in training)')
profiles = spark.table(TRIPS_TABLE).select(*T.TRIP_KEYS, *T.TRIP_COLS).toPandas()
# Confirm one July profile row for every station, weekday and hour (stored with the bike model).
T.check_profile_grid(profiles, areas.station_id)
no_trips = int(profiles.groupby('station_id')[T.TRIP_COLS[0]].apply(lambda s: s.isna().all()).sum())
print(f'{len(profiles):,} July profile rows; {no_trips} stations have no July trips (scored as missing)')
read_end = HOLDOUT_END  # Holdout labels stop 62.5 minutes earlier, so nothing later is needed
status_cols = T.STATUS_COLUMNS + [c for c in T.QUALITY_FLAGS if c in spark.table(STATUS_TABLE).columns]
status = (spark.table(STATUS_TABLE).where(F.col('station_id').isin(list(cohort)))
          .where((F.col('fetched_at') >= F.lit(TRAIN_START.to_pydatetime())) & (F.col('fetched_at') < F.lit(read_end.to_pydatetime())))
          .select(*status_cols).toPandas())
info = spark.table(INFO_TABLE).where(F.col('station_id').isin(list(cohort))).select('station_id', 'fetched_at', 'capacity').toPandas()
for frame in (status, info):
    frame['fetched_at'] = pd.to_datetime(frame.fetched_at, utc=True)
status['station_reported_at'] = pd.to_datetime(status.station_reported_at, utc=True)
# Confirm no reading from the reserved test week was read.
assert not status.fetched_at.between(*RESERVED, inclusive='left').any(), 'A reading from the reserved test week was read'
status = T.drop_flagged(status)
# Repeated readings for one station and poll: identical copies are dropped; readings that disagree are counted and resolved
# the same way every time (sort on every column, keep the last), so the arrival order of the rows cannot change the model
same_key = status.duplicated(['station_id', 'fetched_at'], keep=False)
conflicting_readings = int(status[same_key].drop_duplicates().duplicated(['station_id', 'fetched_at']).sum())
order = ['station_id', 'fetched_at'] + [c for c in status.columns if c not in ('station_id', 'fetched_at')]
status = status.sort_values(order, kind='stable', na_position='first').drop_duplicates(['station_id', 'fetched_at'], keep='last')
print(f'{len(status):,} readings, {status.station_id.nunique()} stations, {conflicting_readings} conflicting repeated readings resolved')
# The dates actually read (the status table may start after train_start); recorded with each model
DATA_FIRST, DATA_LAST = str(status.fetched_at.min()), str(status.fetched_at.max())
print(f'Readings from {DATA_FIRST} to {DATA_LAST}')

# COMMAND ----------

## Build examples with the approved definitions
df = T.add_warmup(T.usable(T.add_capacity(status, info)))
df = T.add_trip_profiles(T.add_station_time(T.add_acs(T.add_labels(df), acs)), profiles)
gap = T.HORIZON + pd.Timedelta(seconds=150)
# Rows in a fixed order (poll time, then station): the boosted trees depend on row order, so the same data always gives the same model
examples = df[df.both_ok & df.warm].sort_values(['fetched_at', 'station_id'], kind='stable').reset_index(drop=True)
# Confirm one example per station and poll, so the order is fully fixed.
assert not examples.duplicated(['fetched_at', 'station_id']).any(), 'Two examples share a station and poll time'
train = examples[examples.fetched_at < TRAIN_END - gap]
holdout = examples[(examples.fetched_at >= TRAIN_END) & (examples.fetched_at < HOLDOUT_END - gap)]
# Confirm no training label reaches into the holdout dates.
assert (train.target_at.max() + T.MATCH_TOLERANCE) < TRAIN_END
print(f'{len(train):,} training and {len(holdout):,} holdout examples')

# COMMAND ----------

## Preflight: both outcomes must have training and holdout rows with both classes before anything is fitted or written
rows = {}
for outcome, count in T.COUNT.items():
    label = f'{outcome}_label'
    rows[outcome] = (train[train[label].notna() & (train[count] > 0)], holdout[holdout[label].notna() & (holdout[count] > 0)])
problems = [f'{o} {part}' for o, (tr, ho) in rows.items() for part, frame in (('training', tr), ('holdout', ho))
            if not len(frame) or frame[f'{o}_label'].nunique() != 2]
# Confirm every outcome has usable training and holdout data; otherwise stop before any fit, run or registration.
assert not problems, f'Empty or one-class data, nothing fitted or registered: {problems}'

# COMMAND ----------

## Fit and log one model per outcome (no registration yet)
client = MlflowClient()
mlflow.set_experiment(dbutils.widgets.get('experiment') or T.default_experiment())
example_rows = T.model_input(holdout.head(5))
results, logged_models = {}, {}
for outcome, count in T.COUNT.items():
    label, features = f'{outcome}_label', T.features_for(outcome)
    tr, ho = rows[outcome]
    model = HistGradientBoostingClassifier(**T.HGB_SETTINGS).fit(tr[features], tr[label].astype(int))
    # Confirm the feature order and that column 1 is the shortage probability.
    assert list(model.feature_names_in_) == features and list(model.classes_) == [0, 1]
    with mlflow.start_run(run_name=f'team3 {outcome} hgb train') as run:
        mlflow.set_tags({'team': 'team-3', 'outcome': outcome, 'purpose': 'training', 'status_table': STATUS_TABLE,
                         'acs_table': ACS_TABLE, 'trips_table': TRIPS_TABLE if outcome == 'bike' else '', 'cohort_sha256': CFG['cohort_sha256'], 'areas_sha256': CFG['areas_sha256'], 'acs_incomplete_stations': str(T.incomplete_acs_stations(acs)),
                         'sklearn_version': sklearn.__version__})
        mlflow.log_params({**T.HGB_SETTINGS, 'features': ','.join(features), 'train_start': str(TRAIN_START),
                           'train_end': str(TRAIN_END), 'holdout_end': str(HOLDOUT_END), 'horizon_minutes': 60,
                           'train_rows': len(tr), 'train_shortages': int(tr[label].sum()),
                           'conflicting_repeated_readings': conflicting_readings,
                           'data_first_reading': DATA_FIRST, 'data_last_reading': DATA_LAST})
        p = model.predict_proba(ho[features])[:, 1]
        metrics = {'n_iter': int(model.n_iter_), 'holdout_rows': len(ho), 'holdout_shortages': int(ho[label].sum()),
                   'holdout_log_loss': log_loss(ho[label], p), 'holdout_auc': roc_auc_score(ho[label], p),
                   'holdout_average_precision': average_precision_score(ho[label], p)}
        mlflow.log_metrics(metrics)
        with tempfile.TemporaryDirectory() as tmp:
            # The classifier is saved in MLflow's own scikit-learn format (no joblib file) inside the registered model;
            # cloudpickle is MLflow's default on Databricks and is set here so every MLflow version saves it the same way.
            mlflow.sklearn.save_model(model, str(Path(tmp) / 'classifier'),
                                      serialization_format=mlflow.sklearn.SERIALIZATION_FORMAT_CLOUDPICKLE)
            acs.to_csv(Path(tmp) / 'acs_all_stations.csv', index=False)
            artifacts = {'classifier': str(Path(tmp) / 'classifier'), 'acs': str(Path(tmp) / 'acs_all_stations.csv')}
            if set(T.TRIP_COLS) <= set(features):
                profiles.to_csv(Path(tmp) / 'july_profiles_all_stations.csv.gz', index=False)
                artifacts['profiles'] = str(Path(tmp) / 'july_profiles_all_stations.csv.gz')
            wrapper = T.ShortageModel()
            info_logged = mlflow.pyfunc.log_model(
                **T.model_location(), python_model=wrapper, code_paths=['team3_features.py'], artifacts=artifacts,
                input_example=example_rows,
                signature=infer_signature(example_rows, np.zeros(len(example_rows))),
                pip_requirements=[f'scikit-learn=={sklearn.__version__}', 'pandas', 'numpy'])
        mlflow.set_tag('registration', 'pending')
    logged_models[outcome] = info_logged.model_uri
    results[outcome] = {'model': f"{SCHEMA}.{CFG['model_names'][outcome]}", 'run_id': run.info.run_id, **metrics}

# COMMAND ----------

## Register both models, then move `challenger` for both together
for outcome, uri in logged_models.items():
    results[outcome]['version'] = mlflow.register_model(uri, results[outcome]['model']).version
for outcome, r in results.items():
    client.set_registered_model_alias(r['model'], 'challenger', r['version'])
    client.set_model_version_tag(r['model'], r['version'], 'trained_through', str(TRAIN_END))
    with mlflow.start_run(run_id=r['run_id']):
        mlflow.set_tags({'registration': 'challenger', 'registered_model': r['model'], 'registered_version': str(r['version'])})
print(json.dumps(results, indent=2, default=str))
