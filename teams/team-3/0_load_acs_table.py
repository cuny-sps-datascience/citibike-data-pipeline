# Databricks notebook source
# MAGIC %md
# MAGIC # Team 3: load the neighborhood (ACS) rows for every station (run once)
# MAGIC Both models use six ACS 2020–2024 measures within 500 m of each station. Training reads them from a table and stores them
# MAGIC inside the registered model, so scoring needs only the status tables. This notebook creates that table
# MAGIC from the reviewed file on the branch:
# MAGIC 1. reads `inputs/acs_station_features_500m_v1.csv` and stops unless the file matches its fingerprint in `config.json` and has
# MAGIC    exactly one row for every station in the station-to-area file (2,526). For the 100 training stations the values equal the
# MAGIC    inputs of the approved models (within 7.3e-12); the file is the one published in the class bucket under
# MAGIC    `contributions/team-3/acs/2020-2024/station_features_500m/v1/`;
# MAGIC 2. writes `<schema>.acs_station_features_500m_v1` (parameter `table_name`; another name only for a test load). It never replaces
# MAGIC    an existing table: if the table already exists, the run passes only if it holds exactly these rows, and records that it reused it;
# MAGIC 3. logs one MLflow run, started before the table is written: the file fingerprint as a parameter, whether the table was written or
# MAGIC    reused as a tag, row counts as metrics, and the rows as a logged dataset.
# MAGIC
# MAGIC Four stations have some missing ACS values; they stay missing, and the models treat them as missing, as in training.

# COMMAND ----------

## Packages and shared definitions
import json
import re
from pathlib import Path

import mlflow

import team3_features as T

# COMMAND ----------

## Job parameters (defaults are the class workspace values)
dbutils.widgets.text('schema', 'citibike_project.team_3')
dbutils.widgets.text('table_name', 'acs_station_features_500m_v1')  # A different name only for a test load
dbutils.widgets.text('experiment', '')  # Empty: the Team 3 experiment (team3_features.DEFAULT_EXPERIMENT)
SCHEMA = dbutils.widgets.get('schema')
TABLE = f"{SCHEMA}.{dbutils.widgets.get('table_name')}"
# Confirm the schema and table are plain names, so nothing else can be written.
assert re.fullmatch(r'[A-Za-z_]\w*\.[A-Za-z_]\w*', SCHEMA) and re.fullmatch(r'[A-Za-z_]\w*', dbutils.widgets.get('table_name')), TABLE
CFG = json.loads(Path('config.json').read_text())
EXISTS = spark.catalog.tableExists(TABLE)  # An existing table is compared, never replaced
print({'table': TABLE, 'already_exists': EXISTS})

# COMMAND ----------

## Read and check the reviewed ACS file
areas = T.read_areas(CFG['areas_file'])
# Confirm the station-to-area file is the reviewed one.
assert T.cohort_fingerprint(areas.station_id) == CFG['areas_sha256'], 'Station area file differs from the reviewed file'
# Confirm the ACS file is the reviewed one and covers exactly the stations the model scores.
acs = T.read_acs(CFG['acs_file'], CFG['acs_sha256'], areas.station_id)
print(f'{len(acs):,} ACS rows; {T.incomplete_acs_stations(acs)} stations have some missing ACS values')

# COMMAND ----------

## Save the table inside one MLflow run (the run starts first, so a failure leaves a record)
mlflow.set_experiment(dbutils.widgets.get('experiment') or T.default_experiment())
with mlflow.start_run(run_name='team3 load acs table') as run:
    mlflow.set_tags({'team': 'team-3', 'purpose': 'load acs table', 'table': TABLE, 'areas_sha256': CFG['areas_sha256'],
                     'table_status': 'not written yet'})
    mlflow.log_params({'acs_file': CFG['acs_file'], 'acs_sha256': CFG['acs_sha256']})
    if EXISTS:
        # Confirm an existing table holds exactly these rows; it is never replaced.
        assert T.same_acs(spark.table(TABLE).toPandas(), acs), f'{TABLE} exists with different rows; choose a new table name'
        table_status = 'already existed with identical rows (not rewritten)'
    else:
        spark.createDataFrame(acs).write.saveAsTable(TABLE)
        spark.sql(f"COMMENT ON TABLE {TABLE} IS 'Team 3 ACS 2020-2024 measures within 500 m of each station (model input; file SHA-256 {CFG['acs_sha256'][:12]})'")
        table_status = 'written'
    # Confirm the saved table reads back identical to the file.
    assert T.same_acs(spark.table(TABLE).toPandas(), acs), 'Saved table differs from the file'
    mlflow.set_tag('table_status', table_status)
    mlflow.log_metrics({'rows': len(acs), 'stations_with_missing_values': T.incomplete_acs_stations(acs)})
    mlflow.log_input(mlflow.data.from_pandas(acs, name=TABLE), context='acs_rows')
print(json.dumps({'table': TABLE, 'rows': len(acs), 'table_status': table_status, 'mlflow_run_id': run.info.run_id}, indent=2))
