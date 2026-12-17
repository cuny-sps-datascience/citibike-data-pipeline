# Databricks notebook source
# MAGIC %md
# MAGIC # Team 3: build the July trip profiles for every station (run once)
# MAGIC The bike model uses two July trip rates: the average number of trips that started and ended at the station in July 2026,
# MAGIC for each weekday and hour. This notebook builds them once for every station in the station-to-area file (2,526) and saves
# MAGIC them as a new table. Training reads that table and stores the profiles with the bike model. It:
# MAGIC 1. maps the trip-file station codes (`short_name`) to station IDs with the station information as of the training start
# MAGIC    (August 24, 2026); a code held by two stations is left out;
# MAGIC 2. downloads the public July 2026 Citi Bike trip archives (New York, and Jersey City with Hoboken) and checks that each is
# MAGIC    byte for byte the archive the model was developed with;
# MAGIC 3. counts departures and arrivals per station, weekday and hour. A station takes its counts from the New York archive;
# MAGIC    the Jersey City and Hoboken archive only fills stations with no New York trip, as in development, so no station is
# MAGIC    counted twice. The counts are divided by the number of those weekdays in July;
# MAGIC 4. writes `<schema>.team3_july_profiles_v2` (parameter `table_name`; use another name only for a test build). It never replaces an
# MAGIC    existing table: if the table already exists, for example on a retry after a failed MLflow step, the run passes only if the
# MAGIC    saved table holds exactly the profiles just built, and records that it reused it. (Version 1, built December 12, added
# MAGIC    both archives for every station and did not match the development profiles; it is kept, unused.)
# MAGIC 5. logs one MLflow run (the Team 3 experiment `/Shared/citibike_team3_mlflow`, like training and scoring), started before the table is
# MAGIC    written: the archive fingerprints and the as-of date as parameters, whether the table was written or reused as a tag, the
# MAGIC    station and trip counts as metrics, and the profiles as a logged dataset and file. A failed run still holds its parameters.
# MAGIC
# MAGIC A station with no July trip in either archive keeps missing rates; the boosting model treats them as missing, as in training.

# COMMAND ----------

## Packages and shared definitions
import hashlib
import io
import json
import re
import tempfile
import zipfile
from pathlib import Path
from urllib.request import Request, urlopen

import boto3
import mlflow
import pandas as pd
import pyarrow.parquet as pq
from botocore import UNSIGNED
from botocore.config import Config

import team3_features as T

# COMMAND ----------

## Job parameters (defaults are the class workspace values)
dbutils.widgets.text('schema', 'citibike_project.team_3')
dbutils.widgets.text('station_info_bucket', 'cuny-sps-citibike-archive')
dbutils.widgets.text('station_info_key', 'exports/station_info.parquet')
dbutils.widgets.text('as_of', '2026-08-24')
dbutils.widgets.text('table_name', 'team3_july_profiles_v2')  # A different name only for a test build
dbutils.widgets.text('experiment', '')  # Empty: the Team 3 experiment (team3_features.DEFAULT_EXPERIMENT)
SCHEMA = dbutils.widgets.get('schema')
TABLE = f"{SCHEMA}.{dbutils.widgets.get('table_name')}"
AS_OF = pd.Timestamp(dbutils.widgets.get('as_of'), tz='America/New_York').tz_convert('UTC')
CFG = json.loads(Path('config.json').read_text())
ARCHIVES = CFG['july_trip_archives']  # Main (New York) archive first
# Confirm the schema and table name are plain identifiers, so the write and the comment can touch only this table.
assert re.fullmatch(r'[A-Za-z_]\w*\.[A-Za-z_]\w*', SCHEMA) and re.fullmatch(r'[A-Za-z_]\w*', dbutils.widgets.get('table_name')), TABLE
EXISTS = spark.catalog.tableExists(TABLE)  # An existing table is compared, never replaced
print({'table': TABLE, 'already_exists': EXISTS, 'as_of': str(AS_OF), 'archives': list(ARCHIVES)})

# COMMAND ----------

## Stations and the trip-code mapping at the training start
areas = T.read_areas(CFG['areas_file'])
# Confirm the station-to-area file is the reviewed one.
assert T.cohort_fingerprint(areas.station_id) == CFG['areas_sha256'], 'Station area file differs from the reviewed file'
s3 = boto3.client('s3', region_name='us-west-2', config=Config(signature_version=UNSIGNED))
body = s3.get_object(Bucket=dbutils.widgets.get('station_info_bucket'), Key=dbutils.widgets.get('station_info_key'))['Body'].read()
info = pq.read_table(io.BytesIO(body), columns=['station_id', 'fetched_at', 'short_name']).to_pandas()
info['fetched_at'] = pd.to_datetime(info.fetched_at, utc=True)
short_to_id = {k: v for k, v in T.short_name_map(info, AS_OF).items() if v in set(areas.station_id)}
print(f'{len(short_to_id):,} of {len(areas):,} stations have a unique trip code as of {AS_OF:%Y-%m-%d %H:%M} UTC')

# COMMAND ----------

## Download each archive, check it and count the trips
counts_by_archive = []
rows_read = {}
for name, expected_sha in ARCHIVES.items():
    with tempfile.TemporaryDirectory() as tmp:
        path, digest = Path(tmp) / name, hashlib.sha256()
        with urlopen(Request('https://s3.amazonaws.com/tripdata/' + name, headers={'User-Agent': 'DATA622-Team3/1.0'}), timeout=120) as src, path.open('wb') as out:
            while chunk := src.read(8 * 1024 * 1024):
                out.write(chunk)
                digest.update(chunk)
        # Confirm the archive is byte for byte the one the model was developed with.
        assert digest.hexdigest() == expected_sha, f'{name} changed: {digest.hexdigest()}'
        rows_read[name], counts = 0, None
        with zipfile.ZipFile(path) as z:
            for member in [m for m in z.namelist() if m.lower().endswith('.csv') and not m.startswith('__MACOSX')]:
                with z.open(member) as f:
                    for block in pd.read_csv(f, usecols=['started_at', 'ended_at', 'start_station_id', 'end_station_id'],
                                             dtype=str, chunksize=500_000):
                        rows_read[name] += len(block)
                        c = T.count_trips(block, short_to_id)
                        counts = c if counts is None else counts.add(c, fill_value=0)
    counts_by_archive.append(counts)
    print(f'{name}: {rows_read[name]:,} trip records read, {counts.index.get_level_values("station_id").nunique():,} stations with trips')

# COMMAND ----------

## Build the profiles
counts = T.fill_from_later_archives(counts_by_archive)
profiles = T.build_profiles(counts.astype('int64'), areas.station_id)
missing = profiles[profiles[T.TRIP_COLS[0]].isna()].station_id.nunique()
# Confirm one row for every station, weekday and hour, and no other row.
T.check_profile_grid(profiles, areas.station_id)
summary = {'table': TABLE, 'rows': len(profiles), 'stations': profiles.station_id.nunique(),
           'stations_without_july_trips': int(missing), 'trip_records_read': rows_read}

# COMMAND ----------

## Save the table inside one MLflow run (the run starts first, so a failure leaves a record)
def same_profiles(saved, built):
    """True when two profile tables hold the same rows and values (missing rates equal), whatever their row order."""
    cols = T.TRIP_KEYS + T.TRIP_COLS
    tidy = lambda f: f[cols].astype({'station_id': str, 'trip_dow': 'int64', 'trip_hour': 'int64'}).sort_values(T.TRIP_KEYS).reset_index(drop=True)
    return tidy(saved).astype(tidy(built).dtypes.to_dict()).equals(tidy(built))


mlflow.set_experiment(dbutils.widgets.get('experiment') or T.default_experiment())
with mlflow.start_run(run_name='team3 build july profiles') as run:
    mlflow.set_tags({'team': 'team-3', 'purpose': 'build july profiles', 'table': TABLE, 'areas_sha256': CFG['areas_sha256'],
                     'table_status': 'not written yet'})
    mlflow.log_params({'as_of': str(AS_OF), 'station_info': dbutils.widgets.get('station_info_bucket') + '/' + dbutils.widgets.get('station_info_key'),
                       **{f'archive_{i}': name for i, name in enumerate(ARCHIVES)},
                       **{f'archive_{i}_sha256': sha for i, sha in enumerate(ARCHIVES.values())}})
    if EXISTS:
        # Confirm an existing table holds exactly these profiles; it is never replaced.
        assert same_profiles(spark.table(TABLE).toPandas(), profiles), f'{TABLE} exists with different profiles; choose a new table name'
        table_status = 'already existed with identical profiles (not rewritten)'
    else:
        spark.createDataFrame(profiles).write.saveAsTable(TABLE)
        spark.sql(f"COMMENT ON TABLE {TABLE} IS 'Team 3 July 2026 trip rates per station, weekday and hour (bike model input)'")
        table_status = 'written'
    mlflow.set_tag('table_status', table_status)
    mlflow.log_metrics({'rows': len(profiles), 'stations': profiles.station_id.nunique(), 'stations_with_trip_code': len(short_to_id),
                        'stations_without_july_trips': int(missing),
                        **{f'trip_records_read_{i}': n for i, n in enumerate(rows_read.values())}})
    mlflow.log_input(mlflow.data.from_pandas(profiles, name=TABLE), context='july_profiles')
    with tempfile.TemporaryDirectory() as tmp:
        profiles.to_csv(Path(tmp) / 'july_profiles_all_stations.csv.gz', index=False)
        mlflow.log_artifacts(tmp)
    summary.update({'table_status': table_status, 'mlflow_run_id': run.info.run_id})
print(json.dumps(summary, indent=2))
