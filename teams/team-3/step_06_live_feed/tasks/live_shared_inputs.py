# Databricks notebook source
# MAGIC %md
# MAGIC # Live feed shared inputs: S3 access and the pinned ACS file
# MAGIC Every live feed notebook includes this one with `%run`. It opens the class S3 bucket with keys from the Databricks secret scope and reads the neighborhood (ACS) inputs straight from the published S3 file. Before any value is used, the file's bytes and contents are checked against the fingerprints in `inputs/live_config_v2.json (version 1 until the nearby model IDs are added)`, so training, scoring and the dashboard always use the same ACS values.

# COMMAND ----------

## Packages and S3 settings
import hashlib, io  # File fingerprints and in-memory parquet
import boto3, pandas as pd  # S3 client and tables

SECRET_SCOPE, BUCKET = 'citibike-team3-secrets', 'cuny-sps-citibike-archive'  # Keys are read at run time and never printed


def s3_client():
    """Open the class bucket with the team's keys from the Databricks secret scope."""
    return boto3.client('s3', aws_access_key_id=dbutils.secrets.get(SECRET_SCOPE, 'aws_access_key_id'),
                        aws_secret_access_key=dbutils.secrets.get(SECRET_SCOPE, 'aws_secret_access_key'), region_name='us-west-2')


def acs_source(config):
    """Return the S3 address of the pinned ACS file, recorded with each score."""
    return f"s3://{BUCKET}/{config['acs_s3_key']}"

# COMMAND ----------

## Read the pinned ACS file and check it before use
def acs_from_bytes(body, config):
    """Check the downloaded ACS file against the run configuration and return it sorted by station."""
    # Confirm these are the exact bytes published on November 24, not a later replacement.
    assert hashlib.sha256(body).hexdigest() == config['acs_sha256'], 'ACS file differs from the pinned file'
    frame = pd.read_parquet(io.BytesIO(body)).sort_values('station_id').reset_index(drop=True)
    # Confirm one row per station and the recorded number of stations.
    assert len(frame) == config['acs_rows'] and frame.station_id.is_unique, 'ACS station rows differ'
    # Confirm the values and column types match the fingerprint recorded when the version was pinned.
    content = hashlib.sha256(pd.util.hash_pandas_object(frame, index=False).values.tobytes()).hexdigest()
    assert content == config['acs_content_sha256'], 'ACS content differs'
    return frame


def load_acs_from_s3(s3, config):
    """Download the pinned ACS file from the class bucket and check it."""
    return acs_from_bytes(s3.get_object(Bucket=BUCKET, Key=config['acs_s3_key'])['Body'].read(), config)
