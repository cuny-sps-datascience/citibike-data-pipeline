"""Persist frozen forecasts and load a bounded window for monitoring in Spark."""

import re
from uuid import uuid4

import pandas as pd

from mvp_data import WEATHER_FEATURES
from next_hour import issue_time

OUTCOME_KEY = ["station_id", "target_hour_utc"]
MODEL_KEY = ["model_name", "model_version"]
FORECAST_KEY = [*OUTCOME_KEY, "issued_at_utc", *MODEL_KEY]
FORECAST_SCHEMA = {
    "station_id": "STRING",
    "target_hour_utc": "TIMESTAMP",
    "issued_at_utc": "TIMESTAMP",
    "model_name": "STRING",
    "model_version": "STRING",
    "model_alias": "STRING",
    "bundle_version": "STRING",
    "estimator_family": "STRING",
    "station_name": "STRING",
    "weather_request_class": "BIGINT",
    "received_at_utc": "TIMESTAMP",
    "weather_source": "STRING",
    "requested_model": "STRING",
    "model_used": "STRING",
    "predicted_departures": "DOUBLE",
    "typical_departures": "DOUBLE",
    "relative_to_typical": "DOUBLE",
    "comparison_weight": "DOUBLE",
    **dict.fromkeys(WEATHER_FEATURES, "DOUBLE"),
}
FORECAST_COLUMNS = [*FORECAST_KEY, "model_used", "predicted_departures", "comparison_weight"]
JOB_FORECAST_SCHEMA = {
    "job_run_id": "STRING",
    "trigger_type": "STRING",
    "triggered_at_utc": "TIMESTAMP",
}
ACTUAL_COLUMNS = ["station_id", "hour_utc", "departures"]
VALUE_TYPES = {
    "STRING": str,
    "TIMESTAMP": lambda value: pd.Timestamp(value).to_pydatetime(),
    "BIGINT": int,
    "DOUBLE": float,
}


def normalize_predictions(predictions):
    if predictions[FORECAST_KEY].isna().any().any():
        raise ValueError("Forecast key columns must all have values.")
    timestamps = {
        column: pd.to_datetime(predictions[column], utc=True)
        for column in ("target_hour_utc", "issued_at_utc", "received_at_utc")
        if column in predictions
    }
    predictions = predictions.assign(
        station_id=predictions.station_id.astype(str),
        model_name=predictions.model_name.astype(str),
        model_version=predictions.model_version.astype(str),
        **timestamps,
    ).drop_duplicates()
    if predictions.duplicated(FORECAST_KEY).any():
        raise ValueError("The same forecast key has conflicting saved rows.")
    if not predictions.issued_at_utc.lt(predictions.target_hour_utc).all():
        raise ValueError("Each prediction must be issued before the target hour.")
    if "received_at_utc" in predictions and predictions.received_at_utc.gt(predictions.issued_at_utc).any():
        raise ValueError("Weather must be received by the prediction issue time.")
    return predictions


def table_identifier(name):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", name):
        raise ValueError("Use a Unity Catalog table name in the form catalog.schema.table.")
    return ".".join(f"`{part}`" for part in name.split("."))


def write_forecasts(spark, table_name, predictions):
    """Keep the first committed row for each forecast key, including during replay."""
    table = table_identifier(table_name)
    missing = sorted(set(FORECAST_COLUMNS).difference(predictions.columns))
    if missing:
        raise ValueError(f"Missing forecast columns: {', '.join(missing)}.")
    predictions = normalize_predictions(predictions)
    if predictions.empty:
        raise ValueError("There are no forecasts to write.")
    for column in ("target_hour_utc", "issued_at_utc"):
        if not predictions[column].eq(predictions[column].dt.floor("us")).all():
            raise ValueError(f"{column} exceeds Delta timestamp precision of microseconds.")
    schema = FORECAST_SCHEMA
    if set(JOB_FORECAST_SCHEMA).intersection(predictions.columns):
        if not set(JOB_FORECAST_SCHEMA).issubset(predictions.columns):
            raise ValueError("Scheduled forecasts require the job run ID, trigger type, and trigger time.")
        if predictions[list(JOB_FORECAST_SCHEMA)].isna().any().any():
            raise ValueError("Scheduled forecast job metadata must have values.")
        schema = {**FORECAST_SCHEMA, **JOB_FORECAST_SCHEMA}
    cols = ", ".join(f"{name} {kind}" for name, kind in schema.items())
    converters = [VALUE_TYPES[kind] for kind in schema.values()]
    records = [
        tuple(None if pd.isna(value) else convert(value) for value, convert in zip(row, converters))
        for row in predictions.reindex(columns=schema).itertuples(index=False, name=None)
    ]
    view = f"team6_forecasts_{uuid4().hex}"
    spark.createDataFrame(records, cols).createOrReplaceTempView(view)
    try:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({cols}) USING DELTA").collect()
        keys = " AND ".join(f"saved.{key} = batch.{key}" for key in FORECAST_KEY)
        fields = ", ".join(schema)
        values = ", ".join(f"batch.{name}" for name in schema)
        spark.sql(f"""
            MERGE INTO {table} AS saved
            USING {view} AS batch
            ON {keys}
                AND saved.target_hour_utc BETWEEN :first_target AND :last_target
            WHEN NOT MATCHED THEN INSERT ({fields}) VALUES ({values})
        """, args={
            "first_target": predictions.target_hour_utc.min().to_pydatetime(),
            "last_target": predictions.target_hour_utc.max().to_pydatetime(),
        }).collect()
    finally:
        spark.catalog.dropTempView(view)


def read_monitor_window(spark, predictions_table, start, end, outcomes_path="", outcomes_table="", *,
                        latest_as_of=None, model_version=""):
    """Read one half-open UTC target range and only the matching validated counts."""
    from pyspark.sql import functions as F

    start, end = issue_time(start), issue_time(end)
    if start >= end:
        raise ValueError("The target window end must be later than its start.")
    if outcomes_path and outcomes_table:
        raise ValueError("Choose either an outcomes Parquet path or an outcomes table.")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    start, end = start.to_pydatetime(), end.to_pydatetime()
    forecasts = spark.read.table(table_identifier(predictions_table)).where(
        (F.col("target_hour_utc") >= start) & (F.col("target_hour_utc") < end)
    )
    if model_version:
        forecasts = forecasts.where(F.col("model_version") == model_version)
    if latest_as_of is not None:
        from pyspark.sql import Window

        eligible = forecasts.where(F.col("issued_at_utc") <= issue_time(latest_as_of).to_pydatetime())
        forecasts = eligible.withColumn(
            "_latest_issue", F.max("issued_at_utc").over(Window.partitionBy(*MODEL_KEY)),
        ).where(F.col("issued_at_utc") == F.col("_latest_issue")).drop("_latest_issue")
    predictions = forecasts.toPandas()
    actuals = None
    if not predictions.empty and (outcomes_path or outcomes_table):
        observed = (
            spark.read.table(table_identifier(outcomes_table)) if outcomes_table
            else spark.read.parquet(outcomes_path)
        )
        keys = forecasts.select(
            "station_id", F.col("target_hour_utc").alias("hour_utc")
        ).distinct()
        actuals = observed.select(*ACTUAL_COLUMNS).where(
            (F.col("hour_utc") >= start) & (F.col("hour_utc") < end)
        ).withColumn("station_id", F.col("station_id").cast("string")).join(
            keys, ["station_id", "hour_utc"], "left_semi",
        ).toPandas()
    return predictions, actuals
