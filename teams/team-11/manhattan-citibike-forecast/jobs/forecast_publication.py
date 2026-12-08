# Databricks notebook source
"""Publish one complete forecast origin and preserve any origin already issued."""

import re

from pyspark.sql import functions as F


def publish_fresh_origin(spark, table_name, forecasts):
    if not re.fullmatch(r"\w+\.\w+\.\w+", table_name):
        raise ValueError("Use a three-part table name.")
    keys = ["forecast_origin_utc", "target_hour_utc", "station_code", "forecast_horizon"]
    status = forecasts.agg(
        F.count("*").alias("rows"),
        F.countDistinct("forecast_origin_utc").alias("origins"),
        F.countDistinct(*keys).alias("unique_keys"),
    ).first()
    if not status.rows or status.origins != 1 or status.unique_keys != status.rows:
        raise ValueError("Expected one nonempty forecast origin with unique, complete keys.")
    destination_columns = spark.table(table_name).columns
    forecasts.select(*destination_columns).createOrReplaceTempView("forecast_origin_to_publish")
    spark.sql(f"""
        MERGE INTO {table_name} AS issued
        USING forecast_origin_to_publish AS pending
        ON issued.forecast_origin_utc = pending.forecast_origin_utc
        WHEN NOT MATCHED THEN INSERT *
    """)


def select_forecast_model(paired, active_model):
    """Route a paired scorer frame to the model chosen for this origin."""
    if active_model == "poisson":
        model_id, rentals = "issued_model_id", "issued_rentals"
    elif active_model == "tweedie":
        model_id, rentals = "candidate_id", "candidate_rentals"
    else:
        raise ValueError(f"Unsupported forecast model: {active_model}")
    return paired.withColumn("model_id", F.col(model_id)).withColumn("predicted_rentals", F.col(rentals))
