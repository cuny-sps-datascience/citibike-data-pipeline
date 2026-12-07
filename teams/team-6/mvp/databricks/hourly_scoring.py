"""Verify the scheduled scoring window and report durable forecast readback."""

import pandas as pd


def trigger_and_target(trigger_value, now):
    # Databricks defines the trigger timestamp in UTC. Its ISO representation
    # may omit an explicit offset, so localize that form to the documented zone.
    trigger = pd.Timestamp(trigger_value)
    if pd.isna(trigger):
        raise ValueError("Provide the Databricks job trigger timestamp for hourly scoring.")
    trigger = trigger.tz_localize("UTC") if trigger.tzinfo is None else trigger.tz_convert("UTC")
    target = trigger.floor("h") + pd.Timedelta(hours=1)
    if not trigger <= now < target:
        raise ValueError(
            f"Current issue time must be on or after job trigger {trigger.isoformat()} "
            f"and before the scheduled target {target.isoformat()}."
        )
    return trigger, target


def validate_scored_batch(predictions, station_ids, model_version, issue, target):
    if len(predictions) != len(station_ids) or set(predictions.station_id.astype(str)) != station_ids:
        raise ValueError("The hourly scoring result does not cover the exact release cohort.")
    if not predictions.model_version.astype(str).eq(model_version).all():
        raise ValueError("The scored model version differs from the pinned release.")
    if not predictions.issued_at_utc.eq(issue).all() or not predictions.target_hour_utc.eq(target).all():
        raise ValueError("The scored issue or target differs from the validated hourly batch.")


def saved_job_rows(spark, table, run_id, issue, target, model_version, trigger_type):
    from pyspark.sql import functions as F

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark.read.table(table).where(
        (F.col("target_hour_utc") == target.to_pydatetime())
        & (F.col("issued_at_utc") == issue.to_pydatetime())
        & (F.col("model_name") == "team6_volume_bundle")
        & (F.col("model_version") == model_version)
        & (F.col("job_run_id") == run_id)
        & (F.col("trigger_type") == trigger_type)
    ).select(
        "station_id", "station_name", "requested_model", "model_used", "predicted_departures",
        F.date_format("received_at_utc", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX").alias("received_at_utc"),
    ).collect()
