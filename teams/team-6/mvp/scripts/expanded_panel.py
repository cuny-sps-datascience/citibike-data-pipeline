"""Prepare an operation-supported next-hour cohort from the published Manhattan panel."""

from datetime import datetime, timedelta, timezone
from functools import reduce
from operator import and_

from pyspark.sql import Window, functions as F, types as T

from mvp_data import WEATHER_FEATURES, ZONE
from next_hour import NEXT_HOUR

PANEL_ROOT = "/Volumes/citibike_project/team_6/inputs/historical_station_panels/20261027T015443Z-80ae1edf"
PANEL_KEYS = ["station_id", "origin_utc", "target_hour_utc"]
STATION_HOUR = ["station_id", "target_hour_utc"]
WEATHER_KEY = ["weather_request_class", "dataset_build_id"]
REQUEST_COORDINATES = ["request_latitude", "request_longitude"]


def reject_rows(frame, condition, message):
    if frame.where(condition).limit(1).collect():
        raise ValueError(message)


def unique_keys(frame, keys, message):
    reject_rows(frame.groupBy(*keys).count(), F.col("count") > 1, message)


def require_trip_ids(frame):
    if not isinstance(frame.schema["station_id"].dataType, T.StringType):
        raise ValueError("Trip station IDs must be strings.")


def next_hour_source(spark, root, name):
    frame = spark.read.parquet(f"{root}/{name}")
    require_trip_ids(frame)
    return frame.where(F.col("horizon") == NEXT_HOUR)


def station_crosswalk(spark, root):
    stations = spark.read.parquet(f"{root}/station_crosswalk.parquet").select(
        "station_id", "station_uuid", "station_name", *WEATHER_KEY,
    )
    require_trip_ids(stations)
    nonempty = reduce(and_, (F.length(F.trim(col)) > 0 for col in (
        "station_id", "station_uuid", "station_name", "dataset_build_id",
    )))
    reject_rows(
        stations, ~F.coalesce(nonempty, F.lit(False)) | F.col("weather_request_class").isNull(),
        "Station crosswalk contains an incomplete identity or weather class.",
    )
    for key in ("station_id", "station_uuid"):
        unique_keys(stations, [key], f"Station crosswalk has a duplicate {key}.")
    return stations


def weather_features(source):
    fields = [
        "station_uuid", "issue_cutoff_utc", "model_split", "weather_request_class",
        "weather_dataset_build_id", "weather_source_origin_utc", "weather_target_hour_utc",
        "selected_run_available_utc", "weather_forecast_has_missing", "weather_eligible",
        *WEATHER_FEATURES,
    ]
    frame = source.select(*PANEL_KEYS, *fields)
    complete = reduce(and_, (
        F.col(col).isNotNull() & ~F.isnan(col) & (F.abs(F.col(col)) != float("inf"))
        for col in WEATHER_FEATURES
    ))
    timely = (
        (F.col("weather_target_hour_utc") == F.col("target_hour_utc"))
        & (F.col("weather_source_origin_utc") == F.expr("origin_utc - INTERVAL 1 HOUR"))
        & (F.col("selected_run_available_utc") < F.col("issue_cutoff_utc"))
        & ~F.col("weather_forecast_has_missing")
    )
    return frame.withColumn("weather_eligible", F.coalesce(F.col("weather_eligible") & timely & complete, F.lit(False)))


def supported_labels(source, operation_evidence):
    frame = source.select(
        *PANEL_KEYS, "departures", "label_available_at_utc", "conditional_operation_supported",
        "historical_operation_verified",
    )
    if operation_evidence is None:
        frame = frame.withColumn("operation_verified_at_utc", F.lit(None).cast("timestamp"))
    else:
        evidence = operation_evidence.select(*STATION_HOUR, "operation_verified_at_utc")
        require_trip_ids(evidence)
        if any(not isinstance(evidence.schema[c].dataType, T.TimestampType) for c in STATION_HOUR[1:] + [
            "operation_verified_at_utc",
        ]):
            raise ValueError("Operation evidence times must be UTC Spark timestamps.")
        reject_rows(
            evidence, F.col("station_id").isNull() | (F.length(F.trim("station_id")) == 0)
            | F.col("target_hour_utc").isNull() | (F.col("target_hour_utc") != F.date_trunc("hour", "target_hour_utc"))
            | F.col("operation_verified_at_utc").isNull()
            | (F.col("operation_verified_at_utc") < F.expr("target_hour_utc + INTERVAL 1 HOUR")),
            "Operation evidence requires a station, target hour, and verification after the hour ends.",
        )
        unique_keys(evidence, STATION_HOUR, "Operation evidence repeats a station and hour.")
        frame = frame.join(evidence, STATION_HOUR, "left")

    native_operation = (
        F.coalesce(F.col("conditional_operation_supported"), F.lit(False))
        | F.coalesce(F.col("historical_operation_verified"), F.lit(False))
    )
    target_local = F.from_utc_timestamp("target_hour_utc", ZONE)
    ambiguous = target_local.isin(
        F.from_utc_timestamp(F.expr("target_hour_utc - INTERVAL 1 HOUR"), ZONE),
        F.from_utc_timestamp(F.expr("target_hour_utc + INTERVAL 1 HOUR"), ZONE),
    )
    count = F.col("departures")
    known = ~ambiguous & ((count > 0) | ((count == 0) & native_operation))
    return (
        frame.withColumn("departures", F.when(known, count))
        .withColumn("operation_verified_at_utc", F.when(~native_operation, F.col("operation_verified_at_utc")))
        .withColumn("label_eligible", F.col("departures").isNotNull() & (
            native_operation | F.col("operation_verified_at_utc").isNotNull()
        ))
    )


def attach_release_receipts(labels, release_receipts):
    receipts = release_receipts.select("target_month", "label_available_at_utc")
    if not isinstance(receipts.schema["label_available_at_utc"].dataType, T.TimestampType):
        raise ValueError("Release receipts must have UTC Spark timestamps.")
    valid_month = F.col("target_month").rlike(r"^\d{4}-(0[1-9]|1[0-2])$")
    first_day = F.when(valid_month, F.concat(F.col("target_month"), F.lit("-01")).cast("date"))
    month_end = F.to_utc_timestamp(F.add_months(first_day, 1).cast("timestamp"), ZONE)
    reject_rows(
        receipts, ~F.coalesce(valid_month & (F.col("label_available_at_utc") >= month_end), F.lit(False)),
        "Release receipts require a target month and availability after that New York month ends.",
    )
    unique_keys(receipts, ["target_month"], "Release receipts must be unique by target month.")
    month = F.date_format(F.from_utc_timestamp("target_hour_utc", ZONE), "yyyy-MM")
    return (
        labels.withColumnRenamed("label_available_at_utc", "assumed_label_available_at_utc")
        .withColumn("target_month", month).join(F.broadcast(receipts), "target_month", "left").drop("target_month")
    )


def mature_training_rows(labels, cutoff):
    completed = F.col("target_hour_utc") <= F.lit(cutoff - timedelta(hours=1))
    evidence_mature = F.col("operation_verified_at_utc").isNull() | (
        F.col("operation_verified_at_utc") < F.lit(cutoff)
    )
    return labels.where(
        completed & F.col("label_eligible") & evidence_mature & (F.col("label_available_at_utc") < F.lit(cutoff))
    )


def target_local_day():
    return F.to_date(F.from_utc_timestamp("target_hour_utc", ZONE))


def cohort_rank(features, train, stations, max_stations, min_labeled_days):
    matching_weather = features.where(F.col("weather_eligible")).select(*PANEL_KEYS)
    support = (
        train.join(matching_weather, PANEL_KEYS, "left_semi")
        .groupBy("station_id").agg(
            F.countDistinct(target_local_day()).alias("training_labeled_days"),
            F.count("*").alias("training_label_rows"),
            F.avg("departures").alias("training_mean_departures"),
        ).where(F.col("training_labeled_days") >= min_labeled_days)
        .join(F.broadcast(stations), "station_id")
    )
    # Interleave operation-supported stations across departure-volume quartiles.
    quartile = Window.orderBy("training_mean_departures", "station_id")
    within_quartile = Window.partitionBy("_volume_quartile").orderBy(
        F.desc("training_labeled_days"), F.desc("training_label_rows"), "station_id",
    )
    return (
        support.withColumn("_volume_quartile", F.ntile(4).over(quartile))
        .withColumn("_volume_rank", F.row_number().over(within_quartile))
        .orderBy("_volume_rank", "_volume_quartile").limit(max_stations)
        .drop("_volume_rank", "_volume_quartile")
    )


def request_coordinates(stations, weather_classes):
    lat, lon = (F.col(c) for c in REQUEST_COORDINATES)
    valid = F.coalesce(lat.between(-90, 90) & lon.between(-180, 180), F.lit(False))
    selected_keys = stations.select(*WEATHER_KEY).distinct()
    coordinates = (
        weather_classes.select(*WEATHER_KEY, *REQUEST_COORDINATES)
        .join(F.broadcast(selected_keys), WEATHER_KEY, "left_semi")
        .groupBy(*WEATHER_KEY).agg(
            F.count_if(~valid).alias("_invalid_coords"),
            (F.max(lat) - F.min(lat)).alias("_latitude_spread"),
            (F.max(lon) - F.min(lon)).alias("_longitude_spread"),
            F.min(F.struct(lat, lon)).alias("_request_coordinates"),
        )
    )
    mapped = stations.join(coordinates, WEATHER_KEY, "left")
    reject_rows(
        mapped, F.col("_request_coordinates").isNull() | (F.col("_invalid_coords") > 0),
        "A selected station lacks valid archive request coordinates for its weather class and build.",
    )
    # Producer files encode the same request location with two decimal precisions.
    reject_rows(
        mapped, (F.col("_latitude_spread") > 1e-8) | (F.col("_longitude_spread") > 1e-8),
        "A selected weather class maps to multiple archive request locations.",
    )
    return mapped.select(*stations.columns, "_request_coordinates.*")


def selected_rows(features, labels, stations, selected_ids):
    selected = F.col("station_id").isin(selected_ids)
    predictors = features.where(selected).withColumn("_feature_present", F.lit(True))
    outcomes = labels.where(selected).withColumn("_label_present", F.lit(True))
    frame = predictors.join(outcomes, PANEL_KEYS, "full")
    crosswalk = stations.select(
        "station_id", "station_name", F.col("station_uuid").alias("_station_uuid"),
        F.col("weather_request_class").alias("_weather_class"), F.col("dataset_build_id").alias("_weather_build"),
    )
    frame = frame.join(F.broadcast(crosswalk), "station_id", "left")
    key_match = (
        F.col("_feature_present") & F.col("_label_present")
        & (F.col("target_hour_utc") == F.expr("origin_utc + INTERVAL 1 HOUR"))
        & (F.col("issue_cutoff_utc") == F.expr("origin_utc - INTERVAL 5 MINUTES"))
        & (F.col("station_uuid") == F.col("_station_uuid"))
        & (F.col("weather_request_class") == F.col("_weather_class"))
    )
    archive_match = F.col("weather_target_hour_utc").isNull() | (
        (F.col("weather_target_hour_utc") == F.col("target_hour_utc"))
        & (F.col("weather_dataset_build_id") == F.col("_weather_build"))
    )
    reject_rows(
        frame, ~F.coalesce(key_match & archive_match, F.lit(False)),
        "Selected panel rows have inconsistent feature, label, crosswalk, or archive timing keys.",
    )
    unique_keys(frame, STATION_HOUR, "Selected panel has duplicate station hours.")
    return frame.drop("_feature_present", "_label_present", "_station_uuid", "_weather_class", "_weather_build")


def prepare_expanded_panel(
    spark, panel_root=PANEL_ROOT, *, training_cutoff, max_stations=32, min_labeled_days=30,
    operation_evidence=None, weather_classes=None, release_receipts=None,
):
    """Return Spark DataFrames for modeling rows, station map, and monthly coverage.

    Set the cutoff by the first evaluation fold. The archive's release timestamps
    are conservative assumptions. Verified receipts replace them and leave unlisted
    months unavailable. Optional operation evidence supplies one timestamp
    per station and target hour when independent evidence of operation became
    available. It can qualify observed counts; absent counts remain unknown.
    """
    cutoff = datetime.fromisoformat(training_cutoff) if isinstance(training_cutoff, str) else training_cutoff
    if not isinstance(cutoff, datetime) or cutoff.utcoffset() is None:
        raise ValueError("The training cutoff must be a timestamp with a time zone.")
    if max_stations < 1 or min_labeled_days < 1:
        raise ValueError("Station and training day minimums must be positive.")
    if spark.conf.get("spark.sql.session.timeZone") not in ("UTC", "Etc/UTC", "+00:00", "Z"):
        raise ValueError("Set spark.sql.session.timeZone to UTC before loading the panel.")
    cutoff = cutoff.astimezone(timezone.utc)
    root = str(panel_root).rstrip("/")
    crosswalk = station_crosswalk(spark, root)
    features = weather_features(next_hour_source(spark, root, "features"))
    labels = supported_labels(next_hour_source(spark, root, "labels"), operation_evidence)
    if release_receipts is not None:
        labels = attach_release_receipts(labels, release_receipts)
    no_cohort = (
        f"No stations meet {min_labeled_days} operation-supported, weather-eligible, label-mature training days "
        f"before {cutoff.isoformat()}. Check release coverage and supply independent operating-hour evidence."
    )
    train = mature_training_rows(labels, cutoff)
    candidates = (
        train.groupBy("station_id").agg(F.countDistinct(target_local_day()).alias("label_days"))
        .where(F.col("label_days") >= min_labeled_days).select("station_id").collect()
    )
    if not candidates:
        raise ValueError(no_cohort)
    candidate_mask = F.col("station_id").isin([row.station_id for row in candidates])
    historical_weather = features.where(candidate_mask & (
        F.col("target_hour_utc") <= F.lit(cutoff - timedelta(hours=1))
    ))
    ranked = cohort_rank(historical_weather, train.where(candidate_mask), crosswalk, max_stations, min_labeled_days)
    rows = ranked.collect()
    if not rows:
        raise ValueError(no_cohort)
    station_ids = [row.station_id for row in rows]
    stations = spark.createDataFrame(rows, ranked.schema)
    frame = selected_rows(features, labels, stations, station_ids)
    if weather_classes is not None:
        stations = request_coordinates(stations, weather_classes)
    month = F.date_format(F.from_utc_timestamp("target_hour_utc", ZONE), "yyyy-MM")
    coverage = (
        frame.withColumn("target_month", month).groupBy("station_id", "target_month").agg(
            F.count("*").alias("panel_rows"),
            F.count("departures").alias("known_label_rows"),
            F.count_if(F.col("departures").isNull()).alias("unknown_label_rows"),
            F.count_if(F.col("label_eligible")).alias("operation_supported_label_rows"),
            F.count_if(F.col("departures") == 0).alias("supported_zero_rows"),
            F.count_if(F.col("weather_eligible")).alias("weather_eligible_rows"),
            F.count_if(F.col("label_eligible") & F.col("weather_eligible")).alias("matched_rows"),
        )
    )
    return frame, stations.drop("station_uuid", "dataset_build_id"), coverage
