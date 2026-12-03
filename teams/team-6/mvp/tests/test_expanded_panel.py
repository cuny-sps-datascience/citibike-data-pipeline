import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from expanded_panel import prepare_expanded_panel
from mvp_data import WEATHER_FEATURES


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]").appName("Team 6 panel test")
        .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2").getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def panel(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("panel")
    station_ids = ("001.10", "002.00", "003.00")
    stations = [(sid, f"uuid-{sid}", f"Station {sid}", 30 + i, "build") for i, sid in enumerate(station_ids)]
    spark.createDataFrame(
        stations, "station_id string, station_uuid string, station_name string, weather_request_class int, "
                  "dataset_build_id string",
    ).write.parquet(str(root / "station_crosswalk.parquet"))
    available = datetime.fromisoformat("2025-05-15T00:00:00+00:00")
    hour = datetime.fromisoformat("2025-03-05T15:00:00+00:00")
    ambiguous = datetime.fromisoformat("2025-11-02T06:00:00+00:00")
    specs = [
        (0, hour, 2, 4, True, False),
        (0, hour + timedelta(hours=1), 2, 0, True, True),
        (0, ambiguous, 2, 6, True, False),
        (0, hour + timedelta(hours=2), 1, 9, True, False),
        (1, hour, 2, 2, False, False),
        (1, hour + timedelta(hours=1), 2, None, False, False),
        (1, hour + timedelta(hours=2), 2, 0, False, False),
        (2, hour, 2, 5, False, False),
    ]
    predictors, outcomes = [], []
    for station, target, horizon, count, operation, late_weather in specs:
        sid, uuid, _, class_id, build = stations[station]
        origin = target - timedelta(hours=horizon - 1)
        issue = origin - timedelta(minutes=5)
        weather_available = issue if late_weather else origin - timedelta(hours=3)
        keys = (sid, origin, target, horizon)
        predictors.append((
            *keys, uuid, issue, "train", class_id, build, origin - timedelta(hours=1), target,
            weather_available, False, True, 62.0, 0.0, 0.0, 0.0, 5.0,
        ))
        outcomes.append((*keys, count, available, operation, False))
    keys = "station_id string, origin_utc timestamp, target_hour_utc timestamp, horizon smallint"
    features = (
        keys + ", station_uuid string, issue_cutoff_utc timestamp, model_split string, weather_request_class int, "
        "weather_dataset_build_id string, weather_source_origin_utc timestamp, weather_target_hour_utc timestamp, "
        "selected_run_available_utc timestamp, weather_forecast_has_missing boolean, weather_eligible boolean, "
        + ", ".join(f"{column} float" for column in WEATHER_FEATURES)
    )
    labels = keys + ", departures bigint, label_available_at_utc timestamp, conditional_operation_supported boolean, "
    labels += "historical_operation_verified boolean"
    spark.createDataFrame(predictors, features).write.parquet(str(root / "features"))
    spark.createDataFrame(outcomes, labels).write.parquet(str(root / "labels"))
    independent = spark.createDataFrame(
        [("002.00", hour + timedelta(hours=i), available) for i in range(3)],
        "station_id string, target_hour_utc timestamp, operation_verified_at_utc timestamp",
    )
    weather_classes = spark.createDataFrame(
        [(30, "build", 40.7237520845, -73.9769682742),
         (30, "build", 40.7237520845199, -73.97696827423096), (31, "build", 40.7, -74.0)],
        "weather_request_class int, dataset_build_id string, request_latitude double, request_longitude double",
    )
    return root, independent, weather_classes


def test_expansion_preserves_label_and_forecast_exclusions(spark, panel):
    root, independent, weather_classes = panel
    frame, stations, coverage = prepare_expanded_panel(
        spark, root, training_cutoff="2025-06-01T00:00:00Z", min_labeled_days=1,
        operation_evidence=independent, weather_classes=weather_classes,
    )
    cohort = {row.station_id: row for row in stations.collect()}
    assert set(cohort) == {"001.10", "002.00"}
    assert cohort["001.10"].request_latitude == 40.7237520845
    assert cohort["002.00"].training_labeled_days == 1
    rows = frame.select("station_id", "departures", "label_eligible", "weather_eligible").collect()
    assert len(rows) == 6
    assert ("001.10", None, False, True) in rows  # Repeated local hour
    assert ("001.10", 0, True, False) in rows  # Observed zero with forecast at cutoff
    assert ("002.00", 2, True, True) in rows
    assert rows.count(("002.00", None, False, True)) == 2  # Missing count and unsupported zero
    counts = {(row.station_id, row.target_month): row for row in coverage.collect()}
    assert counts["002.00", "2025-03"].matched_rows == 1
    assert counts["002.00", "2025-03"].unknown_label_rows == 2


def test_verified_release_controls_cohort_cutoff(spark, panel):
    root, _, _ = panel
    receipts = spark.createDataFrame(
        [("2025-03", datetime.fromisoformat("2025-06-01T00:00:00+00:00"))],
        "target_month string, label_available_at_utc timestamp",
    )
    with pytest.raises(ValueError, match="No stations meet"):
        prepare_expanded_panel(
            spark, root, training_cutoff="2025-06-01T00:00:00Z", min_labeled_days=1,
            release_receipts=receipts,
        )
