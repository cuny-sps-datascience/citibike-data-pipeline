# Databricks notebook source
# MAGIC %md
# MAGIC # Score next-hour station demand
# MAGIC A staged release defaults to its pinned model bundle. Clear the bundle path to score a registry alias or version.

# COMMAND ----------

# MAGIC %pip install -r ../requirements-databricks.txt

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import json
from pathlib import Path
import sys

import pandas as pd

MVP_ROOT = Path.cwd().parent
sys.path[:0] = [str(MVP_ROOT / "scripts"), str(MVP_ROOT / "databricks")]
from forecast_registry import MODEL_NAME, forecast_request, load_registered
from forecast_storage import table_identifier, write_forecasts
from hourly_scoring import saved_job_rows, trigger_and_target, validate_scored_batch
from live_weather import collect_forecasts, forecast_locations, save_forecasts
from next_hour import issue_time, score_next_hour
from published_forecast import publish_verified_forecast

release_path = MVP_ROOT / "databricks" / "release.json"
release = json.loads(release_path.read_text()) if release_path.is_file() else {}
dbutils.widgets.text("model_dir", release.get("model_dir", ""), "Saved model bundle directory (clear for registry)")
dbutils.widgets.text("registered_model", MODEL_NAME, "Unity Catalog registered model")
dbutils.widgets.dropdown("model_alias", "champion", ["champion", "challenger"], "Registry alias")
dbutils.widgets.text("model_version", "", "Optional exact registry version")
dbutils.widgets.text("artifact_root", release.get(
    "artifact_root", "/Volumes/workspace/citibike_3h/exports/team6_next_hour",
), "Output root")
dbutils.widgets.text("predictions_table", "", "Optional forecasts Delta table (catalog.schema.table)")
dbutils.widgets.text("station_id", "", "Trip station ID (blank scores all stations)")
dbutils.widgets.dropdown("mode", "both", ["both", "calendar", "weather"], "Model inputs")
dbutils.widgets.text("weather_snapshot", "", "Optional staged forecast Parquet")
dbutils.widgets.text("issued_at_utc", "", "Optional original issue timestamp for replay")
dbutils.widgets.text("release_id", "", "Pinned hourly job release")
dbutils.widgets.text("scheduled_trigger_utc", "", "Databricks job trigger time")
dbutils.widgets.text("job_trigger_type", "", "Databricks job trigger type")
dbutils.widgets.text("job_run_id", "", "Databricks job run ID")
dbutils.widgets.text("expected_model_version", "", "Pinned hourly bundle version")
dbutils.widgets.text("expected_station_count", "", "Expected hourly cohort size")
dbutils.widgets.text("published_forecast_path", "", "Optional latest scheduled forecast JSON path")

model_path = dbutils.widgets.get("model_dir").strip()
output_path = dbutils.widgets.get("artifact_root").strip()
if not (model_path or output_path).startswith("/Volumes/"):
    raise ValueError("Set the model or output directory to a writable Unity Catalog volume.")
model_version = dbutils.widgets.get("model_version").strip()
predictions_table = dbutils.widgets.get("predictions_table").strip()
if predictions_table:
    table_identifier(predictions_table)
replay = dbutils.widgets.get("issued_at_utc").strip()
as_of = issue_time(replay).floor("us") if replay else None
if as_of is not None:
    if as_of > pd.Timestamp.now(tz="UTC"):
        raise ValueError("The forecast issue time cannot be in the future.")
    if not (model_path or model_version):
        raise ValueError("Replay requires the original model bundle or an exact registry version.")

mode = dbutils.widgets.get("mode")
station_id = dbutils.widgets.get("station_id").strip()
weather_snapshot = dbutils.widgets.get("weather_snapshot").strip()
release_id = dbutils.widgets.get("release_id").strip()
scheduled_trigger = dbutils.widgets.get("scheduled_trigger_utc").strip()
job_trigger_type = dbutils.widgets.get("job_trigger_type").strip()
job_run_id = dbutils.widgets.get("job_run_id").strip()
expected_version = dbutils.widgets.get("expected_model_version").strip()
expected_station_count = dbutils.widgets.get("expected_station_count").strip()
published_forecast_path = dbutils.widgets.get("published_forecast_path").strip()
hourly_job = bool(any((release_id, scheduled_trigger, job_trigger_type, job_run_id,
                       expected_version, expected_station_count)))
target = None
if hourly_job:
    if not all((release_id, scheduled_trigger, job_trigger_type, job_run_id, expected_version,
                expected_station_count, model_path, predictions_table)):
        raise ValueError("Hourly scoring requires a complete pinned release and Databricks run metadata.")
    if replay or station_id:
        raise ValueError("Hourly scoring uses the live issue time and the full release cohort.")
    if mode != "both" or weather_snapshot:
        raise ValueError("Hourly scoring requests current weather and uses the calendar fallback when needed.")
    if not output_path.startswith("/Volumes/"):
        raise ValueError("Set the hourly artifact root to a writable Unity Catalog volume.")
    if not job_run_id.isdecimal() or job_trigger_type.lower() not in {"periodic", "one_time"}:
        raise ValueError("Expected resolved Databricks job metadata for a scheduled or Run Now run.")
    trigger, target = trigger_and_target(scheduled_trigger, pd.Timestamp.now(tz="UTC"))
    job_metadata = {"job_run_id": job_run_id, "trigger_type": job_trigger_type, "triggered_at_utc": trigger}
    job_report = {
        "release_id": release_id,
        **job_metadata,
        "triggered_at_utc": trigger.isoformat(),
        "expected_target_hour_utc": target.isoformat(),
        "expected_station_count": int(expected_station_count),
        "model_version": expected_version,
        "predictions_table": predictions_table,
    }
    print(f"HOURLY_SCORING_ATTEMPT={json.dumps(job_report, sort_keys=True)}")

artifact_root = Path(output_path)
if model_path:
    if model_version:
        raise ValueError("Choose a saved model bundle or a registry version.")
    model_dir = Path(model_path)
    if not hourly_job and model_path != release.get("model_dir"):
        artifact_root = model_dir.parent.parent
        if model_dir.name == "lightgbm" and artifact_root.name == "models":
            artifact_root = artifact_root.parent
else:
    model, identity = load_registered(
        dbutils.widgets.get("registered_model").strip(), dbutils.widgets.get("model_alias"),
        model_version=model_version,
    )
    model_dir = model.unwrap_python_model().bundle
    print(f"MODEL_VERSION={identity['model_version']}")

stations = None
if hourly_job:
    manifest = json.loads((model_dir / "manifest.json").read_text())
    if (manifest.get("bundle_version") or model_dir.name) != expected_version:
        raise ValueError("The model bundle does not match the pinned hourly release.")
    stations = pd.read_parquet(model_dir / "stations.parquet")
    expected_stations = set(stations.station_id.astype(str))
    if (stations.station_id.isna().any() or len(stations) != len(expected_stations)
            or len(expected_stations) != job_report["expected_station_count"]):
        raise ValueError("The model bundle does not contain the unique expected hourly cohort.")

forecasts = None
weather_errors = []
if mode != "calendar":
    if weather_snapshot:
        forecasts = pd.read_parquet(weather_snapshot)
    elif not replay:
        if stations is None:
            stations = pd.read_parquet(model_dir / "stations.parquet")
        if station_id:
            stations = stations.loc[stations.station_id.astype(str).eq(station_id)]
        forecasts, weather_errors = collect_forecasts(locations=forecast_locations(stations), target_hour=target)
        for error in weather_errors:
            print(error)
        if not forecasts.empty:
            print(f"Weather snapshot: {save_forecasts(forecasts, artifact_root / 'weather_forecasts')}")

if as_of is None:
    as_of = pd.Timestamp.now(tz="UTC").floor("us")
if hourly_job:
    trigger_and_target(scheduled_trigger, as_of)
print(f"ISSUED_AT_UTC={as_of.isoformat()}")
if model_path:
    predictions = score_next_hour(model_dir, as_of, mode, station_id, forecasts)
    predictions = predictions.assign(
        model_name="team6_volume_bundle", model_alias="explicit",
        model_version=predictions.bundle_version,
    )
else:
    predictions = model.predict(forecast_request(as_of, mode, station_id, forecasts)).assign(**identity)
if hourly_job:
    trigger_and_target(scheduled_trigger, pd.Timestamp.now(tz="UTC"))
    validate_scored_batch(predictions, expected_stations, expected_version, as_of, target)
    predictions = predictions.assign(**job_metadata)
if predictions_table:
    write_forecasts(spark, predictions_table, predictions)
    print(f"PREDICTIONS_TABLE={predictions_table}")
else:
    prediction_dir = artifact_root / "predictions"
    prediction_dir.mkdir(parents=True, exist_ok=True)
    stamp = as_of.strftime("%Y%m%dT%H%M%S%fZ")
    prediction_path = prediction_dir / f"next_hour_{stamp}.parquet"
    with prediction_path.open("xb") as output:
        output.write(predictions.to_parquet(index=False))
    print(f"PREDICTIONS={prediction_path}")
if hourly_job:
    saved = saved_job_rows(
        spark, table_identifier(predictions_table), job_run_id, as_of, target, expected_version, job_trigger_type,
    )
    saved_stations = {row.station_id for row in saved}
    job_report.update(
        issued_at_utc=as_of.isoformat(),
        verified_at_utc=pd.Timestamp.now(tz="UTC").isoformat(),
        model_name="team6_volume_bundle",
        saved_station_count=len(saved_stations),
        missing_station_ids=sorted(expected_stations - saved_stations),
        calendar_fallback_count=sum(row.requested_model in ("both", "weather") and row.model_used == "calendar"
                                    for row in saved),
        weather_errors=weather_errors,
    )
    if len(saved) != len(expected_stations) or saved_stations != expected_stations:
        print(f"HOURLY_SCORING_RESULT={json.dumps(job_report, sort_keys=True)}")
        raise ValueError("Forecast storage readback does not match the expected hourly station cohort.")
    job_report.update(publish_verified_forecast(
        published_forecast_path, job_trigger_type, saved,
        model_version=expected_version, job_run_id=job_run_id, issued_at_utc=as_of, target_hour_utc=target,
    ))
    result = json.dumps(job_report, sort_keys=True)
    print(f"HOURLY_SCORING_RESULT={result}")
    dbutils.notebook.exit(result)
display(predictions[[
    "station_id", "station_name", "target_new_york", "model_used", "predicted_departures",
    "typical_departures", "relative_to_typical", "model_alias", "model_version", "bundle_version",
]])
