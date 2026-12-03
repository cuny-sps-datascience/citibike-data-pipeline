# Databricks notebook source
# MAGIC %md
# MAGIC # Score next-hour station demand
# MAGIC The default alias is champion. Provide a bundle directory to score a saved volume version.

# COMMAND ----------

# MAGIC %pip install -r ../requirements-databricks.txt

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from pathlib import Path
import sys

import pandas as pd

MVP_ROOT = Path.cwd().parent
sys.path.insert(0, str(MVP_ROOT / "scripts"))
from forecast_registry import MODEL_NAME, forecast_request, load_registered
from forecast_storage import table_identifier, write_forecasts
from live_weather import collect_forecasts, forecast_locations, save_forecasts
from next_hour import issue_time, score_next_hour

dbutils.widgets.text("model_dir", "", "Optional saved model bundle directory")
dbutils.widgets.text("registered_model", MODEL_NAME, "Unity Catalog registered model")
dbutils.widgets.dropdown("model_alias", "champion", ["champion", "challenger"], "Registry alias")
dbutils.widgets.text("model_version", "", "Optional exact registry version")
dbutils.widgets.text("artifact_root", "/Volumes/workspace/citibike_3h/exports/team6_next_hour",
                     "Output root for registry scoring")
dbutils.widgets.text("predictions_table", "", "Optional forecasts Delta table (catalog.schema.table)")
dbutils.widgets.text("station_id", "", "Trip station ID (blank scores all stations)")
dbutils.widgets.dropdown("mode", "both", ["both", "calendar", "weather"], "Model inputs")
dbutils.widgets.text("weather_snapshot", "", "Optional staged forecast Parquet")
dbutils.widgets.text("issued_at_utc", "", "Optional original issue timestamp for replay")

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

artifact_root = Path(output_path)
if model_path:
    if model_version:
        raise ValueError("Choose a saved model bundle or a registry version.")
    model_dir = Path(model_path)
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

mode = dbutils.widgets.get("mode")
station_id = dbutils.widgets.get("station_id").strip()
weather_snapshot = dbutils.widgets.get("weather_snapshot").strip()

forecasts = None
if mode != "calendar":
    if weather_snapshot:
        forecasts = pd.read_parquet(weather_snapshot)
    elif not replay:
        stations = pd.read_parquet(model_dir / "stations.parquet")
        if station_id:
            stations = stations.loc[stations.station_id.astype(str).eq(station_id)]
        forecasts, errors = collect_forecasts(locations=forecast_locations(stations))
        for error in errors:
            print(error)
        if not forecasts.empty:
            print(f"Weather snapshot: {save_forecasts(forecasts, artifact_root / 'weather_forecasts')}")

if as_of is None:
    as_of = pd.Timestamp.now(tz="UTC").floor("us")
print(f"ISSUED_AT_UTC={as_of.isoformat()}")
if model_path:
    predictions = score_next_hour(model_dir, as_of, mode, station_id, forecasts)
    predictions = predictions.assign(
        model_name="team6_volume_bundle", model_alias="explicit",
        model_version=predictions.bundle_version,
    )
else:
    predictions = model.predict(forecast_request(as_of, mode, station_id, forecasts)).assign(**identity)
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
display(predictions[[
    "station_id", "station_name", "target_new_york", "model_used", "predicted_departures",
    "typical_departures", "relative_to_typical", "model_alias", "model_version", "bundle_version",
]])
