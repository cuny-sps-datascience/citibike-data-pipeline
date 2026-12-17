# Databricks notebook source
# MAGIC %md
# MAGIC # Monitor saved station demand forecasts
# MAGIC Review a saved issue or a target-hour range. Validated outcome counts and release receipts unlock accuracy metrics.

# COMMAND ----------

# MAGIC %pip install -r ../requirements-databricks.txt

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from pathlib import Path
import sys
import json

import pandas as pd

MVP_ROOT = Path.cwd().parent
sys.path.insert(0, str(MVP_ROOT / "scripts"))
from count_diagnostics import departure_error_slices
from forecast_dashboard import ISSUE_KEY, forecast_freshness, plot_station_demand, replay_window, station_map_rows
from forecast_storage import MODEL_KEY, read_monitor_window
from monitor_departures import evaluate_predictions
from mvp_data import ZONE
from next_hour import issue_time
from release_backtest import load_release_receipts

dbutils.widgets.text("artifact_root", "/Volumes/citibike_project/team_6/exports/team6_next_hour",
                     "Root with saved predictions")
release_path = MVP_ROOT / "databricks" / "release.json"
release = json.loads(release_path.read_text()) if release_path.is_file() else {}
dbutils.widgets.text("predictions_table", release.get("predictions_table", ""),
                     "Optional forecasts Delta table (catalog.schema.table)")
dbutils.widgets.text("target_start_utc", "", "First target timestamp for Delta monitoring (inclusive)")
dbutils.widgets.text("target_end_utc", "", "End target timestamp for Delta monitoring (exclusive)")
dbutils.widgets.text("outcomes_path", "", "Validated hourly station outcome Parquet")
dbutils.widgets.text("outcomes_table", "", "Optional validated outcome table for Delta monitoring")
dbutils.widgets.text("release_receipts", "", "Verified release CSV (blank leaves outcomes pending)")
dbutils.widgets.dropdown("latest_issue", "false", ["false", "true"], "Show latest saved issue")
dbutils.widgets.text("replay_as_of_utc", "", "Saved issue cutoff (blank uses current time)")
dbutils.widgets.text("replay_lookback_hours", "24", "Replay lookback in target hours")
dbutils.widgets.text("model_version", "", "Optional exact model version for Delta monitoring")
dbutils.widgets.text("station_geometry_path", release.get("station_geometry_path", ""),
                     "Optional station map Parquet for latest issue")
dbutils.widgets.text("station_status_path", "", "Optional issue-pinned station status Parquet")

artifact_root = Path(dbutils.widgets.get("artifact_root").strip())
if not str(artifact_root).startswith("/Volumes/"):
    raise ValueError("Provide the prediction and monitoring Unity Catalog volume directory.")
predictions_table = dbutils.widgets.get("predictions_table").strip()
outcomes_path = dbutils.widgets.get("outcomes_path").strip()
outcomes_table = dbutils.widgets.get("outcomes_table").strip()
receipt_path = dbutils.widgets.get("release_receipts").strip()
wall_time = pd.Timestamp.now(tz="UTC")
replay_at = dbutils.widgets.get("replay_as_of_utc").strip()
replay = bool(replay_at) or dbutils.widgets.get("latest_issue") == "true"
as_of = issue_time(replay_at) if replay_at else wall_time
if as_of > wall_time:
    raise ValueError("Replay time cannot be in the future.")
geometry_path = dbutils.widgets.get("station_geometry_path").strip()
status_path = dbutils.widgets.get("station_status_path").strip()
model_version = dbutils.widgets.get("model_version").strip()
if (replay or model_version) and not predictions_table:
    raise ValueError("Latest-issue replay and model-version filtering require a forecasts Delta table.")
if (geometry_path and not replay) or (status_path and not geometry_path):
    raise ValueError("The station map requires latest-issue replay, and status requires station geometry.")
if not (outcomes_path or outcomes_table) and receipt_path:
    raise ValueError("A release receipt needs a validated outcome dataset.")
if predictions_table:
    target_start = dbutils.widgets.get("target_start_utc").strip()
    target_end = dbutils.widgets.get("target_end_utc").strip()
    if replay:
        target_start, target_end = replay_window(as_of, int(dbutils.widgets.get("replay_lookback_hours")))
    elif not (target_start and target_end):
        raise ValueError("Set both target timestamps with UTC offsets for Delta monitoring.")
    predictions, actuals = read_monitor_window(
        spark, predictions_table, target_start, target_end, outcomes_path, outcomes_table,
        latest_as_of=as_of if replay else None, model_version=model_version,
    )
    if predictions.empty:
        raise ValueError("No forecasts were saved in the requested target window.")
    print(f"FORECAST_WINDOW=[{target_start}, {target_end})")
else:
    if outcomes_table:
        raise ValueError("Set a predictions table to monitor outcomes from a table.")
    paths = sorted((artifact_root / "predictions").glob("next_hour_*.parquet"))
    if not paths:
        raise ValueError("Score at least one forecast before refreshing monitoring.")
    predictions = pd.concat([pd.read_parquet(path) for path in paths], ignore_index=True)
    actuals = pd.read_parquet(outcomes_path) if outcomes_path else None
if actuals is None:
    actuals = pd.DataFrame({
        "station_id": pd.Series(dtype=str), "hour_utc": pd.Series(dtype="datetime64[ns, UTC]"),
        "departures": pd.Series(dtype="Int64"),
    })
receipts = load_release_receipts(receipt_path) if receipt_path else pd.Series(dtype="datetime64[ns, UTC]")
rows, metrics = evaluate_predictions(predictions, actuals, receipts, as_of)
errors = departure_error_slices(
    rows, {"forecast": "predicted_departures"}, actual_column="actual_departures",
    group_by=[*MODEL_KEY, "model_used"],
)
freshness = forecast_freshness(rows, as_of)

output = artifact_root / "monitoring" / wall_time.strftime("%Y%m%dT%H%M%S%fZ")
output.mkdir(parents=True, exist_ok=False)
for name, table in {
    "forecast_outcomes": rows, "metrics_by_station_hour": metrics,
    "forecast_freshness": freshness, "count_error_slices": errors,
}.items():
    table.to_parquet(output / f"{name}.parquet", index=False)
print(f"MONITORING_DIR={output}")
print(f"MONITORING_AS_OF={as_of.isoformat()}")
display(freshness)
display(rows.status.value_counts().rename_axis("status").reset_index(name="forecast_rows"))
display(metrics)
if not errors.empty:
    display(errors)
if geometry_path:
    from matplotlib import pyplot as plt

    geometry = pd.read_parquet(geometry_path)
    status = pd.read_parquet(status_path) if status_path else None
    maps = []
    for number, (identity, issue_rows) in enumerate(rows.groupby(ISSUE_KEY, observed=True)):
        mapped = station_map_rows(issue_rows, geometry, status)
        maps.append(mapped.assign(**dict(zip(ISSUE_KEY, identity))))
        figure = plot_station_demand(mapped)
        target = identity[3].tz_convert(ZONE)
        figure.axes[0].set_title(
            f"Station demand for {target:%b %d, %Y at %I:%M %p %Z}\n{identity[0]} · {identity[1]}", fontsize=10,
        )
        figure.savefig(output / f"station_map_{number}.png", dpi=150)
        display(figure)
        plt.close(figure)
    stations = pd.concat(maps, ignore_index=True)
    stations.to_parquet(output / "station_map_rows.parquet", index=False)
    display(stations)
