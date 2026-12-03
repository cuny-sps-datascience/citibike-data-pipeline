# Databricks notebook source
# MAGIC %md
# MAGIC # Monitor saved station demand forecasts
# MAGIC Refresh after staging a validated hourly outcome table and its release receipts.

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
from forecast_storage import read_monitor_window
from monitor_departures import evaluate_predictions
from release_backtest import load_release_receipts

dbutils.widgets.text("artifact_root", "/Volumes/workspace/citibike_3h/exports/team6_next_hour",
                     "Root with saved predictions")
dbutils.widgets.text("predictions_table", "", "Optional forecasts Delta table (catalog.schema.table)")
dbutils.widgets.text("target_start_utc", "", "First target timestamp for Delta monitoring (inclusive)")
dbutils.widgets.text("target_end_utc", "", "End target timestamp for Delta monitoring (exclusive)")
dbutils.widgets.text("outcomes_path", "", "Validated hourly station outcome Parquet")
dbutils.widgets.text("outcomes_table", "", "Optional validated outcome table for Delta monitoring")
dbutils.widgets.text("release_receipts", "", "Verified release CSV (blank leaves outcomes pending)")

artifact_root = Path(dbutils.widgets.get("artifact_root").strip())
if not str(artifact_root).startswith("/Volumes/"):
    raise ValueError("Provide the prediction and monitoring Unity Catalog volume directory.")
predictions_table = dbutils.widgets.get("predictions_table").strip()
outcomes_path = dbutils.widgets.get("outcomes_path").strip()
outcomes_table = dbutils.widgets.get("outcomes_table").strip()
receipt_path = dbutils.widgets.get("release_receipts").strip()
if not (outcomes_path or outcomes_table) and receipt_path:
    raise ValueError("A release receipt needs a validated outcome dataset.")
if predictions_table:
    target_start = dbutils.widgets.get("target_start_utc").strip()
    target_end = dbutils.widgets.get("target_end_utc").strip()
    if not (target_start and target_end):
        raise ValueError("Set both target timestamps with UTC offsets for Delta monitoring.")
    predictions, actuals = read_monitor_window(
        spark, predictions_table, target_start, target_end, outcomes_path, outcomes_table,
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
as_of = pd.Timestamp.now(tz="UTC")
rows, metrics = evaluate_predictions(predictions, actuals, receipts, as_of)

output = artifact_root / "monitoring" / as_of.strftime("%Y%m%dT%H%M%S%fZ")
output.mkdir(parents=True, exist_ok=False)
(output / "forecast_outcomes.parquet").write_bytes(rows.to_parquet(index=False))
(output / "metrics_by_station_hour.parquet").write_bytes(metrics.to_parquet(index=False))
print(f"MONITORING_DIR={output}")
display(rows.status.value_counts().rename_axis("status").reset_index(name="forecast_rows"))
display(metrics)
