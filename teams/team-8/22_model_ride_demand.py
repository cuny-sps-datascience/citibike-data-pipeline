# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# 22. Tune on EARLIER openings, test on LATER openings (time-ordered, no peeking).
#
# How the test works:
#   * Stations that opened during our history are ordered by opening month.
#   * The earlier 60% are the TUNING set: we choose k and the location weight on them.
#   * The later 40% are the HOLDOUT set: scored once with the chosen settings.
#   * For every test station, neighbors are only stations that opened EARLIER, and each
#     neighbor's demand is measured using only months BEFORE the test station opened.
#   * The prediction range is calibrated on the tuning set and its coverage checked on the holdout.
# The holdout numbers are the honest ones to report.

# COMMAND ----------

import json, os, sys, time
import matplotlib.pyplot as plt
import mlflow
import pandas as pd

sys.path.append(os.getcwd())
from knn_demand import (build_panel, chronological_split, prepare_events, score_events, tune,
                        interval_factors, coverage, metrics)

dbutils.widgets.text("schema", "workspace.team_8")
dbutils.widgets.dropdown("run_mode", "dev", ["dev", "production"])
dbutils.widgets.text("min_months", "6")
dbutils.widgets.text("holdout_fraction", "0.4")
SCHEMA = dbutils.widgets.get("schema")
VOLUME_DIR = f"/Volumes/{SCHEMA.replace('.', '/')}/ride_demand"
WRITE_TABLES = dbutils.widgets.get("run_mode") == "production"
print("Schema:", SCHEMA, "| Volume:", VOLUME_DIR, "| Write tables:", WRITE_TABLES)
MIN_MONTHS, HOLDOUT = int(dbutils.widgets.get("min_months")), float(dbutils.widgets.get("holdout_fraction"))

ctx = spark.table(f"{SCHEMA}.gold_ride_station_context").toPandas().reset_index(drop=True)
panel = build_panel(spark.table(f"{SCHEMA}.ride_monthly_station_trips").toPandas())

tune_rows, hold_rows, cut = chronological_split(ctx, MIN_MONTHS, HOLDOUT)
print(f"stations: {len(ctx)}   tuning stations: {len(tune_rows)} (opened before {cut:%Y-%m})   "
      f"holdout stations: {len(hold_rows)} (opened {cut:%Y-%m} or later)")
assert len(tune_rows) >= 15 and len(hold_rows) >= 15, \
    "Too few test stations. Extend the history in notebook 12 (set first_month earlier) or lower min_months."

# COMMAND ----------

# Tune on the earlier openings only
t0 = time.time()
ev_tune = prepare_events(ctx, panel, tune_rows)
grid = tune(ev_tune)
print(f"tuning took {time.time() - t0:.1f} s")
display(grid)
K, LOC_W = int(grid.iloc[0]["k"]), float(grid.iloc[0]["location_weight"])
print("best settings from the tuning set:", K, LOC_W)

# COMMAND ----------

# Calibrate the range on the tuning set, then score the LATER openings once
F_LO, F_HI = interval_factors(score_events(ev_tune, K, LOC_W))
ev_hold = prepare_events(ctx, panel, hold_rows)
bt = score_events(ev_hold, K, LOC_W, full=True)

scores = metrics(bt)
display(scores.reset_index().rename(columns={"index": "model"}))
cov = coverage(bt, F_LO, F_HI)
print(f"holdout stations scored: {len(bt)}")
print(f"calibrated range = prediction x {F_LO:.2f} to x {F_HI:.2f}; coverage on the holdout: {cov:.0%} (goal about 80%)")
tune_mae = float(grid.iloc[0]["MAE"])
print(f"MAE on tuning stations {tune_mae:,.0f}  vs  MAE on later holdout stations {scores.loc['knn', 'MAE']:,.0f}")
print("(a holdout number far worse than the tuning number means the tuning was too optimistic)")

# COMMAND ----------

# Save results and parameters, log the run
# Version label for these settings; the scoring notebook records it with every prediction
MODEL_VERSION = pd.Timestamp.now(tz="America/New_York").strftime("d%Y%m%d_%H%M")
if WRITE_TABLES:
    spark.createDataFrame(bt).write.mode("overwrite").saveAsTable(f"{SCHEMA}.ride_backtest_predictions")
    os.makedirs(VOLUME_DIR, exist_ok=True)
    with open(f"{VOLUME_DIR}/model_params.json", "w") as f:
        json.dump({"k": K, "weights": {"location": LOC_W}, "interval": [F_LO, F_HI],
                   "model_version": MODEL_VERSION}, f)
    print("Saved ride demand settings", MODEL_VERSION, "to", VOLUME_DIR)
else:
    print("Dev mode: backtest table and settings not saved. Set run_mode = production to save.")

try:
    mlflow.set_experiment("/Shared/team8_ride_demand")   # shared team experiment
    with mlflow.start_run(run_name="knn_time_ordered_backtest"):
        mlflow.set_tag("model_version", MODEL_VERSION)
        mlflow.log_params({"k": K, "location_weight": LOC_W, "n_tune": len(tune_rows),
                           "n_holdout": len(bt), "holdout_starts": f"{cut:%Y-%m}"})
        mlflow.log_metric("holdout_calibrated_coverage", cov)
        for model, row in scores.iterrows():
            for name, value in row.dropna().items():
                mlflow.log_metric(f"holdout_{model}_{name}", float(value))
except Exception as e:
    print("MLflow logging skipped:", type(e).__name__, e)

fig, ax = plt.subplots(figsize=(5, 5))
ax.scatter(bt["actual"], bt["knn"], s=12)
top = max(bt["actual"].max(), bt["knn"].max())
ax.plot([0, top], [0, top], "k--", lw=1)
ax.set_xlabel("actual first-year monthly trips"); ax.set_ylabel("KNN prediction")
ax.set_title("Later openings (holdout)")