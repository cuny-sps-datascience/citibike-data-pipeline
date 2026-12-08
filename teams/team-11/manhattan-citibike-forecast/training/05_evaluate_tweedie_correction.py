# Databricks notebook source
# MAGIC %pip install xgboost==3.2.0

# COMMAND ----------

# MAGIC %run ./tweedie_scoring

# COMMAND ----------

import json
from pathlib import Path

dbutils.widgets.text("model_data", "/Volumes/workspace/manhattan_citibike/model_data")
dbutils.widgets.text("reference_bundle", "tweedie-parity-dec03")
dbutils.widgets.text("candidate_directory", "tweedie-databricks-benchmark-dec03")
volume = Path(dbutils.widgets.get("model_data"))
reference = volume / dbutils.widgets.get("reference_bundle")
candidate = volume / dbutils.widgets.get("candidate_directory")
metadata = json.loads((candidate / "features.json").read_text())
if metadata != json.loads((reference / "features.json").read_text()):
    raise ValueError("The models must use the same feature and correction settings.")

geography = pd.read_parquet(candidate / "geography.parquet")
columns = [
    "station_code", "forecast_origin_utc", "target_hour_utc", "forecast_horizon",
    "forecast_temperature_f", "forecast_precipitation_in", "rental_count",
]
rows = (spark.table("workspace.manhattan_citibike.xgb_model_inputs")
        .where("data_split = 'test'").select(*columns).toPandas())
expected = {1: 476_425, 2: 476_411, 3: 476_395}
if rows.groupby("forecast_horizon").size().to_dict() != expected:
    raise ValueError("Expected the original June holdout rows by forecast horizon.")
rows = add_local_time(rows.merge(geography, on="station_code", how="left", validate="many_to_one"),
                      metadata["timezone"])

# June starts with the April profile; May is eligible only after the archive cutoff.
profiles = [
    ("2026-04", metadata["reference_months"]["2026-04"][1], read_level(reference / "level-2026-04.parquet")),
    ("2026-05", "2026-06-04T15:24:19Z", read_level(candidate / "level-2026-05.parquet")),
]
level, _, age = correction_inputs(rows, profiles, metadata["timezone"])
inputs = bundled_inputs(rows, metadata)
predictions = {}
for name, bundle in (("databricks_tweedie", candidate), ("local_tweedie", reference)):
    raw = score_bundle(bundle / "model.ubj", inputs)
    predictions[name] = raw
    predictions[f"{name}_with_decay"] = decay_correction(raw, level, age, metadata["half_life_days"])

metrics = metrics_by_horizon(rows, predictions)
metrics.to_csv(candidate / "june-correction-evaluation.csv", index=False, mode="x")
display(metrics)
dbutils.notebook.exit(metrics.to_json(orient="records"))
