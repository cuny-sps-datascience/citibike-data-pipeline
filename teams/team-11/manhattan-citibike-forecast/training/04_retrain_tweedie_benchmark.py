# Databricks notebook source
# MAGIC %pip install xgboost==3.2.0

# COMMAND ----------

# First reproduce the local candidate on the original training and test splits.
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import xgboost
from xgboost import XGBRegressor

dbutils.widgets.text("model_data", "/Volumes/workspace/manhattan_citibike/model_data")
dbutils.widgets.text("reference_bundle", "tweedie-parity-dec03")
dbutils.widgets.text("candidate_directory", "tweedie-databricks-benchmark-dec03")
volume = Path(dbutils.widgets.get("model_data"))
reference = volume / dbutils.widgets.get("reference_bundle")
candidate = volume / dbutils.widgets.get("candidate_directory")
metadata = json.loads((reference / "features.json").read_text())
features = metadata["feature_order"]
stations = metadata["station_categories"]
cluster_map = metadata["cluster_by_station"]
clusters = sorted(set(cluster_map.values()))
geography = pd.read_parquet(reference / "geography.parquet").set_index("station_code")
geo_columns = geography.columns.tolist()
columns = [name for name in features if name not in geo_columns + ["demand_cluster"]]
expected_train = 30_503_724


def matrix(rows):
    codes = rows["station_code"]
    inputs = rows.join(geography, on="station_code", validate="many_to_one")
    inputs["station_code"] = pd.Categorical(codes, categories=stations).codes
    inputs["demand_cluster"] = pd.Categorical(codes.map(cluster_map), categories=clusters).codes
    return inputs[features].to_numpy(dtype=np.float32)


def model_inputs(values):
    frame = pd.DataFrame(values, columns=features, copy=False)
    for name, categories in (("station_code", stations), ("demand_cluster", clusters)):
        frame[name] = pd.Categorical.from_codes(frame[name].to_numpy(dtype=np.int32), categories)
    return frame


values = np.empty((expected_train, len(features)), dtype=np.float32, order="F")
targets = np.empty(expected_train, dtype=np.float32)
offset = 0
parts = sorted((volume / "xgb_train_v1").glob("part-*.parquet"))
for part in parts:
    for batch in pq.ParquetFile(part).iter_batches(batch_size=200_000, columns=columns + ["rental_count"]):
        rows = batch.to_pandas()
        end = offset + len(rows)
        values[offset:end] = matrix(rows)
        targets[offset:end] = rows["rental_count"].to_numpy(dtype=np.float32)
        offset = end
if offset != expected_train or np.any(values[:, features.index("station_code")] < 0):
    raise ValueError(f"Original training data failed count or station validation. Loaded {offset:,} rows.")
print(f"Loaded {offset:,} rows across {len(parts)} Parquet files.", flush=True)

settings = dict(
    objective="reg:tweedie", tweedie_variance_power=1.5, tree_method="hist", device="cpu",
    enable_categorical=True, n_estimators=150, max_depth=6, learning_rate=0.1,
    base_score=float(targets.mean()), random_state=42, n_jobs=4,
)
model = XGBRegressor(**settings)
model.fit(model_inputs(values), targets)
del values, targets
print("Finished Tweedie training.", flush=True)

# COMMAND ----------

table = spark.table("workspace.manhattan_citibike.xgb_model_inputs")
local = XGBRegressor()
local.load_model(reference / "model.ubj")
local.set_params(device="cpu")
results = []
split_counts = {"validation": 1_491_894, "test": 1_429_231}
for split, expected in split_counts.items():
    scored_rows = table.where(f"data_split = '{split}'").select(*columns, "rental_count").toPandas()
    if len(scored_rows) != expected:
        raise ValueError(f"Expected {expected:,} {split} rows, got {len(scored_rows):,}.")
    inputs = model_inputs(matrix(scored_rows))
    for name, fitted in (("databricks_tweedie", model), ("local_tweedie", local)):
        pred = fitted.predict(inputs)
        if not np.isfinite(pred).all() or (pred < 0).any():
            raise ValueError(f"Invalid predictions for {name}.")
        for horizon in (1, 2, 3):
            mask = scored_rows["forecast_horizon"].to_numpy() == horizon
            actual = scored_rows.loc[mask, "rental_count"].to_numpy()
            error = pred[mask] - actual
            results.append(dict(model=name, split=split, horizon=horizon, rows=int(mask.sum()),
                                mae=float(np.abs(error).mean()), rmse=float(np.sqrt(np.square(error).mean())),
                                bias_pct=float(100 * error.sum() / actual.sum())))

# Save the benchmark candidate separately from the hourly scorer's model.
candidate.mkdir(exist_ok=False)
with TemporaryDirectory() as tmp:
    path = Path(tmp) / "model.ubj"
    model.save_model(path)
    (candidate / path.name).write_bytes(path.read_bytes())
for name in ("features.json", "geography.parquet"):
    (candidate / name).write_bytes((reference / name).read_bytes())
(candidate / "training.json").write_text(json.dumps({
    "training_rows": expected_train, "xgboost": xgboost.__version__, "settings": settings,
    "evaluated_prediction": "raw_tweedie", "source_train_files": len(parts),
}, indent=2))
metrics = pd.DataFrame(results)
metrics.to_csv(candidate / "evaluation.csv", index=False)
display(metrics)
dbutils.notebook.exit(json.dumps({"candidate": str(candidate), "training_rows": expected_train,
                                 "metrics": results}))
