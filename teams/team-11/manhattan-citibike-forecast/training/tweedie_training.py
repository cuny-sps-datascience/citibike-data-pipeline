# Databricks notebook source
"""Train Tweedie with the frozen production recipe and bounded Parquet reads."""

import pyarrow.parquet as pq


def fit_tweedie(parts, expected_rows, additional, geography, metadata, device="cpu"):
    features = metadata["feature_order"]
    source_features = [name for name in features if name not in geography.columns and name != "demand_cluster"]
    values = np.empty((expected_rows + len(additional), len(features)), dtype=np.float32, order="F")
    targets = np.empty(len(values), dtype=np.float32)

    def store(rows, offset):
        end = offset + len(rows)
        ready = bundled_inputs(rows.join(geography, on="station_code", validate="many_to_one"), metadata)
        for i, name in enumerate(features):
            column = ready[name]
            values[offset:end, i] = column.cat.codes if isinstance(column.dtype, pd.CategoricalDtype) else column
        targets[offset:end] = rows["rental_count"]
        return end

    offset = 0
    for part in parts:
        for batch in pq.ParquetFile(part).iter_batches(batch_size=200_000,
                                                       columns=source_features + ["rental_count"]):
            offset = store(batch.to_pandas(), offset)
    if offset != expected_rows:
        raise ValueError(f"Expected {expected_rows:,} original rows, got {offset:,}.")
    store(additional, offset)
    frame = pd.DataFrame(values, columns=features, copy=False)
    categories = {
        "station_code": metadata["station_categories"],
        "demand_cluster": sorted(set(metadata["cluster_by_station"].values())),
    }
    for name, labels in categories.items():
        frame[name] = pd.Categorical.from_codes(frame[name].to_numpy(dtype=np.int32), labels)
    model = XGBRegressor(
        **metadata["objective"], tree_method="hist", device=device, enable_categorical=True,
        n_estimators=150, max_depth=6, learning_rate=0.1, base_score=float(targets.mean()),
        random_state=42, n_jobs=4,
    )
    model.fit(frame, targets)
    trained_device = model.get_booster().save_config()
    if device == "cuda" and '"device":"cuda:' not in trained_device:
        raise RuntimeError("CUDA training was requested but XGBoost did not use a GPU.")
    return model
