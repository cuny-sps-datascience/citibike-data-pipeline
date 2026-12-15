# Databricks notebook source
"""Shared feature preparation, release-aware corrections, and forecast metrics."""

import numpy as np
import pandas as pd
from xgboost import XGBRegressor


def add_local_time(rows, timezone="America/New_York"):
    for column in ("forecast_origin_utc", "target_hour_utc"):
        rows[column] = pd.to_datetime(rows[column], utc=True)
    local = rows["target_hour_utc"].dt.tz_convert(timezone)
    rows["local_hour"] = local.dt.hour.astype("int8")
    rows["local_weekday"] = ((local.dt.dayofweek + 1) % 7 + 1).astype("int8")
    rows["local_month"] = local.dt.month.astype("int8")
    return rows


def bundled_inputs(rows, metadata):
    features = metadata["feature_order"]
    station = rows["station_code"]
    inputs = rows[[name for name in features if name != "demand_cluster"]].assign(
        station_code=pd.Categorical(station, categories=metadata["station_categories"])
    )
    if "demand_cluster" in features:
        clusters = metadata["cluster_by_station"]
        inputs["demand_cluster"] = pd.Categorical(station.map(clusters),
                                                   categories=sorted(set(clusters.values())))
    return inputs[features]


def score_bundle(path, inputs):
    model = XGBRegressor()
    model.load_model(path)
    model.set_params(device="cpu")
    predictions = model.predict(inputs)
    if not np.isfinite(predictions).all() or (predictions < 0).any():
        raise ValueError(f"Invalid predictions from {path}.")
    return predictions


def read_level(path):
    return pd.read_parquet(path).set_index(["station_code", "forecast_horizon"], verify_integrity=True)["adjustment"]


def correction_inputs(rows, profiles, timezone="America/New_York"):
    """Profiles are (trip month, available UTC timestamp, indexed adjustment)."""
    origins = rows["forecast_origin_utc"]
    level, trend = np.zeros(len(rows)), np.zeros(len(rows))
    age = np.full(len(rows), np.inf)
    previous = None
    for month, available_at, adjustment in sorted(profiles, key=lambda profile: profile[1]):
        active = origins >= pd.Timestamp(available_at)
        keys = pd.MultiIndex.from_frame(rows.loc[active, ["station_code", "forecast_horizon"]])
        level[active] = adjustment.reindex(keys).fillna(0).to_numpy()
        trend[active] = 0 if previous is None else (adjustment - previous).reindex(keys).fillna(0).to_numpy()
        month_end = pd.Timestamp(str(pd.Period(month) + 1), tz=timezone).tz_convert("UTC")
        age[active] = (origins.loc[active] - month_end).dt.total_seconds().to_numpy() / 86_400
        previous = adjustment
    return level, trend, age


def decay_correction(prediction, level, age, half_life_days):
    return prediction * (1 + level * np.exp2(-age / half_life_days))


def metrics_by_horizon(rows, predictions, target="rental_count"):
    results = []
    horizons = rows["forecast_horizon"].to_numpy()
    for name, forecast in predictions.items():
        for horizon in sorted(set(horizons)):
            mask = horizons == horizon
            actual = rows.loc[mask, target].to_numpy()
            error = forecast[mask] - actual
            results.append({
                "model": name, "horizon": int(horizon), "rows": int(mask.sum()),
                "mae": float(np.abs(error).mean()), "rmse": float(np.sqrt(np.square(error).mean())),
                "bias_pct": float(100 * error.sum() / actual.sum()) if actual.sum() else np.nan,
            })
    return pd.DataFrame(results)
