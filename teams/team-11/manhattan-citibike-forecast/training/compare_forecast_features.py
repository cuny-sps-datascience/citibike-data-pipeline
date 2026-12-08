"""Compare XGBoost feature sets on a chronological local holdout.

Input Parquet files come from xgb_model_inputs and the dock geography table.
The optional subway file is bike_subway_bridge. Its distances cover only
stops within 100 meters. The original Databricks split labels are required.
"""

import argparse
import json
from pathlib import Path
import sys

import numpy as np
import pandas as pd
from pandas.tseries.holiday import USFederalHolidayCalendar
from scipy.cluster.hierarchy import cut_tree, linkage
from xgboost import XGBRegressor


BASE = [
    "station_code", "local_hour", "local_weekday", "local_month",
    "forecast_horizon", "forecast_temperature_f", "forecast_precipitation_in",
]
CALENDAR = ["day_of_month", "iso_week", "federal_holiday_observed"]
GEO = ["latitude", "longitude", "nearest_linked_subway_m"]
TARGET = "rental_count"
EXAMPLE_COLUMNS = [BASE[0], *BASE[4:], "forecast_origin_utc", "target_hour_utc", TARGET, "data_split"]
ORIGINAL_SPLIT_ROWS = {"train": 30_503_724, "validation": 1_491_894, "test": 1_429_231}
SPLIT_DATES = {
    "train": ("2024-08-01 04:00", "2026-05-01"),
    "validation": ("2026-05-01", "2026-06-01"),
    "test": ("2026-06-01", "2026-07-01"),
}


def add_calendar(frame):
    local = frame["target_hour_utc"].dt.tz_convert("America/New_York")
    dates = local.dt.tz_localize(None).dt.normalize()
    holidays = USFederalHolidayCalendar().holidays(dates.min(), dates.max())
    return frame.assign(
        local_hour=local.dt.hour,
        local_weekday=(local.dt.dayofweek + 1) % 7 + 1,
        local_month=local.dt.month,
        day_of_month=local.dt.day,
        iso_week=local.dt.isocalendar().week.astype("int16"),
        federal_holiday_observed=dates.isin(holidays).astype("int8"),
    )


def dock_clusters(train, count):
    # Each actual dock-hour can appear once per forecast horizon.
    hours = train.drop_duplicates(["station_code", "target_hour_utc"])
    profiles = hours.groupby(["station_code", "local_weekday", "local_hour"])[TARGET].mean()
    profiles = profiles.unstack(["local_weekday", "local_hour"], fill_value=0).fillna(0)
    if len(profiles) < count:
        raise ValueError(f"Need at least {count} training docks for clustering.")
    # Normalize by demand so clusters describe the shape of the weekly profile.
    normalized = profiles.div(profiles.sum(axis=1).replace(0, 1), axis=0)
    labels = cut_tree(linkage(normalized.to_numpy(), method="ward"), n_clusters=count).ravel()
    return pd.Series(pd.Categorical(labels), index=profiles.index, name="demand_cluster")


def original_splits(frame):
    splits = {}
    for name, dates in SPLIT_DATES.items():
        start, end = (pd.Timestamp(date, tz="UTC") for date in dates)
        rows = frame.loc[frame["data_split"].eq(name)]
        origin = rows["forecast_origin_utc"]
        in_range = (origin >= start) & (origin + pd.Timedelta(hours=3) < end)
        if rows.empty or not in_range.all():
            raise ValueError(f"Missing or out-of-range rows in the original {name} split.")
        splits[name] = add_calendar(rows)
    return splits


def compare(examples, docks, subway, clusters, device, evaluation_splits=("validation", "test"),
            feature_set="all", artifacts=None):
    columns = ["station_code", "latitude", "longitude"]
    geography = docks[columns].drop_duplicates().copy()
    geography["nearest_linked_subway_m"] = np.nan
    if subway is not None:
        geography["nearest_linked_subway_m"] = geography["station_code"].map(
            subway.groupby("station_code")["distance_m"].min()
        )
    frame = examples.merge(geography, how="left", on="station_code", validate="many_to_one")
    for column in ["forecast_origin_utc", "target_hour_utc"]:
        frame[column] = pd.to_datetime(frame[column], utc=True)
    splits = original_splits(frame)
    train = splits["train"]
    stations = pd.Index(train["station_code"].dropna().unique()).sort_values()
    labels = dock_clusters(train, clusters)
    for split in splits.values():
        split["demand_cluster"] = split["station_code"].map(labels)
        split["station_code"] = pd.Categorical(split["station_code"], categories=stations)

    variants = {
        "current_features": BASE,
        "calendar": BASE + CALENDAR,
        "geography": BASE + GEO,
        "clustering": BASE + ["demand_cluster"],
        "combined": BASE + CALENDAR + GEO + ["demand_cluster"],
    }
    if feature_set == "clustering":
        clustered = variants["clustering"]
        variants = {
            "clustering": clustered,
            "clustering_geography": clustered + GEO,
            "clustering_holiday": clustered + ["federal_holiday_observed"],
        }
    objective_settings = {}
    if feature_set == "objectives":
        features = BASE + GEO + ["demand_cluster"]
        objective_settings = {
            "poisson": {"objective": "count:poisson"},
            "tweedie": {"objective": "reg:tweedie", "tweedie_variance_power": 1.5},
            "squared_error": {"objective": "reg:squarederror"},
        }
        variants = dict.fromkeys(objective_settings, features)
    if feature_set == "catboost":
        variants = {"catboost": BASE + GEO + ["demand_cluster"]}
    results = []
    for name, features in variants.items():
        print(f"Training {name} on {len(train):,} rows", file=sys.stderr, flush=True)
        train_inputs = train[features]
        if name == "catboost":
            from catboost import CatBoostRegressor

            categorical = ["station_code", "demand_cluster"]
            train_inputs = train_inputs.assign(**{
                column: train_inputs[column].cat.codes for column in categorical
            })
            model = CatBoostRegressor(
                loss_function="RMSE", task_type="GPU" if device == "cuda" else "CPU",
                iterations=150, depth=6, learning_rate=0.1, random_seed=42,
                one_hot_max_size=256, max_ctr_complexity=1, gpu_ram_part=0.52, thread_count=4,
                allow_writing_files=False, verbose=False,
            )
            model.fit(train_inputs, train[TARGET], cat_features=categorical)
            if artifacts is not None:
                model.save_model(str(artifacts / "model.cbm"))
                (artifacts / "features.json").write_text(json.dumps({
                    "feature_order": features, "station_categories": stations.tolist(),
                    "cluster_categories": labels.cat.categories.tolist(),
                    "cluster_by_station": {str(key): int(value) for key, value in labels.items()},
                    "categorical_features": categorical, "missing_category_code": -1,
                    "timezone": "America/New_York",
                }, indent=2), encoding="utf-8")
                geography.to_parquet(artifacts / "geography.parquet", index=False)
        else:
            model = XGBRegressor(
                tree_method="hist", device=device,
                enable_categorical=True, base_score=float(train[TARGET].mean()),
                n_estimators=150, max_depth=6, learning_rate=0.1, random_state=42, n_jobs=4,
                **objective_settings.get(name, {"objective": "count:poisson"}),
            )
            model.fit(train_inputs, train[TARGET])
            model.set_params(device="cpu")
        for split_name in evaluation_splits:
            holdout = splits[split_name]
            inputs = holdout[features]
            if name == "catboost":
                inputs = inputs.assign(**{column: inputs[column].cat.codes for column in categorical})
            prediction = model.predict(inputs).clip(min=0)
            scored = holdout[["forecast_horizon", TARGET]].assign(prediction=prediction)
            for horizon, rows in scored.groupby("forecast_horizon", sort=True):
                error = rows["prediction"] - rows[TARGET]
                actual = rows[TARGET].sum()
                results.append({
                    "model": name, "split": split_name, "horizon": horizon, "rows": len(rows),
                    "mae": error.abs().mean(), "rmse": np.sqrt((error**2).mean()),
                    "bias_pct": 100 * error.sum() / actual if actual else np.nan,
                })
    return pd.DataFrame(results)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("examples", help="Parquet file or directory for xgb_model_inputs")
    parser.add_argument("docks", help="Parquet with station_code, latitude and longitude")
    parser.add_argument("--subway", help="Parquet with station_code and distance_m")
    parser.add_argument("--device", choices=("cuda", "cpu"), default="cuda")
    parser.add_argument("--validation-only", action="store_true", help="Keep the test set out of scoring")
    parser.add_argument("--feature-set", choices=("all", "clustering", "objectives", "catboost"), default="all",
                        help="Choose the feature comparison or hold features fixed and compare objectives")
    parser.add_argument("--artifacts", type=Path, help="New directory for the CatBoost model and scoring inputs")
    parser.add_argument("--clusters", type=int, default=8)
    args = parser.parse_args()
    if args.clusters < 2:
        parser.error("Use at least two clusters.")
    if args.artifacts and args.feature_set != "catboost":
        parser.error("--artifacts is available for the CatBoost run.")
    examples = pd.read_parquet(args.examples, columns=EXAMPLE_COLUMNS)
    counts = examples["data_split"].value_counts()
    for split, expected in ORIGINAL_SPLIT_ROWS.items():
        actual = counts.get(split, 0)
        if actual != expected:
            parser.error(f"Expected {expected:,} original Databricks {split} rows. Got {actual:,}.")
    print(counts.reindex(SPLIT_DATES).to_string())
    if args.artifacts:
        args.artifacts.mkdir(parents=True, exist_ok=True)
        if any(args.artifacts.iterdir()):
            parser.error("The artifact directory must be empty.")
    results = compare(
        examples, pd.read_parquet(args.docks),
        pd.read_parquet(args.subway) if args.subway else None,
        args.clusters, args.device,
        ("validation",) if args.validation_only else ("validation", "test"),
        args.feature_set,
        args.artifacts,
    )
    if args.artifacts:
        results.to_csv(args.artifacts / "evaluation.csv", index=False)
    print(results.round(4).to_string(index=False))


if __name__ == "__main__":
    main()
