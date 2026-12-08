"""Test a release-aware dock demand correction on the original May split."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
from xgboost import XGBRegressor

from compare_forecast_features import BASE, EXAMPLE_COLUMNS, GEO, ORIGINAL_SPLIT_ROWS, TARGET, dock_clusters
from tweedie_scoring import add_local_time, bundled_inputs, correction_inputs, decay_correction, metrics_by_horizon, read_level, score_bundle


# Current Citi Bike S3 object versions, verified from their Last-Modified headers.
# These are conservative historical cutoffs, and production would use actual ingestion.
REFERENCE_MONTHS = {
    "2026-03": ("2026-02", "2026-04-03T19:07:03Z"),
    "2026-04": ("2026-03", "2026-05-04T19:04:39Z"),
}
JUNE_REFERENCE_MONTHS = {
    "2026-03": REFERENCE_MONTHS["2026-03"],
    "2026-04": REFERENCE_MONTHS["2026-04"],
    "2026-05": ("2026-04", "2026-06-04T15:24:19Z"),
}
SHRINKAGE = 100.0  # expected rentals of prior weight centered at zero correction
HALF_LIFE_DAYS = 30.0


def utc_month(month):
    return pd.Timestamp(month, tz="America/New_York").tz_convert("UTC")


def predict(train, holdout, device, geographic, objective_settings, baseline_path=None, artifacts=None):
    stations = pd.Index(train["station_code"].dropna().unique()).sort_values()
    features = BASE
    labels = None
    if geographic:
        features = BASE + GEO + ["demand_cluster"]
        labels = dock_clusters(train, 8)

    def model_inputs(rows):
        inputs = rows.assign(station_code=pd.Categorical(rows["station_code"], categories=stations))
        if labels is not None:
            inputs["demand_cluster"] = rows["station_code"].map(labels)
        return inputs[features]

    model = XGBRegressor(
        tree_method="hist", device=device,
        enable_categorical=True, base_score=float(train[TARGET].mean()),
        n_estimators=150, max_depth=6, learning_rate=0.1, random_state=42, n_jobs=4,
        **objective_settings,
    )
    if baseline_path is None:
        model.fit(model_inputs(train), train[TARGET])
    else:
        model.load_model(baseline_path)
    model.set_params(device="cpu")
    if artifacts is not None:
        model.save_model(artifacts / "model.ubj")
        (artifacts / "features.json").write_text(json.dumps({
            "feature_order": features,
            "station_categories": stations.tolist(),
            "cluster_by_station": {} if labels is None else {
                str(station): int(cluster) for station, cluster in labels.items()
            },
            "timezone": "America/New_York",
            "objective": objective_settings,
            "half_life_days": HALF_LIFE_DAYS,
            "shrinkage_expected_rentals": SHRINKAGE,
            "reference_months": REFERENCE_MONTHS,
        }, indent=2), encoding="utf-8")
    return model.predict(model_inputs(holdout))


def month_profile(frame, month, fit_cutoff, device, geographic, objective_settings):
    start = utc_month(month)
    end = utc_month(str(pd.Period(month) + 1))
    train = frame.loc[frame["target_hour_utc"] < fit_cutoff]
    holdout = frame.loc[
        frame["target_hour_utc"].between(start, end, inclusive="left")
        & frame["forecast_origin_utc"].ge(start)
    ]
    if train.empty or holdout.empty:
        raise ValueError(f"Missing historical training or evaluation rows for {month}.")
    holdout = holdout.loc[holdout["station_code"].isin(train["station_code"].unique())]
    stats = holdout[["station_code", "forecast_horizon", TARGET]].assign(
        expected=predict(train, holdout, device, geographic, objective_settings)
    ).groupby(["station_code", "forecast_horizon"], observed=True).sum()
    print(f"{month}: {len(train):,} earlier rows, {len(holdout):,} out-of-sample rows", flush=True)
    return (stats[TARGET] - stats["expected"]) / (stats["expected"] + SHRINKAGE)


def compare(examples, baseline_path, device, geographic=False, objective="poisson", artifacts=None,
            test_bundle=None, may_profile_output=None):
    add_local_time(examples)
    train = examples.loc[examples["data_split"].eq("train")]
    evaluation_split = "test" if test_bundle else "validation"
    evaluation = examples.loc[examples["data_split"].eq(evaluation_split)]
    for name, rows in (("train", train), (evaluation_split, evaluation)):
        if len(rows) != ORIGINAL_SPLIT_ROWS[name]:
            raise ValueError(f"Expected {ORIGINAL_SPLIT_ROWS[name]:,} {name} rows, got {len(rows):,}.")

    objective_settings = {"objective": "count:poisson"}
    if objective == "tweedie":
        objective_settings = {"objective": "reg:tweedie", "tweedie_variance_power": 1.5}
    if test_bundle:
        meta = json.loads((test_bundle / "features.json").read_text(encoding="utf-8"))
        if meta["objective"] != objective_settings or meta["half_life_days"] != HALF_LIFE_DAYS:
            raise ValueError("The frozen model configuration does not match the evaluation settings.")
        prediction = score_bundle(test_bundle / "model.ubj", bundled_inputs(evaluation, meta))
    else:
        prediction = predict(train, evaluation, device, geographic, objective_settings, baseline_path, artifacts)
    print(f"Scored {len(evaluation):,} {evaluation_split} rows with the unadjusted model", flush=True)
    profiles = []
    months = JUNE_REFERENCE_MONTHS if test_bundle else REFERENCE_MONTHS
    history = examples.loc[examples["data_split"].isin(["train", "validation"])] if test_bundle else train
    for month, (fit_cutoff, release) in months.items():
        saved = test_bundle / f"level-{month}.parquet" if test_bundle else None
        if saved is not None and saved.is_file():
            level = read_level(saved)
        else:
            level = month_profile(history, month, utc_month(fit_cutoff), device, geographic, objective_settings)
        if artifacts is not None:
            level.rename("adjustment").reset_index().to_parquet(artifacts / f"level-{month}.parquet", index=False)
        if month == "2026-05" and may_profile_output is not None:
            level.rename("adjustment").reset_index().to_parquet(may_profile_output, index=False)
        profiles.append((month, release, level))

    correction, trend, age_days = correction_inputs(evaluation, profiles)
    decay = np.exp2(-age_days / HALF_LIFE_DAYS)
    # Project the month-over-month change at most one month forward, then fade it.
    trend_weight = np.minimum(age_days / 30, 1) * decay
    models = {
        "original": prediction,
        "adjusted_level": prediction * (1 + correction),
        "adjusted_level_with_decay": decay_correction(prediction, correction, age_days, HALF_LIFE_DAYS),
        "adjusted_level_with_trend": prediction * np.maximum(0, 1 + correction * decay + trend * trend_weight),
    }
    if test_bundle:
        models["poisson_baseline"] = predict(train, evaluation, "cpu", False,
                                             {"objective": "count:poisson"}, baseline_path)
        del models["adjusted_level"]
    return metrics_by_horizon(evaluation, models)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("examples")
    model = parser.add_mutually_exclusive_group(required=True)
    model.add_argument("--baseline", help="Full-split local Poisson XGBoost model")
    model.add_argument("--docks", help="Dock coordinates for the clustering and geography model")
    model.add_argument("--june-test", type=Path, help="Frozen Tweedie bundle to score on the June test split")
    parser.add_argument("--poisson-reference", type=Path, help="Saved original Poisson model for June comparison")
    parser.add_argument("--metrics-output", type=Path, help="Save evaluation metrics to this CSV")
    parser.add_argument("--may-profile-output", type=Path, help="Save the May correction used in June")
    parser.add_argument("--subway", help="Dock-to-subway distances for the geography model")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cuda")
    parser.add_argument("--objective", choices=("poisson", "tweedie"), default="poisson")
    parser.add_argument("--artifacts", type=Path, help="New directory to save the model and scoring inputs")
    args = parser.parse_args()
    if args.baseline and args.objective != "poisson":
        parser.error("--baseline expects the saved Poisson model. Use --docks to train Tweedie.")
    if args.june_test and (not args.poisson_reference or args.artifacts):
        parser.error("--june-test requires --poisson-reference and uses the frozen bundle.")
    if args.may_profile_output and (not args.june_test or args.may_profile_output.exists()):
        parser.error("--may-profile-output requires --june-test and a new file path.")
    splits = ["train", "validation", "test"] if args.june_test else ["train", "validation"]
    data = pd.read_parquet(args.examples, columns=EXAMPLE_COLUMNS, filters=[("data_split", "in", splits)])
    if args.june_test:
        geography = pd.read_parquet(args.june_test / "geography.parquet")
    elif args.docks:
        geography = pd.read_parquet(args.docks, columns=["station_code", "latitude", "longitude"]).drop_duplicates()
        geography["nearest_linked_subway_m"] = np.nan
        if args.subway:
            distances = pd.read_parquet(args.subway, columns=["station_code", "distance_m"])
            geography["nearest_linked_subway_m"] = geography["station_code"].map(
                distances.groupby("station_code")["distance_m"].min()
            )
    if args.june_test or args.docks:
        data = data.merge(geography, on="station_code", how="left", validate="many_to_one")
    if args.artifacts:
        args.artifacts.mkdir(parents=True, exist_ok=False)
        if args.docks:
            geography.to_parquet(args.artifacts / "geography.parquet", index=False)
    results = compare(data, args.poisson_reference if args.june_test else args.baseline,
                      args.device, geographic=bool(args.docks or args.june_test),
                      objective="tweedie" if args.june_test else args.objective,
                      artifacts=args.artifacts, test_bundle=args.june_test,
                      may_profile_output=args.may_profile_output)
    if args.artifacts:
        results.to_csv(args.artifacts / "may-validation.csv", index=False)
    if args.metrics_output:
        results.to_csv(args.metrics_output, index=False, mode="x")
    print(results.round(4).to_string(index=False))


if __name__ == "__main__":
    main()
