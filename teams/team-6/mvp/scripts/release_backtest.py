"""Walk-forward comparisons with label maturity and a reusable scoring bundle."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from mvp_data import MVP_ROOT, SPLITS_COMMON, TARGET, WEATHER_FEATURES, ZONE, calendar_features
from next_hour import (
    MODEL_FEATURES,
    RATE_FLOOR,
    attach_curve,
    demand_curves,
    fit_lightgbm,
    issue_time,
    load_next_hour,
    load_station_map,
    metric_row,
    poisson_log_loss,
)
from poisson_challenger import ALPHAS, fit_glm, predict_glm, save_glm

FIT_BUFFER = pd.Timedelta(minutes=5)
MIN_TRAIN_DAYS = 30
COMPARISON_MODELS = ("baseline", "glm", "lightgbm_calendar", "lightgbm")
STATION_MAP_COLUMNS = ("station_id", "station_name", "weather_request_class")


def load_release_receipts(path):
    frame = pd.read_csv(path, dtype={"target_month": str})
    frame["label_available_at_utc"] = frame.label_available_at_utc.map(issue_time)
    if (frame.target_month.duplicated().any()
            or not frame.target_month.str.fullmatch(r"\d{4}-(0[1-9]|1[0-2])").fillna(False).all()):
        raise ValueError("Expected one valid release receipt per target month.")
    month_end = pd.to_datetime(frame.target_month, format="%Y-%m") + pd.offsets.MonthBegin(1)
    if frame.label_available_at_utc.lt(month_end.dt.tz_localize(ZONE).dt.tz_convert("UTC")).any():
        raise ValueError("A full month of outcomes cannot be available before that local month ends.")
    return frame.set_index("target_month").label_available_at_utc


def label_maturity(frame, receipts=None, *, use_prepared_release=False):
    month = frame.target_hour_utc.dt.tz_convert(ZONE).dt.strftime("%Y-%m")
    if receipts is not None:
        released = pd.to_datetime(month.map(receipts.to_dict()), utc=True)
    elif use_prepared_release:
        released = pd.to_datetime(frame.label_available_at_utc, utc=True)
        month_end = pd.to_datetime(month, format="%Y-%m") + pd.offsets.MonthBegin(1)
        if released.lt(month_end.dt.tz_localize(ZONE).dt.tz_convert("UTC")).any():
            raise ValueError("Prepared label availability cannot precede the end of its target month.")
    else:
        # Reuse the earlier Team 6 retrospective assumption: last calendar
        # day of the nominal trip-file month, plus 45 days at 00:00 UTC.
        month_start = pd.to_datetime(month, format="%Y-%m", utc=True)
        released = month_start + pd.offsets.MonthEnd() + pd.Timedelta(days=45)
    if "operation_verified_at_utc" in frame:
        recency = pd.to_datetime(frame.operation_verified_at_utc, utc=True)
        released = released.where(~recency.gt(released), recency)
    return frame.assign(
        target_month=month, target_end_utc=frame.target_hour_utc + pd.Timedelta(hours=1),
        label_available_at_utc=released,
    )


def mature_mask(frame, cutoff):
    return frame.target_end_utc.le(cutoff) & frame.label_available_at_utc.lt(cutoff)


def month_cutoff(month):
    start = pd.Timestamp(month, tz=ZONE).tz_convert("UTC")
    return start - pd.Timedelta(hours=1) - FIT_BUFFER


def validate_cohort_cutoff(cohort_cutoff, start, as_of):
    if cohort_cutoff and issue_time(cohort_cutoff) > min(month_cutoff(start[:7]), as_of):
        raise ValueError("The prepared cohort was selected after the first permitted fitting time.")


def fold_inputs(frame, cutoff, min_train_days=MIN_TRAIN_DAYS):
    mature = frame.loc[mature_mask(frame, cutoff)]
    for month, validation in reversed(list(mature.groupby("target_month", sort=True))):
        dates = pd.Period(month, freq="M")
        if (validation.t_date.nunique() != dates.days_in_month
                or validation.t_date.min() != str(dates.start_time.date())
                or validation.t_date.max() != str(dates.end_time.date())):
            continue
        earlier_cutoff = month_cutoff(month)
        train = frame.loc[mature_mask(frame, earlier_cutoff)]
        if train.t_date.nunique() >= min_train_days:
            return train, validation, mature, month
    raise ValueError(f"No fully mature validation month with enough prior training at {cutoff}.")


def select_alpha(train, validation):
    losses = {}
    for alpha in ALPHAS:
        estimator = fit_glm(train, "both", alpha)
        rates = predict_glm(estimator, validation, "both")
        losses[str(alpha)] = float(poisson_log_loss(validation[TARGET], rates).mean())
    best = min(ALPHAS, key=lambda alpha: losses[str(alpha)])
    return best, losses


def prepare_panel_inputs(frame, station_map, as_of):
    required = {"station_id", "target_hour_utc", TARGET, "weather_eligible", *WEATHER_FEATURES}
    missing = required.difference(frame.columns)
    if missing:
        raise ValueError(f"Prepared training rows are missing: {', '.join(sorted(missing))}.")
    if not set(STATION_MAP_COLUMNS).issubset(station_map.columns):
        raise ValueError("Prepared station map needs station_id, station_name and weather_request_class.")
    frame = frame.copy()
    station_map = station_map.copy()
    for table in (frame, station_map):
        if table.station_id.isna().any():
            raise ValueError("Prepared station IDs cannot be missing.")
        table["station_id"] = table.station_id.astype(str)
    if (station_map[list(STATION_MAP_COLUMNS)].isna().any().any()
            or station_map.station_id.duplicated().any()
            or set(station_map.station_id) != set(frame.station_id)):
        raise ValueError("Expected one weather mapping for each prepared station.")
    frame["target_hour_utc"] = pd.to_datetime(frame.target_hour_utc, utc=True)
    if (frame.target_hour_utc.isna().any()
            or not frame.target_hour_utc.eq(frame.target_hour_utc.dt.floor("h")).all()
            or frame.duplicated(["station_id", "target_hour_utc"]).any()):
        raise ValueError("Expected one prepared label per station and UTC target hour.")
    frame[TARGET] = pd.to_numeric(frame[TARGET])
    observed = frame[TARGET].dropna()
    if not (np.isfinite(observed) & observed.ge(0) & observed.mod(1).eq(0)).all():
        raise ValueError("Prepared departures must be unknown or nonnegative integer counts.")
    for field in ("weather_eligible", "label_eligible"):
        if field in frame:
            if not pd.api.types.is_bool_dtype(frame[field]):
                raise ValueError(f"Prepared {field} must be boolean.")
            frame[field] = frame[field].fillna(False)
    frame[WEATHER_FEATURES] = frame[WEATHER_FEATURES].astype(float)
    if not np.isfinite(frame.loc[frame.weather_eligible, WEATHER_FEATURES]).all().all():
        raise ValueError("Weather-eligible rows must contain finite weather features.")
    frame = calendar_features(frame)
    ready = frame.loc[frame.t_date.le(as_of.tz_convert(ZONE).strftime("%Y-%m-%d"))]
    return (
        ready.sort_values(["station_id", "target_hour_utc"], ignore_index=True),
        station_map.sort_values("station_id", ignore_index=True),
    )


def fit_booster_for_refit(train, validation, refit, features):
    iterations = fit_lightgbm(train, features, validation).best_iteration
    return fit_lightgbm(refit, features, iterations=iterations), int(iterations)


def monthly_folds(frame, start, end, as_of, min_train_days):
    """Use only mature held-out months and fit using information available at month start."""
    if min_train_days < 1:
        raise ValueError("The initial training day minimum must be positive.")
    held_out = frame.loc[frame.t_date.between(start, end)]
    for month, test in held_out.groupby("target_month", sort=True):
        cutoff = month_cutoff(month)
        if cutoff >= as_of or not mature_mask(test, as_of).all():
            continue
        train, validation, refit, validation_month = fold_inputs(frame, cutoff, min_train_days)
        details = {
            "target_month": month, "fit_cutoff_utc": cutoff.isoformat(),
            "validation_month": validation_month, "train_rows": len(train),
            "validation_rows": len(validation), "refit_rows": len(refit),
        }
        yield test, train, validation, refit, details


def score_booster_designs(test, train, validation, refit, designs):
    scored = attach_curve(test, demand_curves(refit))
    rounds = {}
    for name, features in designs.items():
        booster, rounds[name] = fit_booster_for_refit(train, validation, refit, features)
        scored[f"pred_{name}"] = booster.predict(test[features], num_threads=4).clip(min=RATE_FLOOR)
    return scored, rounds


def run_backtest(data_dir, model_dir, as_of, receipts=None, *, prepared_frame=None, station_map=None,
                 evaluation_window=None, min_train_days=MIN_TRAIN_DAYS,
                 prepared_release_basis="prepared_panel_assumed", prepared_cohort_cutoff=None):
    """Train on common weather-eligible rows and export Poisson and LightGBM bundles."""
    as_of = issue_time(as_of)
    if min_train_days < 1:
        raise ValueError("The initial training day minimum must be positive.")
    if (prepared_frame is None) != (station_map is None):
        raise ValueError("Pass a prepared frame and its station map together.")
    if prepared_frame is None:
        checked = load_next_hour(data_dir, {"archive": (
            SPLITS_COMMON["train"][0], as_of.tz_convert(ZONE).strftime("%Y-%m-%d"),
        )})
    else:
        checked, station_map = prepare_panel_inputs(prepared_frame, station_map, as_of)
    stations = sorted(checked.station_id.astype(str).unique())
    if station_map is None:
        station_map = load_station_map(data_dir, stations)
    elif sorted(station_map.station_id.unique()) != stations:
        raise ValueError("Every prepared station must have rows by the fit cutoff.")
    known_label = checked[TARGET].notna()
    if "label_eligible" in checked:
        known_label &= checked.label_eligible
    eligible = checked.loc[known_label & checked.weather_eligible].copy()
    eligible["station_id"] = pd.Categorical(eligible.station_id, categories=stations)
    use_prepared_release = prepared_frame is not None and "label_available_at_utc" in eligible
    frame = label_maturity(eligible, receipts, use_prepared_release=use_prepared_release)
    evaluation_window = evaluation_window if evaluation_window is not None else SPLITS_COMMON["test"]
    start, end = (pd.Timestamp(day).strftime("%Y-%m-%d") for day in evaluation_window)
    if start > end:
        raise ValueError("Evaluation start date cannot be after its end date.")
    validate_cohort_cutoff(prepared_cohort_cutoff, start, as_of)
    test = frame.loc[frame.t_date.between(start, end)]
    if test.empty:
        raise ValueError(f"No eligible station-hours in the evaluation window {start} through {end}.")
    fold_reports = []
    scored_folds = []
    designs = {"lightgbm_calendar": MODEL_FEATURES["calendar"], "lightgbm": MODEL_FEATURES["both"]}
    for held_out, train, validation, refit, details in monthly_folds(frame, start, end, as_of, min_train_days):
        alpha, losses = select_alpha(train, validation)
        glm = fit_glm(refit, "both", alpha)
        scored, rounds = score_booster_designs(held_out, train, validation, refit, designs)
        scored["pred_baseline"] = scored.typical_departures.clip(lower=RATE_FLOOR)
        scored["pred_glm"] = predict_glm(glm, held_out, "both").clip(min=RATE_FLOOR)
        scored_folds.append(scored)
        fold_reports.append({
            **details,
            "latest_refit_label_utc": refit.label_available_at_utc.max().isoformat(),
            "glm_alpha": alpha, "glm_validation_log_loss": losses,
            "lightgbm_rounds": rounds["lightgbm"],
            "lightgbm_calendar_rounds": rounds["lightgbm_calendar"],
            "metrics": [metric_row(scored, name, details["target_month"]) for name in COMPARISON_MODELS],
        })
    if not scored_folds:
        raise ValueError("No held-out backtest months had mature outcomes.")
    scored = pd.concat(scored_folds, ignore_index=True)
    prediction_columns = [f"pred_{name}" for name in COMPARISON_MODELS]
    scored = scored[[*scored.columns.difference(prediction_columns, sort=False), *prediction_columns]]

    train, validation, refit, validation_month = fold_inputs(frame, as_of, min_train_days)
    unseen = sorted(set(stations).difference(refit.station_id.astype(str)))
    if unseen:
        raise ValueError(f"Stations lack mature eligible fitting rows: {', '.join(unseen)}.")
    alpha, losses = select_alpha(train, validation)
    boosters = {mode: fit_booster_for_refit(train, validation, refit, features)
                for mode, features in MODEL_FEATURES.items()}
    glm_models = {mode: fit_glm(refit, mode, alpha) for mode in MODEL_FEATURES}
    curve = demand_curves(refit)
    model_dir.mkdir(parents=True, exist_ok=False)
    lightgbm_dir = model_dir / "lightgbm"
    lightgbm_dir.mkdir()
    for mode in MODEL_FEATURES:
        save_glm(model_dir / f"{mode}.joblib", glm_models[mode])
        # Unity Catalog volumes require sequential writes.
        (lightgbm_dir / f"{mode}.txt").write_text(boosters[mode][0].model_to_string(), encoding="utf-8")
    for filename, table in {
        "demand_curves.parquet": curve,
        "stations.parquet": station_map,
    }.items():
        contents = table.to_parquet(index=False)
        for bundle in (model_dir, lightgbm_dir):
            (bundle / filename).write_bytes(contents)
    (model_dir / "rolling_predictions.parquet").write_bytes(scored.to_parquet(index=False))
    release_basis = prepared_release_basis if use_prepared_release else "month_end_plus_45_days_assumed"
    if receipts is not None:
        release_basis = "supplied_receipts"
    manifest = {
        "estimator_family": "poisson_glm", "bundle_version": model_dir.name,
        "target": "recorded_departures", "station_ids": stations, "fit_cutoff_utc": as_of.isoformat(),
        "release_basis": release_basis,
        "settings": {
            "fit_buffer_minutes": 5, "min_inner_train_days": min_train_days, "glm_alphas": ALPHAS,
            "selection_metric": "poisson_log_loss", "evaluation_window": (start, end),
        },
        "candidate_fit": {"validation_month": validation_month, "alpha": alpha,
                          "validation_log_loss": losses, "refit_rows": len(refit),
                          "lightgbm_rounds": {mode: booster[1] for mode, booster in boosters.items()}},
        "folds": fold_reports,
        "metrics": [metric_row(scored, name, "pooled") for name in COMPARISON_MODELS],
        "station_metrics": [
            {"station_id": station, **metric_row(rows, name, "pooled")}
            for station, rows in scored.groupby("station_id", sort=True)
            for name in COMPARISON_MODELS
        ],
    }
    lightgbm_manifest = dict(manifest, estimator_family="lightgbm", bundle_version=f"{model_dir.name}-lightgbm")
    (lightgbm_dir / "manifest.json").write_text(json.dumps(lightgbm_manifest, indent=2) + "\n")
    manifest["bundles"] = {"poisson_glm": ".", "lightgbm": lightgbm_dir.name}
    (model_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def read_prepared_panel(directory):
    """Read the compact locally prepared cohort without rebuilding upstream sources."""
    report = json.loads((directory / "manifest.json").read_text())
    return {
        "prepared_frame": pd.read_parquet(directory / "prepared_frame.parquet"),
        "station_map": pd.read_parquet(directory / "station_map.parquet"),
        "prepared_release_basis": report["release_basis"],
        "prepared_cohort_cutoff": report.get("cohort_fit_cutoff_utc"),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_dir", type=Path)
    parser.add_argument("--data-dir", type=Path, default=MVP_ROOT / "data")
    parser.add_argument("--fit-cutoff", required=True)
    parser.add_argument("--release-receipts", type=Path)
    parser.add_argument("--prepared-panel", type=Path)
    parser.add_argument("--evaluation-window", nargs=2, metavar=("START", "END"))
    parser.add_argument("--min-train-days", type=int, default=MIN_TRAIN_DAYS)
    args = parser.parse_args()
    receipts = load_release_receipts(args.release_receipts) if args.release_receipts else None
    inputs = read_prepared_panel(args.prepared_panel) if args.prepared_panel else {}
    report = run_backtest(
        args.data_dir, args.model_dir, args.fit_cutoff, receipts,
        evaluation_window=args.evaluation_window, min_train_days=args.min_train_days, **inputs,
    )
    print(json.dumps(report, indent=2))
