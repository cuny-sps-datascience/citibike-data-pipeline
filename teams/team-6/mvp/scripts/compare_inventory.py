"""Measure the added value of pre-issue inventory on matching weather and label rows."""

import argparse
import json
from pathlib import Path

import pandas as pd

from build_expansion_panel import INVENTORY_FEATURES
from mvp_data import TARGET
from next_hour import MODEL_FEATURES, RATE_FLOOR, attach_curve, demand_curves, issue_time, metric_row
from release_backtest import (
    MIN_TRAIN_DAYS, fit_booster_for_refit, fold_inputs, label_maturity, mature_mask, month_cutoff,
    prepare_panel_inputs, read_prepared_panel, validate_cohort_cutoff,
)


def compare(panel, as_of, start, end, min_train_days):
    as_of = issue_time(as_of)
    validate_cohort_cutoff(panel.get("prepared_cohort_cutoff"), start, as_of)
    frame, stations = prepare_panel_inputs(panel["prepared_frame"], panel["station_map"], as_of)
    eligible = frame[TARGET].notna() & frame.label_eligible & frame.weather_eligible & frame.inventory_eligible
    frame = label_maturity(frame.loc[eligible], use_prepared_release=True)
    frame["station_id"] = pd.Categorical(frame.station_id, categories=sorted(stations.station_id))
    held_out = frame.loc[frame.t_date.between(start, end)]
    designs = {"weather": MODEL_FEATURES["both"], "inventory": MODEL_FEATURES["both"] + INVENTORY_FEATURES}
    rows, folds = [], []
    for month, test in held_out.groupby("target_month", sort=True):
        cutoff = month_cutoff(month)
        if cutoff >= as_of or not mature_mask(test, as_of).all():
            continue
        training, validation, refit, validation_month = fold_inputs(frame, cutoff, min_train_days)
        scored = attach_curve(test, demand_curves(refit))
        rounds = {}
        for name, features in designs.items():
            booster, rounds[name] = fit_booster_for_refit(training, validation, refit, features)
            scored[f"pred_{name}"] = booster.predict(test[features], num_threads=4).clip(min=RATE_FLOOR)
        rows.append(scored)
        folds.append({
            "target_month": month, "fit_cutoff_utc": cutoff.isoformat(),
            "validation_month": validation_month, "train_rows": len(training),
            "validation_rows": len(validation), "refit_rows": len(refit), "rounds": rounds,
            "metrics": [metric_row(scored, name, month) for name in designs],
        })
    if not rows:
        raise ValueError("No mature matching rows for the inventory comparison.")
    scored = pd.concat(rows, ignore_index=True)
    report = {
        "evaluation_window": [start, end], "fit_cutoff_utc": as_of.isoformat(),
        "release_basis": panel["prepared_release_basis"], "stations": scored.station_id.nunique(),
        "inventory_features": INVENTORY_FEATURES, "folds": folds,
        "metrics": [metric_row(scored, name, "pooled") for name in designs],
        "station_metrics": [
            {"station_id": station, **metric_row(group, name, "pooled")}
            for station, group in scored.groupby("station_id", sort=True)
            for name in designs
        ],
    }
    return report, scored


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prepared_panel", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--fit-cutoff", required=True)
    parser.add_argument("--evaluation-window", required=True, nargs=2, metavar=("START", "END"))
    parser.add_argument("--min-train-days", type=int, default=MIN_TRAIN_DAYS)
    args = parser.parse_args()
    report, scored = compare(
        read_prepared_panel(args.prepared_panel), args.fit_cutoff,
        *args.evaluation_window, args.min_train_days,
    )
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    scored.to_parquet(args.output / "rolling_predictions.parquet", index=False)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
