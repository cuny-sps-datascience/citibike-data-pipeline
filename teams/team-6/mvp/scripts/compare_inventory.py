"""Measure the added value of pre-issue inventory on matching weather and label rows."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from build_expansion_panel import INVENTORY_FEATURES
from build_operating_hours import INVENTORY_COLUMNS, INVENTORY_FRACTIONS, INVENTORY_RATES
from mvp_data import TARGET
from next_hour import MODEL_FEATURES, issue_time, metric_row
from release_backtest import (
    MIN_TRAIN_DAYS, label_maturity, monthly_folds, prepare_panel_inputs,
    read_prepared_panel, score_booster_designs, validate_cohort_cutoff,
)


def add_inventory_history(frame, history):
    keys = ["station_id", "target_hour_utc"]
    # Match the exact same pre-issue observation that supplied the prepared stock counts.
    snapshot = ["observed_at_utc", "last_reported_utc", "issue_cutoff_utc"]
    features = INVENTORY_FRACTIONS + INVENTORY_RATES
    history = history[INVENTORY_COLUMNS + features].copy()
    for name in [keys[1], *snapshot]:
        history[name] = pd.to_datetime(history[name], utc=True)
    history["station_id"] = history.station_id.astype(str)
    if history.duplicated(keys).any():
        raise ValueError("Inventory history must have one snapshot per station and target hour.")
    return frame.merge(history, on=[*keys, *snapshot, *INVENTORY_FEATURES], how="left", validate="one_to_one")


def compare(panel, as_of, start, end, min_train_days, inventory_history=None):
    as_of = issue_time(as_of)
    validate_cohort_cutoff(panel.get("prepared_cohort_cutoff"), start, as_of)
    frame, stations = prepare_panel_inputs(panel["prepared_frame"], panel["station_map"], as_of)
    eligible = frame[TARGET].notna() & frame.label_eligible & frame.weather_eligible & frame.inventory_eligible
    frame = frame.loc[eligible]
    designs = {"weather": MODEL_FEATURES["both"], "inventory": MODEL_FEATURES["both"] + INVENTORY_FEATURES}
    if inventory_history is not None:
        frame = add_inventory_history(frame, inventory_history)
        features = INVENTORY_FRACTIONS + INVENTORY_RATES
        frame = frame.loc[np.isfinite(frame[features]).all(axis=1)]
        designs["fractions"] = MODEL_FEATURES["both"] + INVENTORY_FRACTIONS
        designs["fractions_and_changes"] = MODEL_FEATURES["both"] + features
    frame = label_maturity(frame, use_prepared_release=True)
    frame["station_id"] = pd.Categorical(frame.station_id, categories=sorted(stations.station_id))
    rows, folds = [], []
    for test, training, validation, refit, details in monthly_folds(frame, start, end, as_of, min_train_days):
        scored, rounds = score_booster_designs(test, training, validation, refit, designs)
        rows.append(scored)
        folds.append({
            **details, "rounds": rounds,
            "metrics": [metric_row(scored, name, details["target_month"]) for name in designs],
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
    if inventory_history is not None:
        report["comparison_features"] = {name: columns for name, columns in designs.items()}
        report["eligible_rows_with_history"] = len(frame)
    return report, scored


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prepared_panel", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--fit-cutoff", required=True)
    parser.add_argument("--evaluation-window", required=True, nargs=2, metavar=("START", "END"))
    parser.add_argument("--min-train-days", type=int, default=MIN_TRAIN_DAYS)
    parser.add_argument("--inventory-features", type=Path, help="Optional extended inventory Parquet")
    args = parser.parse_args()
    report, scored = compare(
        read_prepared_panel(args.prepared_panel), args.fit_cutoff,
        *args.evaluation_window, args.min_train_days,
        inventory_history=pd.read_parquet(args.inventory_features) if args.inventory_features else None,
    )
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    scored.to_parquet(args.output / "rolling_predictions.parquet", index=False)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
