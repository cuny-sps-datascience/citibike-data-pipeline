"""Join audited station operation, released departure counts and archived forecasts."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from mvp_data import MVP_ROOT, TARGET, WEATHER_FEATURES, ZONE

STATION_HOUR = ["station_id", "target_hour_utc"]
WEATHER_HOUR = ["weather_request_class", "target_hour_utc"]
INVENTORY_FEATURES = ["num_bikes_available", "num_docks_available", "capacity"]
HOUR = pd.Timedelta(hours=1)


def read_station_map(staging):
    stations = pd.read_csv(
        staging / "operation" / "candidates.csv", dtype={"station_id": str, "station_uuid": str},
    )
    weather_classes = pd.read_csv(MVP_ROOT / "data" / "weather_request_locations.csv")
    stations = stations.merge(
        weather_classes, on=["dataset_build_id", "weather_request_class"], validate="many_to_one",
    )
    if stations.station_id.duplicated().any() or stations.station_uuid.duplicated().any():
        raise ValueError("Expected a unique trip and GBFS identity for every candidate.")
    return stations


def target_grid(stations, start, end):
    hours = pd.date_range(
        pd.Timestamp(start, tz=ZONE).tz_convert("UTC"),
        (pd.Timestamp(end) + pd.Timedelta(days=1)).tz_localize(ZONE).tz_convert("UTC"),
        freq="h", inclusive="left",
    )
    frame = pd.MultiIndex.from_product([stations.station_id, hours], names=STATION_HOUR).to_frame(index=False)
    return frame.merge(stations[["station_id", "weather_request_class"]], on="station_id", validate="many_to_one")


def with_verified_counts(frame, departures, releases):
    frame = frame.merge(departures[STATION_HOUR + [TARGET]], on=STATION_HOUR, how="left", validate="one_to_one")
    frame = frame.merge(releases, on="target_date_local", how="left", validate="many_to_one")
    target = frame.target_hour_utc
    local_clock = target.dt.tz_convert(ZONE).dt.tz_localize(None)
    repeated = local_clock.eq((target - HOUR).dt.tz_convert(ZONE).dt.tz_localize(None)) | local_clock.eq(
        (target + HOUR).dt.tz_convert(ZONE).dt.tz_localize(None)
    )
    frame["label_eligible"] = (
        ~repeated & frame.label_available_at_utc.notna()
        & frame.operation_verified_at_utc.ge(target + HOUR)
    )
    frame[TARGET] = frame[TARGET].fillna(0).where(frame.label_eligible).astype("Int64")
    return frame


def station_month_coverage(frame):
    return frame.groupby(["station_id", "target_month"]).agg(
        station_hours=("target_hour_utc", "size"), labels=("label_eligible", "sum"),
        zero_labels=("supported_zero", "sum"), weather=("weather_eligible", "sum"),
        matched=("matched", "sum"), matched_inventory=("matched_inventory", "sum"),
    ).reset_index()


def build_model_inputs(staging, start, end, first_evaluation, weather_path=None):
    from release_backtest import month_cutoff

    stations = read_station_map(staging)
    frame = target_grid(stations, start, end)
    frame["target_date_local"] = frame.target_hour_utc.dt.tz_convert(ZONE).dt.strftime("%Y-%m-%d")
    operation = pd.read_parquet(staging / "operation" / "operating_hours.parquet")
    departures = pd.read_parquet(staging / "trips" / "observed_departures.parquet")
    releases = pd.read_parquet(staging / "trips" / "daily_release_receipts.parquet")
    frame = frame.merge(operation, on=STATION_HOUR, how="left", validate="one_to_one")
    frame = with_verified_counts(frame, departures, releases)

    archive = pd.read_parquet(weather_path or staging / "weather" / "forecast_weather.parquet")
    frame = frame.merge(archive, on=WEATHER_HOUR, how="left", validate="many_to_one")
    cutoff = frame.target_hour_utc - pd.Timedelta(minutes=65)
    frame["weather_eligible"] = (
        frame.weather_eligible.eq(True)
        & frame.selected_run_available_utc.lt(cutoff)
        & frame.weather_source_origin_utc.eq(frame.target_hour_utc - 2 * HOUR)
        & np.isfinite(frame[WEATHER_FEATURES]).all(axis=1)
    )
    inventory = pd.read_parquet(staging / "operation" / "inventory_features.parquet")
    frame = frame.merge(inventory, on=STATION_HOUR, how="left", validate="one_to_one")
    frame["inventory_eligible"] = (
        frame.issue_cutoff_utc.eq(cutoff)
        & frame.observed_at_utc.le(cutoff)
        & frame.observed_at_utc.ge(cutoff - pd.Timedelta(minutes=5))
        & frame.last_reported_utc.le(frame.observed_at_utc)
        & frame[INVENTORY_FEATURES].notna().all(axis=1)
    )
    frame["matched"] = frame.label_eligible & frame.weather_eligible
    frame["matched_inventory"] = frame.matched & frame.inventory_eligible
    frame["supported_zero"] = frame[TARGET].eq(0).fillna(False)
    frame["target_month"] = frame.target_date_local.str[:7]
    coverage = station_month_coverage(frame)
    fit_cutoff = month_cutoff(first_evaluation[:7])
    fitting_rows = frame.loc[
        frame.matched & frame.label_available_at_utc.lt(fit_cutoff)
        & frame.operation_verified_at_utc.lt(fit_cutoff)
        & (frame.target_hour_utc + HOUR).le(fit_cutoff)
    ]
    training_days = fitting_rows.groupby("station_id").target_date_local.nunique()
    stations["mature_training_days"] = stations.station_id.map(training_days).fillna(0).astype(int)
    selected = stations.loc[stations.mature_training_days.ge(30)].copy()
    if selected.empty:
        raise ValueError("No station has 30 eligible training days before the first evaluation.")
    coverage["selected"] = coverage.station_id.isin(selected.station_id)
    selected_frame = frame.loc[frame.station_id.isin(selected.station_id)].copy()
    return selected_frame, selected, coverage


def main():
    from release_backtest import month_cutoff

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("staging_root", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--first-evaluation", required=True)
    parser.add_argument("--weather", type=Path)
    args = parser.parse_args()
    frame, stations, coverage = build_model_inputs(
        args.staging_root, args.start, args.end, args.first_evaluation, args.weather,
    )
    args.output.mkdir(parents=True, exist_ok=False)
    frame.to_parquet(args.output / "prepared_frame.parquet", index=False)
    stations.to_parquet(args.output / "station_map.parquet", index=False)
    coverage.to_csv(args.output / "coverage.csv", index=False)
    report = {
        "start": args.start, "end": args.end, "first_evaluation": args.first_evaluation,
        "cohort_fit_cutoff_utc": month_cutoff(args.first_evaluation[:7]).isoformat(),
        "release_basis": "supplied_daily_archive_receipts",
        "stations": stations.station_id.tolist(), "station_hours": len(frame),
        "released_labels": int(frame.label_eligible.sum()), "released_zeros": int(frame.supported_zero.sum()),
        "matched_rows": int(frame.matched.sum()), "inventory_matched_rows": int(frame.matched_inventory.sum()),
    }
    (args.output / "manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
