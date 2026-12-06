"""Summarize or plot departure-count errors from saved evaluation rows."""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from mvp_data import TARGET, ZONE

PRECIPITATION = "forecast_precipitation_in"
WET_THRESHOLD_INCHES = 0.005


def departure_error_slices(rows, prediction_columns, *, actual_column=TARGET, group_by=()):
    """Report scored counts; positive signed error means forecast above actual."""
    group_by = list(group_by)
    dimensions = rows[group_by + ["station_id"]].copy()
    dimensions["local_hour"] = pd.to_datetime(rows.target_hour_utc, utc=True).dt.tz_convert(ZONE).dt.hour
    if PRECIPITATION in rows:
        precip = rows[PRECIPITATION].astype(float)
        weather = np.select(
            [~np.isfinite(precip) | precip.lt(0), precip.gt(WET_THRESHOLD_INCHES)],
            ["unknown", "wet"], default="dry",
        )
    else:
        weather = "unknown"
    dimensions["forecast_precipitation"] = weather
    observed = rows[actual_column].astype(float)
    groups = [*group_by, "model", "slice", "value"]
    summaries = []
    for model, prediction in prediction_columns.items():
        forecast = rows[prediction].astype(float)
        valid = np.isfinite(observed) & np.isfinite(forecast) & observed.ge(0) & forecast.ge(0)
        signed_error = forecast[valid] - observed[valid]
        matched = dimensions.loc[valid].assign(
            model=model, actual=observed[valid], forecast=forecast[valid], signed_error=signed_error,
            absolute_error=signed_error.abs(), squared_error=signed_error.pow(2), overall="all",
        )
        for dimension in ("overall", "local_hour", "station_id", "forecast_precipitation"):
            selected = matched.assign(slice=dimension, value=matched[dimension].astype("string"))
            scores = selected.groupby(groups, observed=True, dropna=False).agg(
                rows=("actual", "size"), mean_actual=("actual", "mean"), mean_prediction=("forecast", "mean"),
                mean_signed_error=("signed_error", "mean"), mae=("absolute_error", "mean"),
                mean_squared_error=("squared_error", "mean"),
            ).reset_index()
            scores["rmse"] = np.sqrt(scores.pop("mean_squared_error"))
            summaries.append(scores)
    return pd.concat(summaries, ignore_index=True)


def plot_hourly_diagnostics(summary):
    """Plot the local-hour slices from a single evaluation or selected model version."""
    from matplotlib import pyplot as plt

    hours = summary.loc[summary.slice.eq("local_hour")].copy()
    hours["hour"] = hours.value.astype(int)
    figure, (counts, errors) = plt.subplots(2, 1, sharex=True, figsize=(10, 6), layout="constrained")
    for model, values in hours.sort_values("hour").groupby("model"):
        line, = counts.plot(values.hour, values.mean_prediction, label=model)
        counts.plot(values.hour, values.mean_actual, linestyle=":", color=line.get_color())
        errors.plot(values.hour, values.mean_signed_error, color=line.get_color())
    counts.set(title="Hourly departure counts (dotted lines are observed)", ylabel="Departures/hour")
    if not hours.empty:
        counts.legend()
    errors.axhline(0, color="gray", linewidth=1)
    errors.set(xlabel="Target hour in New York", ylabel="Forecast − observed", xticks=range(0, 24, 2))
    return figure


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("predictions", type=Path, help="Saved rolling_predictions.parquet")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    rows = pd.read_parquet(args.predictions)
    models = {name.removeprefix("pred_"): name for name in rows if name.startswith("pred_")}
    if not models:
        parser.error("No pred_* columns were found.")
    summary = departure_error_slices(rows, models)
    args.output.mkdir(parents=True, exist_ok=False)
    summary.to_csv(args.output / "count_error_slices.csv", index=False)
    plot_hourly_diagnostics(summary).savefig(args.output / "hourly_count_errors.png", dpi=160)


if __name__ == "__main__":
    main()
