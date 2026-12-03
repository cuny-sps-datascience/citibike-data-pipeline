"""Prepare freshness and station map views from an issue-pinned monitor replay."""

import numpy as np
import pandas as pd

from forecast_storage import MODEL_KEY
from next_hour import MAX_WEATHER_AGE, issue_time

ISSUE_KEY = [*MODEL_KEY, "issued_at_utc", "target_hour_utc"]
COORDINATES = ["station_latitude", "station_longitude"]
STATION_STATES = ("operating", "closed", "stale", "unknown")


def replay_window(as_of, lookback_hours):
    as_of = issue_time(as_of)
    if not 1 <= lookback_hours <= 168:
        raise ValueError("Replay lookback must be between 1 and 168 hours.")
    next_target = as_of.floor("h") + pd.Timedelta(hours=1)
    return next_target - pd.Timedelta(hours=lookback_hours - 1), next_target + pd.Timedelta(hours=1)


def forecast_freshness(rows, as_of):
    issue_age = (issue_time(as_of) - rows.issued_at_utc).dt.total_seconds() / 60
    received = pd.to_datetime(rows.get("received_at_utc", pd.NaT), utc=True)
    weather_age = (rows.issued_at_utc - received).dt.total_seconds() / 60
    requested = rows.get("requested_model", pd.Series(pd.NA, index=rows.index))
    fallback = requested.isin(["both", "weather"]) & rows.model_used.eq("calendar")
    return rows.assign(
        issue_age_minutes=issue_age, weather_age_at_issue_minutes=weather_age,
        fresh_weather=weather_age.between(0, MAX_WEATHER_AGE.total_seconds() / 60),
        calendar_fallback=fallback, scored=rows.status.eq("scored"),
    ).groupby(ISSUE_KEY, observed=True, dropna=False).agg(
        forecast_rows=("station_id", "size"), issue_age_minutes=("issue_age_minutes", "max"),
        fresh_weather_rows=("fresh_weather", "sum"),
        oldest_weather_at_issue_minutes=("weather_age_at_issue_minutes", "max"),
        observed_fallback_rows=("calendar_fallback", "sum"), scored_rows=("scored", "sum"),
    ).reset_index()


def station_map_rows(issue, geometry, status=None):
    """Compare a single saved issue with the expected stations and optional issue-time evidence."""
    if len(issue[ISSUE_KEY].drop_duplicates()) != 1:
        raise ValueError("Choose one model version, issue and target for a station map.")
    geometry = geometry[["station_id", "station_name", *COORDINATES]].copy()
    geometry["station_id"] = geometry.station_id.astype(str)
    selected = issue[["station_id", "station_name", "predicted_departures", "status"]]
    mapped = geometry.merge(selected, on="station_id", how="outer", suffixes=("", "_saved"),
                            validate="one_to_one", indicator=True)
    mapped["station_name"] = mapped.station_name.fillna(mapped.pop("station_name_saved"))
    mapped["forecast_available"] = mapped.pop("_merge").ne("left_only")
    if status is not None:
        status = status.loc[pd.to_datetime(status.issued_at_utc, utc=True).eq(issue.issued_at_utc.iloc[0]),
                            ["station_id", "station_state"]].assign(station_id=lambda table: table.station_id.astype(str))
        if not status.station_state.isin(STATION_STATES).all():
            raise ValueError("Station state must be operating, closed, stale or unknown.")
        mapped = mapped.merge(status, on="station_id", how="left", validate="one_to_one")
    else:
        mapped["station_state"] = "unknown"
    mapped["station_state"] = mapped.station_state.fillna("unknown")
    coords = mapped[COORDINATES].astype(float)
    mapped["has_coordinates"] = coords.station_latitude.between(-90, 90) & coords.station_longitude.between(-180, 180)
    return mapped


def plot_station_demand(mapped):
    from matplotlib import pyplot as plt

    figure, axis = plt.subplots(figsize=(7, 7), layout="constrained")
    mapped = mapped.loc[mapped.has_coordinates]
    rates = mapped.predicted_departures.astype(float)
    available = mapped.forecast_available & np.isfinite(rates)
    if available.any():
        points = mapped.loc[available]
        markers = axis.scatter(points.station_longitude, points.station_latitude,
                               c=rates[available], cmap="viridis", s=58, vmin=0)
        figure.colorbar(markers, ax=axis, label="Predicted departures/hour")
    for mask, marker, color, label in (
        (~available, "+", "gray", "Missing forecast"),
        (mapped.station_state.eq("closed"), "x", "red", "Closed"),
        (mapped.station_state.eq("stale"), "x", "orange", "Stale status"),
        (mapped.station_state.eq("unknown"), "o", "gray", "Unknown status"),
    ):
        if mask.any():
            points = mapped.loc[mask]
            style = {"edgecolors": color, "facecolors": "none"} if marker == "o" else {"color": color}
            axis.scatter(points.station_longitude, points.station_latitude, marker=marker, s=95,
                         label=label, **style)
    if axis.get_legend_handles_labels()[0]:
        axis.legend()
    axis.set(title="Station demand at the saved issue", xlabel="Longitude", ylabel="Latitude")
    if not mapped.empty:
        axis.set_aspect(1 / np.cos(np.radians(mapped.station_latitude.mean())))
    return figure
