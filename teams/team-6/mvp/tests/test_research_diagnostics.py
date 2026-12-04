import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from build_operating_hours import ISSUE_LEAD, station_hours
from count_diagnostics import departure_error_slices
from forecast_dashboard import forecast_freshness, replay_window, station_map_rows


def test_count_diagnostics_retains_zero_and_uses_local_hours():
    rows = pd.DataFrame({
        "station_id": ["a", "b", "c", "d"],
        "target_hour_utc": ["2026-09-05T01:00Z"] * 4,
        "departures": [0, 7, np.nan, 3],
        "pred_model": [2, 3, 8, 3],
        "forecast_precipitation_in": [0.005, 0.1, 0.2, np.nan],
    })
    stats = departure_error_slices(rows, {"model": "pred_model"}).set_index(["slice", "value"])
    assert stats.loc[("overall", "all"), "rows"] == 3
    assert stats.loc[("local_hour", "21"), "mean_signed_error"] == pytest.approx(-2 / 3)
    assert stats.loc[("forecast_precipitation", "dry"), "mean_actual"] == 0
    assert stats.loc[("forecast_precipitation", "wet"), "mae"] == 4
    assert stats.loc[("forecast_precipitation", "unknown"), "mae"] == 0


def test_map_does_not_use_status_from_a_different_issue():
    as_of = pd.Timestamp("2026-12-03T00:00:00Z")
    issue = pd.DataFrame({
        "station_id": ["a", "b"], "station_name": ["A", "B"],
        "model_name": "team6", "model_version": "1", "issued_at_utc": as_of,
        "target_hour_utc": as_of + pd.Timedelta(hours=1),
        "received_at_utc": [as_of - pd.Timedelta(minutes=15), pd.NaT],
        "model_used": ["both", "calendar"], "requested_model": "both",
        "predicted_departures": [0.0, 3.5], "status": "pending_hour",
    })
    geometry = pd.DataFrame({
        "station_id": ["a", "b", "c"], "station_name": ["A", "B", "C"],
        "station_latitude": [40.7, np.nan, 40.8], "station_longitude": [-73.9, np.nan, -74.0],
    })
    status = pd.DataFrame({
        "station_id": ["a", "b"], "station_state": ["stale", "closed"],
        "issued_at_utc": [as_of - pd.Timedelta(hours=1), as_of],
    })
    mapped = station_map_rows(issue, geometry, status).set_index("station_id")
    assert mapped.station_state.to_dict() == {"a": "unknown", "b": "closed", "c": "unknown"}
    assert mapped.forecast_available.to_dict() == {"a": True, "b": True, "c": False}
    assert mapped.has_coordinates.to_dict() == {"a": True, "b": False, "c": True}
    summary = forecast_freshness(issue, as_of).iloc[0]
    assert summary.scored_rows == 0
    assert summary.observed_fallback_rows == 1
    assert summary.oldest_weather_at_issue_minutes == 15
    assert replay_window(as_of, 1) == (as_of + pd.Timedelta(hours=1), as_of + pd.Timedelta(hours=2))


def test_inventory_features_use_only_continuous_earlier_polls():
    cutoff = 3600
    times = np.arange(0, cutoff + 301, 300)
    polls = pd.DataFrame({
        "polled_at": times, "ts": times, "last_reported": times, "info_reported_at": 0,
        "is_installed": 1, "is_renting": 1, "lat": 40.7, "lon": -74.0, "capacity": 24,
        "num_bikes_available": np.arange(len(times)), "num_docks_available": 24 - np.arange(len(times)),
    })
    polls.loc[polls.polled_at.eq(cutoff + 300), "num_bikes_available"] = 99
    _, inventory = station_hours(polls, np.array([cutoff + ISSUE_LEAD]), extended_inventory=True)
    observation = inventory.iloc[0]
    assert observation.observed_at_utc == cutoff
    assert observation.bike_fraction == 0.5
    assert observation.bike_change_per_min_5m == pytest.approx(0.2)
    assert observation.dock_change_per_min_30m == pytest.approx(-0.2)
    _, interrupted = station_hours(
        polls.loc[polls.polled_at.ne(cutoff - 600)], np.array([cutoff + ISSUE_LEAD]), extended_inventory=True,
    )
    assert np.isnan(interrupted.iloc[0].dock_change_per_min_30m)
    assert interrupted.iloc[0].bike_change_per_min_5m == pytest.approx(0.2)
