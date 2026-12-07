"""Citi Bike station status and the Team 6 station demand scorer."""

import argparse
import hashlib
import json
import math
import os
import re
import sys
from pathlib import Path

import pandas as pd
from flask import Flask, jsonify, request, send_from_directory

WEB_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(WEB_ROOT.parent / "scripts"))

from live_bike import LiveStationFeed
from live_weather import collect_forecasts, forecast_locations
from mvp_data import WEATHER_FEATURES, ZONE
from next_hour import score_next_hour, score_weather_scenarios
from published_feed import PublishedForecasts


def target_hour(value):
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:00", value):
        raise ValueError("Choose a date and a whole hour in New York time.")
    try:
        target = pd.Timestamp(value).tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT")
    except ValueError as exc:
        raise ValueError("Choose a valid New York date and hour.") from exc
    if pd.isna(target):
        raise ValueError("This hour is skipped or repeated in New York. Choose a different hour.")
    return target.tz_convert("UTC")


def weather_values(values):
    if not isinstance(values, dict) or set(values) != set(WEATHER_FEATURES):
        raise ValueError("Enter all five weather values.")
    for field, value in values.items():
        if type(value) not in (int, float):
            raise ValueError("Weather values must be finite numbers.")
        if abs(value) > 1000 or not math.isfinite(value):
            raise ValueError("Weather values must be finite numbers within the supported range.")
        if field != "forecast_temperature_f" and value < 0:
            raise ValueError("Wind and precipitation values must be zero or greater.")
    return values


def forecast_details(row, target):
    return {
        "station": row.station_name,
        "target": target.tz_convert(ZONE).isoformat(),
        "typical": float(row.typical_departures),
        "typical_by_station_only": bool(row.observed_hours == 0),
        "model": row.estimator_family,
    }


def create_app(model_dir, *, published_forecast_path=None):
    app = Flask(__name__, static_folder=WEB_ROOT / "static", static_url_path="/assets")
    app.config["MAX_CONTENT_LENGTH"] = 16 * 1024
    manifest = json.loads((model_dir / "manifest.json").read_text())
    version = manifest.get("bundle_version") or model_dir.name
    stations = pd.read_parquet(model_dir / "stations.parquet").sort_values("station_name")
    classes = stations.set_index("station_id").weather_request_class.to_dict()
    locations = forecast_locations(stations)
    station_options = stations[["station_id", "station_name"]].to_dict("records")
    station_names = stations.set_index("station_id").station_name.to_dict()
    bike_feed = LiveStationFeed()
    feed_file = os.environ.get("TEAM6_PUBLISHED_FEED_FILE")
    feed_path = os.environ.get("TEAM6_PUBLISHED_FEED_VOLUME_PATH") or published_forecast_path
    published = PublishedForecasts(feed_path, feed_file, app.logger)

    def station_id(value):
        if not isinstance(value, str) or value not in classes:
            raise ValueError("Choose a station from the model bundle.")
        return value

    def selection(payload):
        if not isinstance(payload, dict):
            raise ValueError("Choose a station and a New York date and hour.")
        return station_id(payload.get("station")), target_hour(payload.get("target"))

    @app.errorhandler(ValueError)
    def invalid_input(error):
        return jsonify(error=str(error)), 400

    @app.get("/")
    def index():
        return send_from_directory(app.static_folder, "index.html")

    @app.get("/health")
    def health():
        return jsonify(status="ready", model_version=version, station_count=len(station_options))

    @app.get("/api/stations")
    def list_stations():
        next_hour = pd.Timestamp.now(tz="UTC").floor("h") + pd.Timedelta(hours=1)
        suggested = next_hour.tz_convert(ZONE).strftime("%Y-%m-%dT%H:00")
        try:
            target_hour(suggested)
        except ValueError:
            suggested = (next_hour + pd.Timedelta(hours=2)).tz_convert(ZONE).strftime("%Y-%m-%dT%H:00")
        return jsonify(stations=station_options, suggested_target=suggested)

    @app.get("/api/live")
    def live():
        station = station_id(request.args.get("station"))
        status = bike_feed.lookup(station)
        if status["state"] == "closed":
            return jsonify(station=station_names[station], station_status=status, estimates={}, model_version=version)
        request_class = classes[station]
        station_location = {key: value for key, value in locations.items() if key == request_class}
        forecasts, _ = collect_forecasts(station_location)
        issued = pd.Timestamp.now(tz="UTC")
        row = score_next_hour(model_dir, issued, "both", station, forecasts).iloc[0]
        method = "forecast" if row.model_used == "both" else "calendar"
        return jsonify(
            **forecast_details(row, row.target_hour_utc),
            station_status=status,
            issued_at=issued.isoformat(),
            model_version=version,
            weather_received_at=row.received_at_utc.isoformat() if pd.notna(row.received_at_utc) else None,
            model_used=row.model_used,
            estimates={method: float(row.predicted_departures)},
        )

    @app.get("/api/scheduled")
    def scheduled():
        station = station_id(request.args.get("station"))
        response = jsonify(published.lookup(station))
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.get("/api/weather")
    def weather():
        station, target = selection(request.args.to_dict())
        now = pd.Timestamp.now(tz="UTC").floor("h")
        if not now <= target < now + pd.Timedelta(days=7):
            return jsonify(error="Choose an hour in the next seven days to load weather."), 400
        request_class = classes[station]
        if request_class not in locations:
            return jsonify(error="Forecast weather is unavailable for this station."), 404
        forecasts, _ = collect_forecasts({request_class: locations[request_class]}, target)
        if not forecasts.empty:
            forecasts = forecasts.loc[forecasts.target_hour_utc.eq(target)]
        if forecasts.empty:
            return jsonify(error="Weather is unavailable for this hour. You can enter a scenario below."), 502
        row = forecasts.iloc[-1]
        return jsonify(weather=row[WEATHER_FEATURES].to_dict(), received_at=row.received_at_utc.isoformat())

    @app.post("/api/forecast")
    def forecast():
        payload = request.get_json(silent=True)
        station, target = selection(payload)
        scenarios = {
            name: weather_values(payload[name])
            for name in ("forecast", "scenario")
            if payload.get(name) is not None
        }
        predictions = score_weather_scenarios(model_dir, target, station, scenarios)
        return jsonify(
            **forecast_details(predictions.iloc[0], target),
            estimates=dict(zip(predictions.scenario, predictions.predicted_departures)),
        )

    return app


def hosted_app():
    bundle = WEB_ROOT.parent.parent / os.environ["TEAM6_MODEL_BUNDLE"]
    release = json.loads((WEB_ROOT.parent / "databricks" / "release.json").read_text())
    for filename, expected in release["bundle_sha256"].items():
        with (bundle / filename).open("rb") as source:
            if hashlib.file_digest(source, "sha256").hexdigest() != expected:
                raise ValueError(f"The deployed model file {filename} does not match the pinned release.")
    feed_path = release.get("published_forecast_path") if os.environ.get("DATABRICKS_APP_PORT") else None
    return create_app(bundle, published_forecast_path=feed_path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_dir", type=Path, help="Local next-hour model bundle")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    create_app(args.model_dir).run(host="127.0.0.1", port=args.port)
