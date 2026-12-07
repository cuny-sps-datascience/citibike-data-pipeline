from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
import logging
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "web"))
import published_feed as feed


def payload(target, *, rate=7.25, station="5137.11", version="test-lightgbm"):
    issued = target - timedelta(minutes=35)
    return {
        "schema_version": 1, "model_version": version, "job_run_id": "12345",
        "issued_at_utc": issued.isoformat(), "target_hour_utc": target.isoformat(),
        "stations": [{
            "station_id": station, "station_name": "Fulton St & William St",
            "predicted_departures": rate, "model_used": "calendar", "received_at_utc": None,
        }],
    }


def current_target():
    return datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)


def test_cache_retains_latest_batch_during_corruption_and_rollback(tmp_path, monkeypatch):
    clock = [10]
    monkeypatch.setattr(feed, "monotonic", lambda: clock[0])
    path = tmp_path / "feed.json"
    current = current_target()
    path.write_text(json.dumps(payload(current)))
    loader = feed.PublishedForecasts(None, path, logging.getLogger(__name__))

    assert loader.lookup("5137.11")["forecast"]["predicted_departures"] == 7.25
    path.write_text("invalid JSON")
    clock[0] += 61
    assert loader.lookup("5137.11")["forecast"]["predicted_departures"] == 7.25
    path.write_text(json.dumps(payload(current - timedelta(hours=1), rate=3)))
    clock[0] += 61
    assert loader.lookup("5137.11")["forecast"]["predicted_departures"] == 7.25

    path.write_text(json.dumps(payload(current + timedelta(hours=1), rate=6)))
    assert loader.lookup("5137.11")["forecast"]["predicted_departures"] == 7.25
    clock[0] += 61
    assert loader.lookup("5137.11")["forecast"]["predicted_departures"] == 6
    assert loader.lookup("different") == {"status": "unavailable", "forecast": None}


def test_volume_reader_uses_one_managed_client_and_marks_old_target(monkeypatch):
    clock = [10]
    calls = []
    monkeypatch.setattr(feed, "monotonic", lambda: clock[0])
    path = "/Volumes/workspace/citibike_3h/feed/latest.json"
    content = json.dumps(payload(current_target() - timedelta(hours=2))).encode()

    def download(volume_path):
        calls.append(("download", volume_path))
        return SimpleNamespace(contents=BytesIO(content))

    def client(*, config):
        calls.append(("client", config))
        return SimpleNamespace(files=SimpleNamespace(download=download))

    sdk = ModuleType("databricks.sdk")
    sdk.WorkspaceClient = client
    config = ModuleType("databricks.sdk.config")
    config.Config = lambda **values: values
    errors = ModuleType("databricks.sdk.errors")
    errors.DatabricksError = type("DatabricksError", (Exception,), {})
    for name, module in {
        "databricks": ModuleType("databricks"),
        "databricks.sdk": sdk,
        "databricks.sdk.config": config,
        "databricks.sdk.errors": errors,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)

    loader = feed.PublishedForecasts(path, None, logging.getLogger(__name__))
    assert not calls
    assert loader.lookup("5137.11")["status"] == "stale"
    assert loader.lookup("5137.11")["job_run_id"] == "12345"
    clock[0] += 61
    assert loader.lookup("5137.11")["status"] == "stale"
    assert [call for call in calls if call[0] == "download"] == [("download", path)] * 2
    assert len([call for call in calls if call[0] == "client"]) == 1


def test_scheduled_endpoint_handles_missing_and_selected_station_without_scoring(tmp_path, monkeypatch):
    pytest.importorskip("flask")
    from app import create_app

    path = tmp_path / "scheduled.json"
    monkeypatch.setenv("TEAM6_PUBLISHED_FEED_FILE", str(path))
    # The endpoint uses the saved station set and feed. Model files are unnecessary.
    model_dir = tmp_path / "model"
    model_dir.mkdir()
    (model_dir / "manifest.json").write_text('{"bundle_version":"fixture"}')
    pd.DataFrame({
        "station_id": ["5137.11", "0000.01"],
        "station_name": ["Fulton St & William St", "Other"],
        "weather_request_class": [1, 1],
        "request_latitude": [40.7, 40.7],
        "request_longitude": [-74.0, -74.0],
    }).to_parquet(model_dir / "stations.parquet", index=False)
    app = create_app(model_dir)
    client = app.test_client()
    no_feed = client.get("/api/scheduled?station=5137.11")
    assert no_feed.status_code == 200
    assert no_feed.json == {"status": "unavailable", "forecast": None}
    assert no_feed.headers["Cache-Control"] == "no-store"
    assert client.get("/api/scheduled?station=unknown").status_code == 400
    assert client.get("/health").json["station_count"] == 2

    path.write_text(json.dumps(payload(current_target())))
    client = create_app(model_dir).test_client()
    assert client.get("/api/scheduled?station=0000.01").json["status"] == "unavailable"
    saved = client.get("/api/scheduled?station=5137.11").json
    assert saved["status"] == "available"
    assert saved["forecast"]["predicted_departures"] == 7.25
    assert saved["forecast"]["received_at_utc"] is None
