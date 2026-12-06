import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from live_bike import LiveStationFeed


def test_live_status_checks_identity_freshness_and_keeps_empty_stations(monkeypatch):
    now = int(datetime.now(timezone.utc).timestamp())
    feeds = {
        "station_information": {"data": {"stations": [
            {"short_name": "1234.01", "station_id": "current"},
            {"short_name": "5678.01", "station_id": "old"},
            {"short_name": "5678.01", "station_id": "alternate"},
            {"short_name": "1234.02", "station_id": "stale"},
        ]}},
        "station_status": {"last_updated": now, "data": {"stations": [
            {"station_id": "current", "last_reported": now, "num_bikes_available": 0,
             "num_docks_available": 7, "is_installed": 1, "is_renting": 1},
            {"station_id": "stale", "last_reported": now - 901, "num_bikes_available": 1,
             "num_docks_available": 6, "is_installed": 1, "is_renting": 0},
        ]}},
    }
    calls = []

    def fetch_feed(name):
        calls.append(name)
        return feeds[name]

    monkeypatch.setattr("live_bike.fetch_feed", fetch_feed)
    client = LiveStationFeed()
    assert client.lookup("1234.01")["bikes"] == 0
    assert client.lookup("1234.01")["state"] == "open"
    assert client.lookup("5678.01")["state"] == "unknown"
    assert client.lookup("1234.02")["state"] == "stale"
    assert calls == ["station_information", "station_status"]

    feeds["station_status"]["data"]["stations"][0]["is_renting"] = 0
    assert LiveStationFeed().lookup("1234.01")["state"] == "closed"
