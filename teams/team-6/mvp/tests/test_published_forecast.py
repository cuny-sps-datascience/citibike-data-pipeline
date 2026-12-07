import json
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import published_forecast as feed

PATH = "/Volumes/workspace/citibike_3h/team6_forecast_feed/latest.json"
BATCH = {
    "model_version": "frozen-release-lightgbm",
    "job_run_id": "17",
    "issued_at_utc": "2026-11-01T01:10:00-04:00",
    "target_hour_utc": "2026-11-01T01:00:00-05:00",
}
STATIONS = [
    {"station_id": "002", "station_name": "École", "predicted_departures": 0, "model_used": "calendar",
     "received_at_utc": None},
    {"station_id": "001", "station_name": "Station A", "predicted_departures": 2.5, "model_used": "both",
     "received_at_utc": "2026-11-01T05:09:00Z"},
]


def test_published_forecast_uses_exact_utc_batch_and_station_receipts():
    payload = feed.build_published_forecast(STATIONS, **BATCH)
    assert payload["schema_version"] == 1 and payload["job_run_id"] == "17"
    assert payload["model_version"] == BATCH["model_version"]
    assert payload["issued_at_utc"] == "2026-11-01T05:10:00+00:00"
    assert payload["target_hour_utc"] == "2026-11-01T06:00:00+00:00"
    assert payload["stations"] == [
        {**STATIONS[1], "received_at_utc": "2026-11-01T05:09:00+00:00"},
        STATIONS[0],
    ]


@pytest.mark.parametrize("rows", [
    [STATIONS[0], STATIONS[0]],
    [{**STATIONS[1], "received_at_utc": "2026-11-01T05:11:00Z"}],
    [{**STATIONS[1], "received_at_utc": None}],
    [{**STATIONS[0], "predicted_departures": float("nan")}],
])
def test_published_forecast_rejects_inconsistent_saved_data(rows):
    with pytest.raises(ValueError):
        feed.build_published_forecast(rows, **BATCH)


def test_volume_upload_supports_seed_create_only():
    upload = Mock()
    client = SimpleNamespace(files=SimpleNamespace(upload=upload))
    payload = feed.build_published_forecast(STATIONS, **BATCH)
    feed.upload_published_forecast(PATH, payload, client=client, overwrite=False)
    (path, contents), kwargs = upload.call_args
    assert path == PATH
    assert json.load(contents) == payload
    assert kwargs == {"overwrite": False}


def test_only_configured_periodic_jobs_publish_and_failure_stays_in_report(monkeypatch):
    upload = Mock(side_effect=PermissionError("private SDK diagnostic"))
    monkeypatch.setattr(feed, "upload_published_forecast", upload)
    assert feed.publish_verified_forecast("", "periodic", STATIONS, **BATCH) == {
        "published_forecast_status": "disabled",
    }
    assert feed.publish_verified_forecast(PATH, "one_time", STATIONS, **BATCH) == {
        "published_forecast_status": "skipped_non_periodic",
    }
    upload.assert_not_called()
    assert feed.publish_verified_forecast(PATH, "periodic", STATIONS, **BATCH) == {
        "published_forecast_status": "error", "published_forecast_error": "PermissionError",
    }
    upload.assert_called_once_with(PATH, feed.build_published_forecast(STATIONS, **BATCH))
    upload.side_effect = None
    assert feed.publish_verified_forecast(PATH, "periodic", STATIONS, **BATCH) == {
        "published_forecast_status": "published", "published_forecast_path": PATH,
    }
