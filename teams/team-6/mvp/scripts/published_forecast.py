"""Build and publish the latest forecast after a scheduled Delta readback."""

from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
import math
from pathlib import PurePosixPath


def utc_datetime(value):
    instant = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(instant, datetime):
        raise ValueError("Forecast timestamps must be datetimes or ISO datetimes.")
    # Spark and SQL adapters can return timezone-naive values for UTC columns.
    return instant.replace(tzinfo=timezone.utc) if instant.tzinfo is None else instant.astimezone(timezone.utc)


def build_published_forecast(stations, *, model_version, job_run_id, issued_at_utc, target_hour_utc):
    if not isinstance(model_version, str) or not model_version.strip():
        raise ValueError("A forecast feed must identify its exact model version.")
    if job_run_id is None or not str(job_run_id).strip():
        raise ValueError("A forecast feed must identify its Databricks job run.")
    issue, target = utc_datetime(issued_at_utc), utc_datetime(target_hour_utc)
    if target != issue.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1):
        raise ValueError("The forecast feed must target the next full hour after its issue.")

    result = []
    station_ids = set()
    for row in stations:
        station_id, name = row["station_id"], row["station_name"]
        if not isinstance(station_id, str) or not station_id.strip() or station_id in station_ids:
            raise ValueError("Feed station IDs must be unique, nonempty strings.")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Feed stations must have names.")
        rate = float(row["predicted_departures"])
        if not math.isfinite(rate) or rate < 0:
            raise ValueError("Published departure estimates must be finite and nonnegative.")
        model_used = row["model_used"]
        if model_used not in {"both", "calendar"}:
            raise ValueError("Scheduled forecasts must use weather and calendar or the calendar fallback.")
        received = row["received_at_utc"]
        received = utc_datetime(received) if received is not None else None
        if (received is not None and received > issue) or (model_used == "both" and received is None):
            raise ValueError("Weather used by a published forecast must have been received by the issue time.")
        station_ids.add(station_id)
        result.append({
            "station_id": station_id, "station_name": name, "predicted_departures": rate,
            "model_used": model_used, "received_at_utc": received.isoformat() if received else None,
        })
    if not result:
        raise ValueError("There are no saved forecasts to publish.")

    return {
        "schema_version": 1,
        "model_version": model_version,
        "job_run_id": str(job_run_id),
        "issued_at_utc": issue.isoformat(),
        "target_hour_utc": target.isoformat(),
        "stations": sorted(result, key=lambda row: row["station_id"]),
    }


def upload_published_forecast(path, payload, *, client=None, overwrite=True):
    parts = PurePosixPath(path).parts
    if len(parts) < 6 or parts[:2] != ("/", "Volumes") or ".." in parts:
        raise ValueError("Use an absolute Unity Catalog volume file path for the forecast feed.")
    if client is None:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.config import Config

        client = WorkspaceClient(config=Config(http_timeout_seconds=10, retry_timeout_seconds=20))
    content = json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    client.files.upload(path, BytesIO(content), overwrite=overwrite)


def publish_verified_forecast(path, trigger_type, stations, **batch):
    """Best-effort publication of an already verified batch."""
    if not path:
        return {"published_forecast_status": "disabled"}
    if trigger_type.lower() != "periodic":
        return {"published_forecast_status": "skipped_non_periodic"}
    try:
        payload = build_published_forecast(stations, **batch)
        upload_published_forecast(path, payload)
    except Exception as exc:
        return {"published_forecast_status": "error", "published_forecast_error": type(exc).__name__}
    return {"published_forecast_status": "published", "published_forecast_path": path}
