"""Read the latest completed hourly batch without calling the model."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from http.client import HTTPException
import json
import math
from pathlib import Path
from threading import Lock
from time import monotonic

CACHE_SECONDS = 60
MAX_BYTES = 128 * 1024


def utc_timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Forecast timestamps must be strings with a UTC offset.")
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        raise ValueError("Forecast timestamps must include a UTC offset.")
    return stamp.astimezone(timezone.utc)


def required_text(record, name):
    value = record.get(name)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Missing forecast field {name}.")
    return value


@dataclass(frozen=True)
class ScheduledBatch:
    model_version: str
    job_run_id: str
    issued: datetime
    target: datetime
    stations: dict

    @property
    def key(self):
        return self.target, self.issued


def read_batch(stream):
    body = stream.read(MAX_BYTES + 1)
    if len(body) > MAX_BYTES:
        raise ValueError("The published forecast feed exceeds its size limit.")
    payload = json.loads(body)
    if (not isinstance(payload, dict) or type(payload.get("schema_version")) is not int
            or payload["schema_version"] != 1):
        raise ValueError("Unsupported forecast feed schema.")
    issued = utc_timestamp(payload.get("issued_at_utc"))
    target = utc_timestamp(payload.get("target_hour_utc"))
    if target != target.replace(minute=0, second=0, microsecond=0) or issued >= target:
        raise ValueError("Invalid scheduled forecast issue or target hour.")

    rows = payload.get("stations")
    if not isinstance(rows, list) or not rows:
        raise ValueError("The published batch has no station forecasts.")
    stations = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Invalid scheduled station record.")
        station = required_text(row, "station_id")
        if station in stations:
            raise ValueError("A station appears twice in the published batch.")
        rate = row.get("predicted_departures")
        if type(rate) not in (int, float) or not math.isfinite(rate) or rate < 0:
            raise ValueError("Scheduled departure estimates must be finite and nonnegative.")
        mode = row.get("model_used")
        if mode not in ("both", "weather", "calendar"):
            raise ValueError("Unknown scheduled forecast input mode.")
        raw_receipt = row.get("received_at_utc")
        receipt = utc_timestamp(raw_receipt) if raw_receipt is not None else None
        if (receipt is None and mode != "calendar") or (receipt is not None and receipt > issued):
            raise ValueError("Scheduled weather must have arrived by issue time.")
        stations[station] = {
            "station_id": station, "station_name": required_text(row, "station_name"),
            "predicted_departures": rate, "model_used": mode,
            "received_at_utc": receipt.isoformat() if receipt is not None else None,
        }
    return ScheduledBatch(
        required_text(payload, "model_version"), required_text(payload, "job_run_id"), issued, target, stations,
    )


class PublishedForecasts:
    def __init__(self, volume_path, file_path, logger):
        self.volume_path = volume_path
        self.file_path = Path(file_path) if file_path else None
        self.logger = logger
        self._client = None
        self._batch = None
        self._refresh_at = 0
        self._lock = Lock()

    def _read_volume(self):
        if not self.volume_path.startswith("/Volumes/"):
            raise ValueError("Use an absolute Unity Catalog volume path for the forecast feed.")
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.config import Config
        from databricks.sdk.errors import DatabricksError

        try:
            if self._client is None:
                self._client = WorkspaceClient(config=Config(http_timeout_seconds=4, retry_timeout_seconds=4))
            response = self._client.files.download(self.volume_path)
            if response.contents is None:
                raise ValueError("The forecast download has no body.")
            with response.contents as stream:
                return read_batch(stream)
        except DatabricksError as exc:
            raise OSError("The Unity Catalog forecast feed is unavailable.") from exc

    def _read_local(self):
        with self.file_path.open("rb") as stream:
            return read_batch(stream)

    def _refresh(self):
        if not self.file_path and not self.volume_path:
            return
        try:
            incoming = self._read_local() if self.file_path else self._read_volume()
        except (ImportError, OSError, ValueError, RuntimeError, HTTPException, OverflowError) as error:
            self.logger.debug("Scheduled forecast source unavailable (%s)", type(error).__name__)
            return
        if self._batch is None or incoming.key >= self._batch.key:
            self._batch = incoming

    def lookup(self, station):
        if monotonic() >= self._refresh_at and self._lock.acquire(blocking=False):
            try:
                now = monotonic()
                if now >= self._refresh_at:
                    self._refresh_at = now + CACHE_SECONDS
                    self._refresh()
            finally:
                self._lock.release()

        batch = self._batch
        if batch is None or station not in batch.stations:
            return {"status": "unavailable", "forecast": None}
        stale = datetime.now(timezone.utc) >= batch.target + timedelta(hours=1)
        return {
            "schema_version": 1,
            "status": "stale" if stale else "available",
            "model_version": batch.model_version,
            "job_run_id": batch.job_run_id,
            "issued_at_utc": batch.issued.isoformat(),
            "target_hour_utc": batch.target.isoformat(),
            "forecast": batch.stations[station],
        }
