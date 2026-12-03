"""Read fresh Citi Bike GBFS station state keyed by trip-file station ID."""

import json
from collections import Counter
from datetime import datetime, timezone
from threading import Lock
from time import monotonic
from urllib.request import urlopen

BASE_URL = "https://gbfs.lyft.com/gbfs/1.1/bkn/en"
FEED_MAX_AGE = 180
REPORT_MAX_AGE = 900


def fetch_feed(name):
    with urlopen(f"{BASE_URL}/{name}.json", timeout=6) as response:
        return json.load(response)


def station_ids(info):
    stations = [station for station in info["data"]["stations"] if station.get("short_name")]
    short_ids = Counter(str(station["short_name"]) for station in stations)
    uuids = Counter(station["station_id"] for station in stations)
    return {
        str(station["short_name"]): station["station_id"]
        for station in stations
        if short_ids[str(station["short_name"])] == uuids[station["station_id"]] == 1
    }


def timestamp(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc)


class LiveStationFeed:
    def __init__(self):
        self._feeds = {}
        self._lock = Lock()

    def _cached(self, name, lifetime, transform):
        with self._lock:
            now = monotonic()
            expiry, payload = self._feeds.get(name, (0, None))
            if now >= expiry:
                payload = transform(fetch_feed(name))
                self._feeds[name] = (monotonic() + lifetime, payload)
            return payload

    def lookup(self, station_id):
        try:
            ids = self._cached("station_information", 900, station_ids)
            feed = self._cached("station_status", 60, lambda value: value)
            match = [station for station in feed["data"]["stations"]
                     if station["station_id"] == ids.get(station_id)]
            if len(match) != 1:
                return {"state": "unknown"}
            row = match[0]
            now = datetime.now(timezone.utc)
            updated = timestamp(feed["last_updated"])
            reported = timestamp(row["last_reported"])
            if not (0 <= (now - updated).total_seconds() <= FEED_MAX_AGE
                    and 0 <= (now - reported).total_seconds() <= REPORT_MAX_AGE):
                return {"state": "stale"}
            bikes, docks = row["num_bikes_available"], row["num_docks_available"]
            if any(type(value) is not int or value < 0 for value in (bikes, docks)):
                return {"state": "unknown"}
            if any(row[flag] not in (0, 1) for flag in ("is_installed", "is_renting")):
                return {"state": "unknown"}
            return {
                "state": "open" if row["is_installed"] and row["is_renting"] else "closed",
                "bikes": bikes,
                "docks": docks,
                "reported_at": reported.isoformat(),
                "feed_updated_at": updated.isoformat(),
            }
        except (OSError, ValueError, KeyError, TypeError, OverflowError):
            return {"state": "unavailable"}
