"""Rebuild static/stations-geo.json, the station coordinates the web page's map uses.

The coordinates come from stations.parquet in the model bundle, so rerun this whenever a
new bundle changes the station list:

    python build_stations_geo.py /path/to/bundle/stations.parquet
"""

import json
import sys
from pathlib import Path

import pandas as pd

OUT = Path(__file__).parent / "static" / "stations-geo.json"


def build(stations_parquet):
    stations = pd.read_parquet(stations_parquet).sort_values("station_name")
    if stations["station_id"].duplicated().any():
        raise ValueError("stations.parquet has duplicate station IDs.")
    return [
        {
            "id": row.station_id,
            "uuid": row.station_uuid,  # the ID the live Citi Bike feed uses
            "name": row.station_name,
            "lat": round(float(row.station_latitude), 6),
            "lon": round(float(row.station_longitude), 6),
            "cls": int(row.weather_request_class),
        }
        for row in stations.itertuples()
    ]


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    rows = build(sys.argv[1])
    OUT.write_text(json.dumps(rows, separators=(",", ":"), ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Wrote {len(rows)} stations to {OUT}")
