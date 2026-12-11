"""
build_subway_distance.py

Computes the distance from each Citibike station to its nearest subway entrance and saves the lookup
(station_id, dist_subway_m) as a parquet file. mvp_data.attach_subway_distance() joins it onto the model rows.

Inputs
    stations.parquet       Citibike station coordinates (station_id, station_latitude, station_longitude).
                           The station file from the pinned production model bundle.
    subway_entrances.csv   NYC subway entrance coordinates from MTA open data on data.ny.gov
                           (dataset id i9wp-a4ja), downloaded from
                           https://data.ny.gov/api/views/i9wp-a4ja/rows.csv?accessType=DOWNLOAD
                           Snapshot downloaded: 2026-12-05

Output
    station_subway_dist.parquet   one row per station: station_id, dist_subway_m

To regenerate the lookup from the pinned bundle :
all three paths are arguments so any location works including unity catalog volume paths on Databricks

    python build_subway_distance.py \\
        --stations <pinned bundle>/stations.parquet \\
        --subway-csv <path>/subway_entrances.csv \\
        --out <path>/station_subway_dist.parquet

With no arguments it reads and writes the mvp/data folder next to this script. The script stops with an error on
duplicate station ids or missing or invalid station coordinates. dist_subway_m is a straight line distance in
metres and not accurate walking distance. Three Governors Island docks (4631.02, 4440.02, 4374.01) map to entrances 
across the water  so walking to a subway from there is not applicable. The script sets them to NULL.
"""

import argparse
from pathlib import Path
import numpy as np
import pandas as pd

DATA_DIR = Path(__file__).resolve().parent.parent / "data"      # mvp/data/

# Governors Island docks: the nearest entrance is across the water so walking not applicable. Set to NULL
NO_SUBWAY_ACCESS = ["4631.02", "4440.02", "4374.01"]   # Soissons Landing, Yankee Ferry Terminal, Picnic Point


def haversine_m(lat1, lon1, lat2, lon2):
    R = 6_371_000
    lat1, lon1, lat2, lon2 = map(np.radians, [lat1, lon1, lat2, lon2])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = np.sin(dlat / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2) ** 2
    return 2 * R * np.arcsin(np.sqrt(a))


def load_entrances(path):
    sub = pd.read_csv(path)
    sub.columns = sub.columns.str.strip()
    col_map = {c.lower(): c for c in sub.columns}
    lat_key = next((col_map[k] for k in col_map if "latitude" in k), None)
    lon_key = next((col_map[k] for k in col_map if "longitude" in k), None)
    if lat_key is None or lon_key is None:
        print("Available columns:", list(sub.columns))
        raise ValueError("Could not find latitude/longitude columns in the subway CSV.")
    lat = sub[lat_key].astype(float).values
    lon = sub[lon_key].astype(float).values
    mask = np.isfinite(lat) & np.isfinite(lon)
    if not mask.any():
        raise ValueError("No subway entrances with valid coordinates.")
    print(f"  {mask.sum()} subway entrances with valid coordinates ({(~mask).sum()} rows skipped)")
    return lat[mask], lon[mask]


def load_stations(path):
    st = pd.read_parquet(path, columns=["station_id", "station_latitude", "station_longitude"])
    st["station_id"] = st["station_id"].astype(str)
    dup = sorted(st.loc[st.station_id.duplicated(keep=False), "station_id"].unique())
    if dup:
        raise ValueError(f"Duplicate station IDs in {path}: {dup}")
    lat = st["station_latitude"].astype(float)
    lon = st["station_longitude"].astype(float)
    ok = np.isfinite(lat) & np.isfinite(lon) & lat.between(-90, 90) & lon.between(-180, 180)
    if not ok.all():
        raise ValueError(f"Missing or invalid coordinates for station IDs: {sorted(st.station_id[~ok])}")
    print(f"  {len(st)} stations with valid coordinates")
    return pd.DataFrame({"station_id": st.station_id, "lat": lat, "lon": lon}).reset_index(drop=True)


def main(stations_path, subway_csv, out_path):
    print("Loading subway entrances ...")
    sub_lat, sub_lon = load_entrances(subway_csv)

    print("Loading Citi Bike station coordinates ...")
    stations = load_stations(stations_path)

    print("Computing nearest subway entrance per station ...")
    stations["dist_subway_m"] = [float(haversine_m(r.lat, r.lon, sub_lat, sub_lon).min())
                                 for r in stations.itertuples()]
    stations.loc[stations.station_id.isin(NO_SUBWAY_ACCESS), "dist_subway_m"] = np.nan
    result = stations[["station_id", "dist_subway_m"]]

    print("\nResult:")
    print(result.sort_values("dist_subway_m").to_string(index=False))

    result.to_parquet(out_path, index=False)
    print(f"\nSaved {len(result)} stations to {out_path}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Build the station to nearest-subway-entrance distance lookup.")
    ap.add_argument("--stations", default=str(DATA_DIR / "stations.parquet"), help="station parquet")
    ap.add_argument("--subway-csv", default=str(DATA_DIR / "subway_entrances.csv"), help="MTA subway entrances CSV")
    ap.add_argument("--out", default=str(DATA_DIR / "station_subway_dist.parquet"), help="output parquet")
    args = ap.parse_args()
    main(args.stations, args.subway_csv, args.out)
