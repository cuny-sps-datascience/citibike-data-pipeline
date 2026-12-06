"""

Computes distance from each Citibike station to its nearest subway entrance and saves station_subway_dist.parquet to the data folder.
Uses stations.parquet for Citibike station coordinates and subway_entrances.csv in /data for subway entrance coordinates
"""

from pathlib import Path
import numpy as np
import pandas as pd

# paths
HERE         = Path(__file__).resolve().parent          # scripts/
DATA_DIR     = HERE.parent / "data"                     # mvp/data/
SUBWAY_CSV   = DATA_DIR / "subway_entrances.csv"
STATIONS_PAR = DATA_DIR / "stations.parquet"            # production model bundle stations file
OUT_PATH     = DATA_DIR / "station_subway_dist.parquet"


# haversine
def haversine_m(lat1, lon1, lat2, lon2):
    R = 6_371_000
    lat1, lon1, lat2, lon2 = map(np.radians, [lat1, lon1, lat2, lon2])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = np.sin(dlat / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2) ** 2
    return 2 * R * np.arcsin(np.sqrt(a))


# Get subway entrances
print("Loading subway entrances ...")
sub = pd.read_csv(SUBWAY_CSV)
sub.columns = sub.columns.str.strip()
col_map = {c.lower(): c for c in sub.columns}
lat_key = next((col_map[k] for k in col_map if "latitude"  in k), None)
lon_key = next((col_map[k] for k in col_map if "longitude" in k), None)

if lat_key is None or lon_key is None:
    print("Available columns:", list(sub.columns))
    raise ValueError("Could not find latitude/longitude columns in subway CSV.")

sub_lat = sub[lat_key].astype(float).values
sub_lon = sub[lon_key].astype(float).values
mask = np.isfinite(sub_lat) & np.isfinite(sub_lon)
sub_lat = sub_lat[mask]
sub_lon = sub_lon[mask]
print(f"  {mask.sum()} subway entrances with valid coordinates")


# Get citibike coordinates
print("Loading Citi Bike station coordinates from stations.parquet ...")
stations = (
    pd.read_parquet(STATIONS_PAR, columns=["station_id", "station_name", "station_latitude", "station_longitude"])
    .rename(columns={"station_latitude": "lat", "station_longitude": "lon"})
    .drop_duplicates("station_id")
    .dropna(subset=["lat", "lon"])
    .reset_index(drop=True)
)
stations["station_id"] = stations["station_id"].astype(str)
print(f"  {len(stations)} stations with coordinates")


# Calculating the distance 
print("Computing nearest subway entrance per station ...")
min_dists = []
for _, row in stations.iterrows():
    dists = haversine_m(row.lat, row.lon, sub_lat, sub_lon)
    min_dists.append(float(dists.min()))

stations["dist_subway_m"] = min_dists
result = stations[["station_id", "dist_subway_m"]]

print("\nResult:")
print(result.sort_values("dist_subway_m").to_string(index=False))

result.to_parquet(OUT_PATH, index=False)
print(f"\nSaved to {OUT_PATH}")