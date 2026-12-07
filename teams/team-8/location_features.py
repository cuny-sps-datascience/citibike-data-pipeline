"""Location features for any point in NYC.

Used for existing stations (training) and for brand-new candidate sites
(prediction), so the models always see the same inputs. Pure pandas / numpy /
scikit-learn, so any notebook in this folder can import it:

    from location_features import build_location_features, build_transit_features
"""
import numpy as np
import pandas as pd
from sklearn.neighbors import BallTree

EARTH_RADIUS_M = 6_371_000

# Manhattan reference points
# I am using this to guage how close/far it is to the city
LANDMARKS = {"midtown": (40.7580, -73.9855),   # Times Square
             "fidi": (40.7075, -74.0113)}      # Financial District


def haversine_m(lat1, lon1, lat2, lon2):
    """Distance in meters between points given in degrees."""
    lat1, lon1, lat2, lon2 = np.radians(lat1), np.radians(lon1), np.radians(lat2), np.radians(lon2)
    a = (np.sin((lat2 - lat1) / 2) ** 2
         + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2)
    return 2 * EARTH_RADIUS_M * np.arcsin(np.sqrt(a))


def make_tree(df):
    """A BallTree for fast 'what's nearby' lookups (needs lat, lon columns). This is an attempt to cut down on compute for determining the nearest stations as opposed to calculating the distances bewteen the point and every station"""
    return BallTree(np.radians(df[["lat", "lon"]].values), metric="haversine")


def build_location_features(points, reference, exclude_self=False, k=5):
    """
    Features from the existing Citi Bike station network.

    points:       DataFrame with lat, lon (the locations to describe)
    reference:    existing stations with lat, lon, typical_capacity
    exclude_self: True when the points ARE the reference stations,
                  so a station is not counted as its own neighbor
    """
    tree = make_tree(reference)
    pts = np.radians(points[["lat", "lon"]].values)
    skip = 1 if exclude_self else 0
    out = pd.DataFrame(index=points.index)

    # How dense is the bike network around this point?
    for r in [250, 500, 1000]:
        out[f"n_stations_{r}m"] = tree.query_radius(pts, r=r / EARTH_RADIUS_M, count_only=True) - skip

    # How far away are the nearest stations, and how big are they?
    dist, idx = tree.query(pts, k=k + skip)
    dist, idx = dist[:, skip:], idx[:, skip:]
    capacities = reference["typical_capacity"].values
    out["dist_nearest_m"] = dist[:, 0] * EARTH_RADIUS_M
    out[f"mean_dist_{k}nn_m"] = dist.mean(axis=1) * EARTH_RADIUS_M
    out[f"mean_capacity_{k}nn"] = capacities[idx].mean(axis=1)

    # Distance to the Manhattan core
    for name, (lat, lon) in LANDMARKS.items():
        out[f"dist_{name}_km"] = haversine_m(points["lat"].values, points["lon"].values, lat, lon) / 1000

    out["lat"] = points["lat"].values
    out["lon"] = points["lon"].values
    return out


def build_transit_features(points, subway, radius_m=500, min_hub_lines=3):
    """
    Subway access for each point.
    """
    pts = np.radians(points[["lat", "lon"]].values)
    out = pd.DataFrame(index=points.index)

    # Nearest subway station, and which borough it is in
    tree = make_tree(subway)
    dist, idx = tree.query(pts, k=1)
    out["dist_nearest_subway_m"] = dist[:, 0] * EARTH_RADIUS_M
    out["borough"] = subway["borough"].values[idx[:, 0]]

    # Subway stations and distinct lines within the radius
    nearby = tree.query_radius(pts, r=radius_m / EARTH_RADIUS_M)
    routes = subway["routes"].values
    n_stations, n_lines = [], []
    for station_indices in nearby:
        lines = set()
        for j in station_indices:
            lines.update(routes[j].split())
        n_stations.append(len(station_indices))
        n_lines.append(len(lines))
    out[f"n_subway_stations_{radius_m}m"] = n_stations
    out[f"n_subway_lines_{radius_m}m"] = n_lines

    # Local center: nearest station served by several lines
    hubs = subway[subway["n_lines"] >= min_hub_lines]
    hub_dist, _ = make_tree(hubs).query(pts, k=1)
    out["dist_nearest_hub_m"] = hub_dist[:, 0] * EARTH_RADIUS_M
    return out