"""Shared dock-capacity scoring code.

Used by 03_model_dock_capacity to test the trained model and by 04_score_location to score a location clicked in the app, so both always compute predictions the same way
"""
import joblib
import pandas as pd
from location_features import build_location_features, build_transit_features

# My attempt to focus on ny and remove jersey
NJ_LON_CUTOFF = -74.022          
NJ_LAT_MIN = 40.68               
MAX_DIST_TO_NETWORK_M = 2000     


def model_dir(team_schema):
    """Unity Catalog volume where our team's models are saved."""
    return f"/Volumes/{team_schema.replace('.', '/')}/models"


def load_dock_model(team_schema):
    """Load the saved model bundle """
    return joblib.load(f"{model_dir(team_schema)}/dock_model.joblib")


def make_request_id(lat, lon, model_version):
    return f"{lat:.4f}_{lon:.4f}_{model_version}"


def location_features(lat, lon, all_stations, subway, features):
    """Location features for one point."""
    point = pd.DataFrame({"lat": [lat], "lon": [lon]})
    return pd.concat([build_location_features(point, reference=all_stations),
                      build_transit_features(point, subway)], axis=1)[features]


def check_location(lat, lon, feats):
    """Return a reason the point can't be scored, or None if it's inside the area we cover."""
    if lon < NJ_LON_CUTOFF and lat > NJ_LAT_MIN:
        return "west of the Hudson (New Jersey is not covered)"
    if feats["dist_nearest_m"].iloc[0] > MAX_DIST_TO_NETWORK_M:
        return f"more than {MAX_DIST_TO_NETWORK_M / 1000:.0f} km from the Citi Bike network"
    return None


def predict_docks(lat, lon, bundle, all_stations, subway):
    """Suggested docks with a low/high range for one location. Returns (mid, low, high, features)."""
    feats = location_features(lat, lon, all_stations, subway, bundle["features"])
    X = (pd.get_dummies(feats, columns=["borough"], dtype=int)
         .reindex(columns=bundle["feature_columns"], fill_value=0))
    mid = bundle["final"].predict(X)[0]
    low = min(bundle["q_low"].predict(X)[0], mid)     # the range always contains the prediction
    high = max(bundle["q_high"].predict(X)[0], mid)
    return round(mid), round(low), round(high), feats
