"""Shared rebalancing model code.

Used by 03_model_rebalancing to test the trained model and by
05_score_rebalancing to score a location from the dock scoring job.
The target is the behavior label already defined in our EDA.
"""
import os
import re
from uuid import uuid4

import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.neighbors import KNeighborsClassifier
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from location_features import build_location_features, build_transit_features

FEATURES = ["n_stations_250m", "n_stations_500m", "n_stations_1000m",
            "dist_nearest_m", "mean_dist_5nn_m", "mean_capacity_5nn",
            "dist_midtown_km", "dist_fidi_km", "lat", "lon",
            "dist_nearest_subway_m", "n_subway_stations_500m", "n_subway_lines_500m",
            "dist_nearest_hub_m", "borough"]
CURVE_COLUMNS = [f"{d}_{h:02d}" for d in ["weekday", "weekend"] for h in range(24)]
PATTERN_NAMES = {0: "Office / morning fill", 1: "Balanced", 2: "Runs high",
                 3: "Runs low", 4: "Residential / morning drain"}
ADVICE = {
    "Office / morning fill": "Consider removing bikes mid-morning.",
    "Residential / morning drain": "Consider morning replenishment.",
    "Balanced": "Lower routine intervention priority.",
    "Runs high": "Consider removing bikes; investigate dock capacity.",
    "Runs low": "Consider regular replenishment.",
}


def check_schema(team_schema):
    """Expect catalog.schema, matching our existing team notebooks."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", team_schema):
        raise ValueError("schema must look like workspace.team_8")
    return team_schema


def model_dir(team_schema):
    return f"/Volumes/{check_schema(team_schema).replace('.', '/')}/models"


def version_label(prefix="r"):
    # Seconds + random suffix avoid two training runs sharing a version.
    return pd.Timestamp.now(tz="UTC").strftime(prefix + "%Y%m%d_%H%M%S_") + uuid4().hex[:8]


def atomic_dump(value, path):
    """Publish a complete file rather than leave a half-written model."""
    tmp = path + "." + uuid4().hex + ".tmp"
    try:
        joblib.dump(value, tmp)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def export_eda_patterns(km, curves, names, path):
    """Export the EDA objects from the label notebook. Does not fit or rename clusters.

    curves is the EDA's DataFrame (its 'cluster' column is ignored).
    names is the EDA's checked mapping from cluster number to pattern name.
    """
    if os.path.exists(path):
        raise FileExistsError("Pattern file already exists. Keep it for stable labels; "
                              "use a new path/version for an intentional taxonomy change.")
    columns = [c for c in curves.columns if c != "cluster"]
    if columns != CURVE_COLUMNS or km.cluster_centers_.shape != (5, 48):
        raise ValueError("Expected the EDA's five clusters and ordered 48-hour profiles.")
    names = {int(k): str(v) for k, v in names.items()}
    if set(names) != set(range(5)) or set(names.values()) != set(PATTERN_NAMES.values()):
        raise ValueError("Use the five behavior names from the existing EDA.")
    saved = {"kmeans": km, "curve_columns": columns, "pattern_names": names,
             "pattern_version": version_label("p"), "clip": (0.0, 1.2)}
    os.makedirs(os.path.dirname(path), exist_ok=True)
    atomic_dump(saved, path)
    return saved


def assign_behavior_labels(curves, patterns):
    """Assign profiles to the existing centers, keeping their saved meanings."""
    missing = set(patterns["curve_columns"]) - set(curves.columns)
    if missing:
        raise ValueError(f"Missing profile columns: {sorted(missing)}")
    X = curves[patterns["curve_columns"]].astype(float)
    if not np.isfinite(X.to_numpy()).all():
        raise ValueError("Behavior profiles must have all 48 hours and finite values.")
    cluster = patterns["kmeans"].predict(X.clip(*patterns["clip"]).to_numpy())
    out = pd.DataFrame({"station_id": curves.index.astype(str), "cluster": cluster})
    out["behavior_label"] = out["cluster"].map(patterns["pattern_names"])
    out["pattern_version"] = patterns["pattern_version"]
    return out


def feature_frame(frame, features=FEATURES):
    """Keep the exact raw inputs. Never include observed fullness or labels."""
    missing = set(features) - set(frame.columns)
    if missing:
        raise ValueError(f"Missing location features: {sorted(missing)}")
    out = frame[list(features)].copy()
    for c in set(features) - {"borough"}:
        out[c] = pd.to_numeric(out[c], errors="raise")
    if out.isna().any().any() or not np.isfinite(out.drop(columns="borough").to_numpy()).all():
        raise ValueError("Location features contain missing or non-finite values.")
    out["borough"] = out["borough"].astype(str)
    return out


def make_rebalancing_model(k=10, weights="distance"):
    """Preprocessing is fitted separately inside every spatial training fold."""
    numeric = [c for c in FEATURES if c != "borough"]
    prep = ColumnTransformer([
        ("numeric", make_pipeline(SimpleImputer(strategy="median"), StandardScaler()), numeric),
        ("borough", OneHotEncoder(handle_unknown="ignore"), ["borough"]),
    ])
    return make_pipeline(prep, KNeighborsClassifier(n_neighbors=k, weights=weights))


def spatial_groups(frame):
    return (np.floor(frame["lat"] / 0.018).astype(int).astype(str) + "_" +
            np.floor(frame["lon"] / 0.024).astype(int).astype(str))


def load_rebalancing_model(team_schema):
    path = f"{model_dir(team_schema)}/rebalancing_model.joblib"
    if not os.path.exists(path):
        raise FileNotFoundError("Run 03_model_rebalancing in production mode first: " + path)
    return joblib.load(path)


def features_for_location(lat, lon, bundle):
    """Use the same reference snapshot saved with this rebalancing model."""
    if not np.isfinite([lat, lon]).all() or not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ValueError("Latitude/longitude are invalid.")
    points = pd.DataFrame({"lat": [lat], "lon": [lon]})
    feats = pd.concat([
        build_location_features(points, reference=bundle["reference_stations"]),
        build_transit_features(points, bundle["subway"]),
    ], axis=1)
    # Same coverage policy as the existing dock scorer.
    from dock_model import check_location
    problem = check_location(lat, lon, feats)
    if problem:
        raise ValueError(f"Location not scored: {problem}")
    return feature_frame(feats, bundle["features"])


def predict_rebalancing(features, bundle):
    """Return labels and KNN vote shares, not calibrated confidence estimates."""
    X = feature_frame(features, bundle["features"])
    model = bundle["final"]
    clusters = model.predict(X).astype(int)
    votes = model.predict_proba(X)
    classes = np.asarray(model.classes_, dtype=int)
    positions = {c: i for i, c in enumerate(classes)}
    out = pd.DataFrame({"pred_cluster": clusters,
                        "behavior_label": [bundle["pattern_names"][c] for c in clusters],
                        "vote_share": [float(votes[i, positions[c]]) for i, c in enumerate(clusters)]})
    out["rebalancing_advice"] = out["behavior_label"].map(ADVICE)
    for c in sorted(bundle["pattern_names"]):
        out[f"vote_cluster_{c}"] = votes[:, positions[c]] if c in positions else 0.0
    return out
