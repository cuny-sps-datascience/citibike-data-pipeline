r"""
Regression checks for the opt in dist_subway_m feature (PR 105).

The subway feature is off by default, so everything that worked before must still work:
  1. FEATURES is unchanged and dist_subway_m is only in SUBWAY_FEATURES.
  2. build_frame() with the default with_subway=False has no dist_subway_m column.
  3. The join validates many to one and reports stations with no distance.
  4. The shipped lookup covers every station in the pinned bundle station file.
  5. The existing pinned bundle still scores with the flag off (needs a bundle, see below).

Run from the repo root:
    pytest teams/team-6/mvp/tests/test_subway_optin.py

Check 5 is skipped unless you set an environment variable called PINNED_BUNDLE_DIR in your own shell. It
must point at the folder of the pinned production bundle that holds manifest.json, stations.parquet,
demand_curves.parquet and the model files. 

    Windows (Anaconda Prompt):  set PINNED_BUNDLE_DIR=D:\path\to\bundle\lightgbm
    Windows (PowerShell):       $env:PINNED_BUNDLE_DIR="D:\path\to\bundle\lightgbm"
    Mac / Linux:                export PINNED_BUNDLE_DIR=/path/to/bundle/lightgbm

then run 

    pytest teams/team-6/mvp/tests/test_subway_optin.py

Without it, checks 1 to 4 still run and check 5 shows as skipped.

"""
import os
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

MVP = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(MVP / "scripts"))
from mvp_data import FEATURES, SUBWAY_FEATURES, attach_subway_distance, build_frame
from next_hour import RATE_FLOOR, score_next_hour

LOOKUP = MVP / "data" / "station_subway_dist.parquet"
STATIONS = MVP / "data" / "stations.parquet"
GOVERNORS_ISLAND = {"4631.02", "4440.02", "4374.01"}


def tiny_hourly():
    hours = pd.date_range("2025-01-06 12:00", periods=6, freq="h", tz="UTC")
    return pd.DataFrame({
        "station_id": ["A"] * 6 + ["B"] * 6,
        "station_name": ["Station A"] * 6 + ["Station B"] * 6,
        "hour_utc": list(hours) * 2,
        "departures": [1, 2, 3, 4, 5, 6, 6, 5, 4, 3, 2, 1],
    })


def test_subway_feature_is_not_in_the_default_feature_list():
    assert "dist_subway_m" not in FEATURES
    assert SUBWAY_FEATURES == ["dist_subway_m"]


def test_build_frame_default_has_no_subway_column():
    splits = {"train": ("2025-01-01", "2025-12-31")}
    frame = build_frame(tiny_hourly(), splits=splits)
    assert "dist_subway_m" not in frame.columns
    assert set(FEATURES) <= set(frame.columns)
    with pytest.warns(UserWarning, match="dist_subway_m is missing"):     # fake stations A and B are not in the lookup
        with_subway = build_frame(tiny_hourly(), splits=splits, with_subway=True)
    assert len(with_subway) == len(frame)          # opting in must not add or drop rows


def test_attach_validates_join_and_reports_missing_stations(tmp_path):
    lookup = tmp_path / "dist.parquet"
    pd.DataFrame({"station_id": ["A", "B"], "dist_subway_m": [100.0, np.nan]}).to_parquet(lookup)
    df = pd.DataFrame({"station_id": ["A", "A", "B", "C"]})

    with pytest.warns(UserWarning, match="missing for 2 of 4 rows"):
        out = attach_subway_distance(df, lookup)
    assert len(out) == len(df)
    with pytest.raises(ValueError, match="missing for 2 of 4 rows"):
        attach_subway_distance(df, lookup, strict=True)

    pd.DataFrame({"station_id": ["A", "A"], "dist_subway_m": [1.0, 2.0]}).to_parquet(lookup)
    with pytest.raises(Exception, match="many-to-one"):      # duplicate station ids in the lookup
        attach_subway_distance(df, lookup)


def test_shipped_lookup_covers_the_pinned_bundle_stations():
    lookup = pd.read_parquet(LOOKUP)
    stations = pd.read_parquet(STATIONS)
    assert lookup.station_id.is_unique
    assert set(lookup.station_id.astype(str)) == set(stations.station_id.astype(str))
    assert set(lookup.loc[lookup.dist_subway_m.isna(), "station_id"].astype(str)) == GOVERNORS_ISLAND
    assert (lookup.dist_subway_m.dropna() > 0).all()


@pytest.mark.skipif(not os.environ.get("PINNED_BUNDLE_DIR"), reason="set PINNED_BUNDLE_DIR to run")
def test_pinned_bundle_still_scores_with_subway_off():
    bundle = Path(os.environ["PINNED_BUNDLE_DIR"])
    with warnings.catch_warnings():
        warnings.simplefilter("error")                  # no new warnings from the old path
        scored = score_next_hour(bundle, pd.Timestamp("2026-08-10 12:00", tz="UTC"), mode="calendar")
    assert len(scored) == len(pd.read_parquet(bundle / "stations.parquet"))
    assert "dist_subway_m" not in scored.columns
    assert np.isfinite(scored.predicted_departures).all()
    assert (scored.predicted_departures >= RATE_FLOOR).all()
    assert set(scored.station_id.astype(str)) <= set(pd.read_parquet(LOOKUP).station_id.astype(str))
