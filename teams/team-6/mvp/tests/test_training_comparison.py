import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from scipy import sparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import poisson_challenger
import release_backtest
from mvp_data import WEATHER_FEATURES, ZONE, calendar_features


def test_prepared_cohort_cannot_be_used_for_an_earlier_holdout():
    as_of = release_backtest.issue_time("2026-12-03T05:00:00Z")
    cutoff = "2026-09-01T02:55:00Z"
    release_backtest.validate_cohort_cutoff(cutoff, "2026-09-01", as_of)
    with pytest.raises(ValueError, match="selected after"):
        release_backtest.validate_cohort_cutoff(cutoff, "2026-08-01", as_of)


def test_prepared_comparison_keeps_identical_rows_and_exports_both_families(tmp_path, monkeypatch):
    class ConstantBooster:
        best_iteration = 1

        def predict(self, features, num_threads):
            return np.full(len(features), 3.0)

        def model_to_string(self):
            return "fake booster"

    monkeypatch.setattr(release_backtest, "fit_lightgbm", lambda *args, **kwargs: ConstantBooster())
    start = pd.Timestamp("2025-04-01", tz=ZONE)
    stop = pd.Timestamp("2026-01-01", tz=ZONE)
    hours = pd.date_range(start, stop, freq="h", inclusive="left").tz_convert("UTC")
    panel = pd.DataFrame({
        "station_id": "A", "target_hour_utc": hours, "departures": hours.hour % 5,
        "weather_eligible": True, "label_eligible": True,
        **dict.fromkeys(WEATHER_FEATURES, 10.0),
    })
    panel = release_backtest.label_maturity(panel)
    missing_day = "2025-08-15"
    panel = panel.loc[panel.target_hour_utc.dt.tz_convert(ZONE).dt.strftime("%Y-%m-%d").ne(missing_day)]
    skipped_hour = pd.Timestamp("2025-11-04", tz=ZONE).tz_convert("UTC")
    panel.loc[panel.target_hour_utc.eq(skipped_hour), "label_eligible"] = False
    panel.loc[panel.target_hour_utc.eq(skipped_hour + pd.Timedelta(hours=1)), "weather_eligible"] = False
    station_map = pd.DataFrame({
        "station_id": ["A"], "station_name": ["Example"], "weather_request_class": [1],
        "request_latitude": [40.75], "request_longitude": [-73.99],
    })
    output = tmp_path / "models"
    report = release_backtest.run_backtest(
        None, output, "2026-02-25T00:00Z", prepared_frame=panel, station_map=station_map,
        evaluation_window=("2025-11-04", "2025-11-06"),
    )

    predictions = pd.read_parquet(output / "rolling_predictions.parquet")
    assert len(predictions) == 70
    assert not predictions.duplicated(["station_id", "target_hour_utc"]).any()
    assert (predictions.target_hour_utc > skipped_hour + pd.Timedelta(hours=1)).all()
    assert report["release_basis"] == "prepared_panel_assumed"
    assert report["folds"][0]["validation_month"] == "2025-07"
    for metric in report["metrics"]:
        assert predictions[f"pred_{metric['model']}"].notna().all()
        assert metric["rows"] == len(predictions)
        assert metric["rmse"] >= metric["mae"]
    assert len(report["metrics"]) == 4
    lightgbm = output / report["bundles"]["lightgbm"]
    booster = json.loads((lightgbm / "manifest.json").read_text())
    assert booster["estimator_family"] == "lightgbm"
    assert booster["candidate_fit"] == report["candidate_fit"]
    assert booster["bundle_version"] != report["bundle_version"]
    assert (output / "calendar.joblib").exists()
    assert (lightgbm / "both.txt").exists()
    assert pd.read_parquet(lightgbm / "stations.parquet").equals(station_map)


def test_prepared_label_maturity_waits_for_operation_verification():
    target = pd.Timestamp("2025-11-01T07:00Z")
    published = pd.Timestamp("2025-12-22T00:00Z")
    verified = pd.Timestamp("2026-01-09T00:00Z")
    frame = pd.DataFrame({
        "target_hour_utc": [target, target],
        "label_available_at_utc": [published, pd.NaT],
        "operation_verified_at_utc": [verified, verified],
    })
    labels = release_backtest.label_maturity(frame, use_prepared_release=True)
    assert labels.label_available_at_utc.iloc[0] == verified
    assert pd.isna(labels.label_available_at_utc.iloc[1])
    assert release_backtest.mature_mask(labels, verified).tolist() == [False, False]
    assert release_backtest.mature_mask(labels, verified + pd.Timedelta(seconds=1)).tolist() == [True, False]


def test_sparse_cycles_keep_dense_counts_and_round_trip(tmp_path, monkeypatch):
    targets = pd.date_range("2025-06-03T00:00Z", periods=144, freq="h")
    stations = [str(station) for station in range(16)]
    frame = pd.MultiIndex.from_product(
        [stations, targets], names=["station_id", "target_hour_utc"]
    ).to_frame(index=False)
    frame = calendar_features(frame.assign(station_id=pd.Categorical(frame.station_id)))
    rng = np.random.default_rng(622)
    frame["departures"] = rng.poisson(4 + np.sin(frame.t_hour / 24 * 2 * np.pi))

    model = poisson_challenger.fit_glm(frame, "calendar", 0.1)
    design = model.design(frame)
    assert sparse.issparse(design)
    assert design.nnz < 12 * len(frame)
    sparse_predictions = poisson_challenger.predict_glm(model, frame, "calendar")
    monkeypatch.setattr(poisson_challenger, "SPARSE_CYCLE_MIN_STATIONS", 17)
    dense = poisson_challenger.fit_glm(frame, "calendar", 0.1)
    np.testing.assert_allclose(sparse_predictions, poisson_challenger.predict_glm(dense, frame, "calendar"),
                               atol=0.002)

    bundle = tmp_path / "calendar.joblib"
    poisson_challenger.save_glm(bundle, model)
    restored = poisson_challenger.predict_saved_glm(bundle, frame, "calendar")
    np.testing.assert_allclose(restored, sparse_predictions, rtol=0, atol=0)
