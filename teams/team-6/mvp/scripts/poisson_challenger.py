"""Regularized count regression with station-specific daily cycles."""

from io import BytesIO

import joblib
import numpy as np
import pandas as pd
from scipy import sparse
from sklearn.compose import ColumnTransformer, make_column_selector
from sklearn.linear_model import PoissonRegressor
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from threadpoolctl import threadpool_limits

from mvp_data import TARGET, WEATHER_FEATURES

ALPHAS = (0.01, 0.1, 1.0)
SPARSE_CYCLE_MIN_STATIONS = 16


def daily_cycles(frame):
    """Return the daily and half-day harmonics and their weekend adjustments."""
    for frequency in (1, 2):
        angle = 2 * np.pi * frequency * frame.t_hour / 24
        for wave in (np.sin, np.cos):
            weights = wave(angle)
            suffix = f"_{wave.__name__}_{frequency}"
            yield suffix, weights
            yield suffix + "_weekend", weights * frame.t_weekend


def glm_features(frame, mode, *, include_interactions=True):
    features = frame[["station_id"]].astype(str)
    if mode != "weather":
        features["weekday"] = frame.t_dow.astype(str)
        features["holiday"] = frame.t_holiday.astype(float)
        features["annual_sin"] = np.sin(2 * np.pi * frame.t_doy / 365.25)
        features["annual_cos"] = np.cos(2 * np.pi * frame.t_doy / 365.25)
        if include_interactions:
            # Preserve the design expected by the existing dense model bundles.
            stations = pd.get_dummies(frame.station_id)
            interactions = [
                stations.mul(weights, axis=0).add_suffix(suffix)
                for suffix, weights in daily_cycles(frame)
            ]
            features = pd.concat([features, *interactions], axis=1)
    if mode != "calendar":
        features[WEATHER_FEATURES] = frame[WEATHER_FEATURES]
    return features


def glm_preprocessor(mode):
    return ColumnTransformer([
        ("numeric", StandardScaler(), make_column_selector(dtype_include=np.number)),
        ("categorical", OneHotEncoder(handle_unknown="ignore"), ["station_id"] if mode == "weather"
         else ["station_id", "weekday"]),
    ])


def glm_regressor(alpha):
    return PoissonRegressor(alpha=alpha, max_iter=500, tol=1e-6)


class SparseCyclicPoisson:
    """Keep station-specific interactions sparse as the station cohort grows."""

    def __init__(self, mode, alpha, categories):
        self.mode = mode
        self.categories = categories
        self.preprocess = glm_preprocessor(mode)
        # The unpenalized intercept absorbs the centering offset.
        self.scale_interactions = StandardScaler(with_mean=False)
        self.regressor = glm_regressor(alpha)

    def design(self, frame, *, fit=False):
        features = glm_features(frame, self.mode, include_interactions=False)
        codes = pd.Categorical(frame.station_id, categories=self.categories).codes
        if (codes < 0).any():
            raise ValueError("The Poisson model requires stations in its trained cohort.")
        rows = np.arange(len(frame))
        stations = sparse.csr_matrix(
            (np.ones(len(frame)), (rows, codes)), shape=(len(frame), len(self.categories))
        )
        interactions = sparse.hstack(
            [stations.multiply(weights.to_numpy()[:, None]) for _, weights in daily_cycles(frame)],
            format="csr",
        )
        interactions.eliminate_zeros()
        if fit:
            base = self.preprocess.fit_transform(features)
            interactions = self.scale_interactions.fit_transform(interactions)
        else:
            base = self.preprocess.transform(features)
            interactions = self.scale_interactions.transform(interactions)
        return sparse.hstack([base, interactions], format="csr")

    def fit(self, frame):
        self.regressor.fit(self.design(frame, fit=True), frame[TARGET])
        return self

    def predict(self, frame):
        return self.regressor.predict(self.design(frame))


def fit_glm(frame, mode, alpha):
    with threadpool_limits(limits=4):
        if mode != "weather" and len(frame.station_id.cat.categories) >= SPARSE_CYCLE_MIN_STATIONS:
            return SparseCyclicPoisson(mode, alpha, frame.station_id.cat.categories).fit(frame)
        model = make_pipeline(glm_preprocessor(mode), glm_regressor(alpha))
        model.fit(glm_features(frame, mode), frame[TARGET])
    return model


def predict_glm(model, frame, mode):
    with threadpool_limits(limits=4):
        if isinstance(model, SparseCyclicPoisson):
            return model.predict(frame)
        return model.predict(glm_features(frame, mode))


def save_glm(path, model):
    buffer = BytesIO()
    joblib.dump(model, buffer)
    path.write_bytes(buffer.getvalue())


def predict_saved_glm(path, frame, mode):
    return predict_glm(joblib.load(BytesIO(path.read_bytes())), frame, mode)
