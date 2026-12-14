"""KNN demand model for new Citi Bike stations (Team 8).

Pure pandas / numpy / scipy / scikit-learn. No Spark, so it can be unit tested
anywhere and imported from any Databricks notebook in this folder:

    from knn_demand import KNNDemand, add_features, backtest, metrics

Target: average monthly trips (scaled to the average citywide monthly volume) that start at a
station during its first (up to) 12 months. For a new site, find the k most similar existing stations and
take a distance-weighted average of their demand. P10/P90 are weighted quantiles
of the neighbors' demand.
"""
import numpy as np
import pandas as pd
from scipy.spatial import cKDTree
from scipy.stats import spearmanr
from sklearn.linear_model import Ridge

EARTH_R_M = 6_371_000.0
LAT0, LON0 = 40.73, -73.95
FEATURE_COLS = ["x_m", "y_m", "log_capacity", "log_subway_dist", "stations_400m"]
DEFAULT_WEIGHTS = {"location": 1.5, "log_capacity": 1.0,
                   "log_subway_dist": 1.0, "stations_400m": 0.5}
DENSITY_RADIUS_M = 400


# ---------------------------------------------------------------- geography
def to_xy(lat, lon):
    """Approximate local meters around NYC (fine at city scale)."""
    lat, lon = np.asarray(lat, float), np.asarray(lon, float)
    x = np.radians(lon - LON0) * EARTH_R_M * np.cos(np.radians(LAT0))
    y = np.radians(lat - LAT0) * EARTH_R_M
    return x, y


def _xy_array(lat, lon):
    x, y = to_xy(lat, lon)
    return np.column_stack([x, y])


def subway_distance_m(lat, lon, sub_lat, sub_lon):
    tree = cKDTree(_xy_array(sub_lat, sub_lon))
    d, _ = tree.query(_xy_array(lat, lon))
    return d


def count_within(lat, lon, st_lat, st_lon, radius=DENSITY_RADIUS_M):
    tree = cKDTree(_xy_array(st_lat, st_lon))
    pts = _xy_array(lat, lon)
    return np.array([len(tree.query_ball_point(p, radius)) for p in pts])


def add_features(stations, sub_lat, sub_lon):
    """stations needs lat, lon, capacity. Adds the model feature columns.
    Density excludes the station itself."""
    out = stations.copy()
    out["x_m"], out["y_m"] = to_xy(out["lat"], out["lon"])
    out["log_capacity"] = np.log1p(out["capacity"].clip(lower=0))
    out["log_subway_dist"] = np.log1p(
        subway_distance_m(out["lat"], out["lon"], sub_lat, sub_lon))
    out["stations_400m"] = count_within(out["lat"], out["lon"],
                                        out["lat"], out["lon"]) - 1
    return out


def site_features(lat, lon, capacity, stations, sub_lat, sub_lon):
    """One-row feature frame for a hypothetical new site."""
    row = pd.DataFrame({"lat": [lat], "lon": [lon], "capacity": [capacity]})
    row["x_m"], row["y_m"] = to_xy(row["lat"], row["lon"])
    row["log_capacity"] = np.log1p(max(capacity, 0))
    row["log_subway_dist"] = np.log1p(
        subway_distance_m(row["lat"], row["lon"], sub_lat, sub_lon))
    row["stations_400m"] = count_within(row["lat"], row["lon"],
                                        stations["lat"], stations["lon"])
    return row


# -------------------------------------------------------------------- model
def weighted_quantile(values, weights, q):
    order = np.argsort(values)
    v, w = np.asarray(values)[order], np.asarray(weights)[order]
    cum = (np.cumsum(w) - 0.5 * w) / w.sum()
    return float(np.interp(q, cum, v))


class KNNDemand:
    def __init__(self, k=10, weights=None):
        self.k = k
        self.weights = {**DEFAULT_WEIGHTS, **(weights or {})}

    def _design(self, X):
        Z = (X[FEATURE_COLS].to_numpy(float) - self.mu) / self.sd
        return Z * self.col_w

    def fit(self, X, y):
        A = X[FEATURE_COLS].to_numpy(float)
        self.mu = A.mean(axis=0)
        sd = A.std(axis=0)
        sd[sd == 0] = 1.0
        sd[:2] = sd[:2].mean()          # one shared scale keeps geography undistorted
        self.sd = sd
        w = self.weights
        self.col_w = np.array([w["location"], w["location"], w["log_capacity"],
                               w["log_subway_dist"], w["stations_400m"]])
        self.y = np.asarray(y, float)
        self.Z = self._design(X)
        return self

    def predict(self, X):
        Zq = self._design(X)
        k = min(self.k, len(self.y))
        rows = []
        for q in Zq:
            d = np.linalg.norm(self.Z - q, axis=1)
            idx = np.argpartition(d, k - 1)[:k]
            idx = idx[np.argsort(d[idx])]
            w = 1.0 / (d[idx] + 0.1)
            yy = self.y[idx]
            rows.append({"pred": float(np.average(yy, weights=w)),
                         "p10": weighted_quantile(yy, w, 0.10),
                         "p90": weighted_quantile(yy, w, 0.90),
                         "neighbor_idx": idx, "neighbor_dist": d[idx]})
        return pd.DataFrame(rows)


# ------------------------------------------------- honest (time-ordered) evaluation
# Rules, so that a test never sees the future:
#   * Test stations are stations that opened during the history, ordered by opening month.
#   * Settings (k, location weight) are tuned ONLY on the earlier test stations.
#   * The later test stations are the holdout, scored once with the chosen settings.
#   * For every test station, neighbors are only stations that opened earlier, and each
#     neighbor's demand is recomputed using only months BEFORE the test station opened.

MIN_OBS = 3          # months of data a neighbor needs before its demand counts


def test_stations(ctx, min_months=6):
    return ctx[(~ctx["is_pre_history"]) & (ctx["n_months"] >= min_months)]


def chronological_split(ctx, min_months=6, holdout_fraction=0.4):
    """Earlier openings (for tuning) and later openings (holdout). ctx needs a 0..n-1 index."""
    tests = test_stations(ctx, min_months).sort_values("first_month")
    cut = tests["first_month"].iloc[int(round(len(tests) * (1 - holdout_fraction)))]
    tune_rows = tests.index[tests["first_month"] < cut].tolist()
    hold_rows = tests.index[tests["first_month"] >= cut].tolist()
    return tune_rows, hold_rows, cut


def asof_density(ctx, rows=None, radius=DENSITY_RADIUS_M):
    """For the given rows (default all), count stations within 400 m that opened strictly earlier."""
    ctx = ctx.reset_index(drop=True)
    fm = ctx["first_month"].to_numpy()
    xy = _xy_array(ctx["lat"], ctx["lon"])
    rows = ctx.index if rows is None else rows
    out = pd.Series(0.0, index=rows)
    for i in rows:
        pool = xy[fm < fm[i]]
        if len(pool):
            out[i] = len(cKDTree(pool).query_ball_point(xy[i], radius))
    return out


def build_panel(monthly, value="ntrips"):
    """Stations x months table of normalized trips, indexed by trip-file station code."""
    panel = (monthly.pivot_table(index="start_station_id", columns="month", values=value, aggfunc="sum")
             .sort_index(axis=1))
    panel.columns = pd.DatetimeIndex(panel.columns).as_unit("ns")     # same time unit as the station table
    return panel


def prepare_events(ctx, panel, rows, min_pool=30, window=12):
    """For each test station, collect its neighbors-to-be (stations opened earlier) and their
    demand as known on the day the test station opened."""
    ctx = ctx.reset_index(drop=True)
    A = ctx[FEATURE_COLS].to_numpy(float)
    V = panel.reindex(ctx["short_name"].to_numpy()).to_numpy(float)
    ok = ~np.isnan(V)
    n, M = V.shape
    S = np.concatenate([np.zeros((n, 1)), np.cumsum(np.where(ok, V, 0.0), axis=1)], axis=1)
    C = np.concatenate([np.zeros((n, 1)), np.cumsum(ok, axis=1)], axis=1)
    first = panel.columns.get_indexer(pd.DatetimeIndex(ctx["first_month"]).as_unit("ns"))
    assert (first >= 0).all(), "a first_month is missing from the panel"
    dens = asof_density(ctx, rows)
    idx = np.arange(n)
    events = []
    for i in rows:
        t = first[i]
        lo, hi = first + 1, np.minimum(first + window, t - 1)
        valid = (first < t) & (hi >= lo)
        hi1, lo1 = np.clip(hi + 1, 0, M), np.clip(lo, 0, M)
        cnt = np.where(valid, C[idx, hi1] - C[idx, lo1], 0)
        tot = S[idx, hi1] - S[idx, lo1]
        pool = np.flatnonzero(valid & (cnt >= MIN_OBS))
        if len(pool) < min_pool:
            continue
        yp = tot[pool] / cnt[pool]
        P = A[pool]
        mu, sd = P.mean(axis=0), P.std(axis=0)
        sd[sd == 0] = 1.0
        sd[:2] = sd[:2].mean()
        q = A[i].copy()
        q[4] = dens[i]
        events.append({"i": i, "station_id": ctx.at[i, "station_id"], "actual": ctx.at[i, "target"],
                       "yp": yp, "Zp": (P - mu) / sd, "zq": (q - mu) / sd,
                       "xy_pool": P[:, :2], "xy_q": q[:2]})
    return events


def _colw(weights, loc_weight):
    w = {**DEFAULT_WEIGHTS, **(weights or {})}
    return np.array([loc_weight, loc_weight, w["log_capacity"], w["log_subway_dist"], w["stations_400m"]])


def score_events(events, k, loc_weight, weights=None, full=False):
    """KNN predictions for prepared events. full=True also adds the grid-average and ridge baselines."""
    colw = _colw(weights, loc_weight)
    rows = []
    for ev in events:
        d = np.linalg.norm((ev["Zp"] - ev["zq"]) * colw, axis=1)
        idx = np.argpartition(d, k - 1)[:k]
        wt = 1.0 / (d[idx] + 0.1)
        yy = ev["yp"][idx]
        row = {"station_id": ev["station_id"], "actual": ev["actual"],
               "knn": float(np.average(yy, weights=wt)),
               "p10": weighted_quantile(yy, wt, 0.10), "p90": weighted_quantile(yy, wt, 0.90)}
        if full:
            same = np.all(np.floor(ev["xy_pool"] / 1500) == np.floor(ev["xy_q"] / 1500), axis=1)
            row["baseline_grid"] = ev["yp"][same].mean() if same.any() else ev["yp"].mean()
            ridge = Ridge(alpha=1.0).fit(ev["Zp"], np.log1p(ev["yp"]))
            row["ridge"] = float(np.expm1(ridge.predict(ev["zq"][None, :])[0]))
        rows.append(row)
    return pd.DataFrame(rows)


def tune(events, ks=(5, 10, 15, 20), loc_weights=(1.0, 2.5, 4.0, 6.0, 8.0)):
    """Grid search on the tuning events only."""
    rows = []
    for k in ks:
        for lw in loc_weights:
            bt = score_events(events, k, lw)
            rows.append({"k": k, "location_weight": lw, "n_test": len(bt),
                         "MAE": (bt["knn"] - bt["actual"]).abs().mean()})
    return pd.DataFrame(rows).sort_values("MAE").reset_index(drop=True)


def interval_factors(bt, lo=0.10, hi=0.90):
    """Calibrate the prediction range: 10th and 90th percentile of actual / predicted.
    Fit these on the TUNING stations, then check coverage on the holdout."""
    ratio = (bt["actual"] / bt["knn"].clip(lower=1.0)).to_numpy()
    return float(np.quantile(ratio, lo)), float(np.quantile(ratio, hi))


def coverage(bt, f_lo, f_hi):
    return float(((bt["actual"] >= bt["knn"] * f_lo) & (bt["actual"] <= bt["knn"] * f_hi)).mean())


def metrics(bt):
    """MAE, WAPE and Spearman for each model."""
    out = {}
    for m in ["knn", "baseline_grid", "ridge"]:
        if m in bt:
            err = (bt[m] - bt["actual"]).abs()
            out[m] = {"MAE": err.mean(), "WAPE": err.sum() / bt["actual"].sum(),
                      "Spearman": spearmanr(bt[m], bt["actual"])[0]}
    return pd.DataFrame(out).T


# ---------------------------------------------------- budget and crew hours
# Placeholder operating assumptions: Citi Bike cost data is not available to us.
TRIPS_PER_BIKE_CHECK = 200
HOURS_PER_BIKE_CHECK = 0.25
BASE_HOURS_PER_MONTH = 6.0


def seasonal_budget(avg_monthly_trips, season_share):
    """season_share: Series indexed 1..12 whose values sum to 1."""
    return pd.DataFrame({"month": season_share.index,
                         "trips": avg_monthly_trips * 12 * season_share.values})


def crew_plan(trips, trips_per_check=TRIPS_PER_BIKE_CHECK,
              hours_per_check=HOURS_PER_BIKE_CHECK, base_hours=BASE_HOURS_PER_MONTH):
    checks = np.asarray(trips, float) / trips_per_check
    return pd.DataFrame({"bike_checks": checks,
                         "crew_hours": base_hours + checks * hours_per_check})
