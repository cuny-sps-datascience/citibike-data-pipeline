"""Model settings and helpers shared by training and prediction: local clock, rain classes, dry-hour
subsampling, seeds and the tuned LightGBM settings.

Tables passed in need hour_utc (naive UTC hour start) and station. The subsampling rule also needs rain_mm,
rain_sum3 and temp_c, and uses is_snow if present.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

# Days, weeks, months and seasons are all New York local time, because demand follows the local clock.
TZ = "America/New_York"

TARGET = "starts"
TIME_COL = "hour_utc"
EPOCH = pd.Timestamp("2024-01-01")  # a Monday and the first day of data; week numbers count from here

MODEL_SEED = 42
# Hash key (16 characters) for the dry-hour subsampling. Changing it changes which dry rows are kept.
SUBSAMPLE_HASH_KEY = "citibike-v2-0042"

RAIN_EDGES = (0.1, 2.5, 7.6)
RAIN_LABELS = ("dry", "light", "moderate", "heavy")
# Rain classes in mm per hour: dry [0, 0.1), light [0.1, 2.5), moderate [2.5, 7.6), heavy [7.6, inf).
# Left-closed to match is_raining (rain >= 0.1). Rain is rounded to 0.01 mm first because QPE is float32
# (2.5 is stored as 2.4999950).
RAIN_ROUND = 2
TEMP_EDGES = (0.0, 10.0, 20.0, 30.0)
TEMP_LABELS = ("<0", "0-10", "10-20", "20-30", ">=30")

# Training only: keep every weather hour (rain_mm >= 0.1, rain_sum3 >= 0.1, snow, or temp_c < 2 C) and 30% of the
# other rows with weight 1/0.3. The 30% is picked by a hash of (station, hour_utc), so every refit keeps the
# same rows whatever the row order.
SUBSAMPLE_KEEP_DRY = 0.3

PARAMS = dict(objective="poisson", metric="poisson", learning_rate=0.1, num_leaves=63,
              min_child_samples=50, bagging_fraction=0.8, bagging_freq=1, feature_fraction=0.8, lambda_l2=0.0,
              cat_smooth=10.0, min_data_per_group=100, max_cat_threshold=32, seed=MODEL_SEED,
              num_threads=4, deterministic=True, force_row_wise=True, verbose=-1)
# deterministic and force_row_wise make a rerun give the same booster. TUNED below overrides some of these.

SEASONS = {12: "winter", 1: "winter", 2: "winter", 3: "spring", 4: "spring", 5: "spring",
           6: "summer", 7: "summer", 8: "summer", 9: "autumn", 10: "autumn", 11: "autumn"}


def local_time(hour_utc) -> pd.DatetimeIndex:
    """Naive UTC hours to naive New York local time."""
    idx = pd.DatetimeIndex(hour_utc)
    if idx.tz is None:
        idx = idx.tz_localize("UTC")
    return idx.tz_convert(TZ).tz_localize(None)


def local_date(hour_utc) -> np.ndarray:
    """New York local date (midnight) of each UTC hour."""
    return local_time(hour_utc).normalize().values


def add_clock(df: pd.DataFrame) -> pd.DataFrame:
    """Add local_date, local_hour, week (weeks since Monday 2024-01-01), local_month and season, in place."""
    lt = local_time(df[TIME_COL].values)
    df["local_date"] = lt.normalize().values
    df["local_hour"] = lt.hour.astype(np.int8)
    df["week"] = ((df["local_date"].values - EPOCH.to_datetime64()) // np.timedelta64(7, "D")).astype(np.int32)
    df["local_month"] = lt.month.astype(np.int8)
    df["season"] = pd.Categorical(pd.Series(lt.month).map(SEASONS).values,
                                  categories=["winter", "spring", "summer", "autumn"])
    return df


def season_of(dates) -> np.ndarray:
    return pd.Series(pd.DatetimeIndex(dates).month).map(SEASONS).values


def rain_class(rain_mm) -> np.ndarray:
    """Rain class per value (see RAIN_EDGES); NaN gives "missing"."""
    r = np.round(np.asarray(rain_mm, dtype=np.float64), RAIN_ROUND)
    lab = np.asarray(RAIN_LABELS, dtype=object)[np.searchsorted(RAIN_EDGES, np.nan_to_num(r, nan=0.0), side="right")]
    lab[np.isnan(r)] = "missing"
    return lab


def temp_band(temp_c) -> np.ndarray:
    """Temperature band per value in C (see TEMP_EDGES); NaN gives "missing"."""
    t = np.asarray(temp_c, dtype=np.float64)
    lab = np.asarray(TEMP_LABELS, dtype=object)[np.searchsorted(TEMP_EDGES, np.nan_to_num(t, nan=15.0), side="right")]
    lab[np.isnan(t)] = "missing"
    return lab


def weather_hours(df: pd.DataFrame) -> np.ndarray:
    """Boolean mask of rows the subsampling always keeps (see SUBSAMPLE_KEEP_DRY)."""
    need = ["rain_mm", "rain_sum3", "temp_c"]
    miss = [c for c in need if c not in df]
    if miss:
        raise KeyError(f"subsampling rule needs columns {miss}")
    r = np.round(df["rain_mm"].fillna(0).values.astype(float), RAIN_ROUND)
    r3 = np.round(df["rain_sum3"].fillna(0).values.astype(float), RAIN_ROUND)
    snow = df["is_snow"].fillna(0).values > 0 if "is_snow" in df else np.zeros(len(df), bool)
    return (r >= RAIN_EDGES[0]) | (r3 >= RAIN_EDGES[0]) | snow | (df["temp_c"].fillna(99).values < 2)


def row_uniform(df: pd.DataFrame) -> np.ndarray:
    """Uniform [0, 1) number per row from a hash of (station, hour_utc)."""
    key = pd.DataFrame({"s": df["station"].astype(str).values,
                        "h": pd.DatetimeIndex(df[TIME_COL].values).asi8})
    h = pd.util.hash_pandas_object(key, index=False, hash_key=SUBSAMPLE_HASH_KEY).values
    return (h >> np.uint64(11)).astype(np.float64) / float(2 ** 53)


def subsample_rows(df: pd.DataFrame, keep_dry: float = SUBSAMPLE_KEEP_DRY):
    """Return (keep mask, weights of the kept rows)."""
    pri = weather_hours(df)
    mask = pri | (row_uniform(df) < keep_dry)
    w = np.where(pri, 1.0, 1.0 / keep_dry)
    return mask, w[mask]


# Settings picked in the tuning search. params_over: best mean 8-week validation deviance of M0 and M3;
# max_delta_step 2 stops Poisson fits at lr 0.1 from blowing up on dormant stations. trees: early-stopping setup
# of the backtests. n_trees: tree count with the lowest summed validation deviance of M0 and M3 in each of the
# four backtest folds A to D (n_trees_own has each model's own count). D is the latest fold and is the default
# for training. monotone_neg: rain amounts get a decreasing constraint.
TUNED = dict(
    params_over=dict(learning_rate=0.1, num_leaves=63, min_child_samples=1000, lambda_l2=10.0,
                     feature_fraction=0.5, max_delta_step=2.0),
    trees=dict(learning_rate=0.1, max_trees=10000, early_stopping_rounds=200, val_weeks=8, min_trees=50,
               combine="max"),
    tree_rule="joint",
    n_trees={'A': 254, 'B': 1544, 'C': 2945, 'D': 4175},
    n_trees_own={'A': {'M0': 137, 'M3': 630}, 'B': {'M0': 256, 'M3': 3642}, 'C': {'M0': 2873, 'M3': 2944}, 'D': {'M0': 1819, 'M3': 4198}},
    reference_sets=("BASE_TIME+STATION+LAGS_LOCAL (M0)", "BASE_TIME+STATION+LAGS_LOCAL+RAIN+TEMP (M3)"),
    monotone_neg=("rain_mm", "rain_l1", "rain_l2", "rain_l3", "rain_sum3", "rain_sum6", "rain_sum24"),
    clip=None,
    station_identity=dict(features="FEATURE_BLOCKS STATION + station_mean_to_t24(_ex) + the sw_* profiles, as in M0 (BASE_TIME+STATION+LAGS_LOCAL)", station_categorical=False),
    rows="drop outage_day == 1 (features LABELS) from training and validation",
    subsample="model_config.subsample_rows on training rows only (unchanged)",
)


def tuned_params(feats, **over) -> dict:
    """LightGBM parameters for a feature list: PARAMS, the TUNED overrides and the monotone constraints."""
    p = dict(PARAMS)
    p.update(TUNED["params_over"])
    neg = set(TUNED["monotone_neg"])
    p["monotone_constraints"] = [-1 if f in neg else 0 for f in feats]
    p.update(over)
    return p
