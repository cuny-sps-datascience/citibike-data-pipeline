# Databricks notebook source
# MAGIC %md
# MAGIC # Live feed: the six ranking methods
# MAGIC The live interval task includes this notebook with `%run`. It only defines functions, so the same code runs in local tests.
# MAGIC Each method returns a Risk Score for every eligible station (higher = more likely to run out within the hour), except the low-count rule, which ranks by the current count.
# MAGIC
# MAGIC | Method key | What it is | Inputs |
# MAGIC |---|---|---|
# MAGIC | `low_count_rule` | Five stations with the fewest bikes or open docks | Current count |
# MAGIC | `logistic_regression` | The submitted MVP logistic regression (imported pilot parameters) | 7 station and time inputs |
# MAGIC | `histogram_gradient_boosting` | Approved boosting model, registered version 1 (`champion`) | 7 station and time inputs + 6 ACS inputs |
# MAGIC | `birth_death` | Birth–death chain with July rental and return rates | Current count, effective capacity, July rates |
# MAGIC | `hgb_july_trips` | Boosting with July trip profiles (development fold model, trained before September 28) | 13 inputs + 2 July rates |
# MAGIC | `hgb_nearby_stations` | Boosting with nearby-station readings (candidate trained before September 28) | 13 inputs + 6 nearby inputs |

# COMMAND ----------

## Packages and input lists
import numpy as np, pandas as pd  # Arrays and tables
from scipy.linalg import expm  # Matrix exponential for the birth-death chain

STATION_TIME = ['num_bikes_available', 'num_docks_available', 'capacity', 'bike_fraction', 'dock_fraction', 'hour_sin', 'hour_cos']
ACS_COLS = ['estimated_population_500m', 'bachelors_plus_pct_500m', 'households_no_vehicle_pct_500m', 'poverty_pct_500m',
            'bicycle_commute_pct_500m', 'school_enrollment_pct_500m']
TRIP_COLS = ['july_departures_per_weekday_hour', 'july_arrivals_per_weekday_hour']
NEARBY_COLS = ['nearby_stations', 'nearby_bike_share', 'nearby_dock_share', 'nearby_empty_share', 'nearby_full_share', 'nearby_bike_change_1h']
COUNT = {'bike': 'num_bikes_available', 'dock': 'num_docks_available'}
METHODS = ['low_count_rule', 'logistic_regression', 'histogram_gradient_boosting', 'birth_death', 'hgb_july_trips', 'hgb_nearby_stations']
FEATURES = {'logistic_regression': STATION_TIME, 'histogram_gradient_boosting': STATION_TIME + ACS_COLS,
            'hgb_july_trips': STATION_TIME + ACS_COLS + TRIP_COLS, 'hgb_nearby_stations': STATION_TIME + ACS_COLS + NEARBY_COLS}
NEARBY_RADIUS_M = 500  # Same radius as the ACS neighborhood inputs and the nearby-station experiment

# COMMAND ----------

## Station and time inputs shared by every fitted model
def add_station_time(X):
    """Add capacity shares and time of day as a circle (New York clock), as in the approved training data."""
    X = X.copy()
    X['bike_fraction'], X['dock_fraction'] = X.num_bikes_available / X.capacity, X.num_docks_available / X.capacity
    local = pd.to_datetime(X.fetched_at, utc=True).dt.tz_convert('America/New_York')
    phase = (local.dt.hour + local.dt.minute / 60 + local.dt.second / 3600) * 2 * np.pi / 24
    X['hour_sin'], X['hour_cos'] = np.sin(phase), np.cos(phase)
    X['trip_dow'], X['trip_hour'] = local.dt.dayofweek, local.dt.hour  # July profile keys (Monday = 0)
    return X

# COMMAND ----------

## Logistic regression from the stored pilot parameters
def logistic_from_parameters(params, X):
    """Risk Score from the stored parameters: standardize, linear term, logistic function (same formula as Phase 1)."""
    z = params['intercept'] + ((X[STATION_TIME].to_numpy(dtype=float) - np.array(params['mean'])) / np.array(params['scale'])) @ np.array(params['coef'])
    return 1 / (1 + np.exp(-z))

# COMMAND ----------

## Birth-death chain over the next 60 minutes
def transition(capacity, arrivals, departures):
    """60-minute transition matrix of the birth-death chain on 0..capacity bikes (rates are per hour)."""
    n = capacity + 1
    q = np.zeros((n, n))
    q[np.arange(n - 1), np.arange(1, n)] = arrivals  # A returned bike moves the count up by one
    q[np.arange(1, n), np.arange(n - 1)] = departures  # A departing bike moves the count down by one
    q[np.diag_indices(n)] = -q.sum(axis=1)
    return expm(q)


def birth_death_scores(X, outcome):
    """Probability of zero bikes (bike) or zero open docks (dock) at the 60-minute target, from July rates.
    Effective capacity is bikes plus open docks at the poll; stations without a July profile get zero rates (as in Phase 8)."""
    cache, out = {}, np.empty(len(X))
    arrivals = X.july_arrivals_per_weekday_hour.fillna(0.0).to_numpy(dtype=float)
    departures = X.july_departures_per_weekday_hour.fillna(0.0).to_numpy(dtype=float)
    bikes = X.num_bikes_available.to_numpy(dtype=int)
    cap = (X.num_bikes_available + X.num_docks_available).to_numpy(dtype=int)
    for i in range(len(X)):
        key = (cap[i], arrivals[i], departures[i])
        if key not in cache:
            cache[key] = transition(*key)
        p = cache[key]
        out[i] = p[bikes[i], 0] if outcome == 'bike' else p[bikes[i], cap[i]]
    return np.clip(out, 0.0, 1.0)  # Remove tiny negative rounding from the matrix exponential

# COMMAND ----------

## Nearby-station inputs at the decision time (same definitions as the nearby-station experiment)
def nearby_inputs(pairs, readings, decision_at):
    """Summarize neighbor readings at one decision time. `pairs` has station_id, station_id_n; `readings` has station_id,
    fetched_at, num_bikes_available, num_docks_available for neighbor stations. Uses readings at or before the decision
    (within 10 minutes) and the reading about one hour earlier (within 10 minutes) for the bike change."""
    tol = pd.Timedelta(minutes=10)
    r = readings.rename(columns={'station_id': 'station_id_n'}).copy()
    r['fetched_at'] = pd.to_datetime(r.fetched_at, utc=True)
    decision_at = pd.Timestamp(decision_at)

    def latest(at):
        """Latest neighbor reading at or before `at`, within the tolerance."""
        window = r[(r.fetched_at <= at) & (r.fetched_at >= at - tol)].sort_values('fetched_at')
        return window.groupby('station_id_n').tail(1)

    now = latest(decision_at)
    before = latest(decision_at - pd.Timedelta(hours=1))[['station_id_n', 'num_bikes_available']].rename(columns={'num_bikes_available': 'bikes_1h'})
    rows = pairs.merge(now, on='station_id_n').merge(before, on='station_id_n', how='left')
    rows = rows.dropna(subset=['num_bikes_available', 'num_docks_available'])
    rows = rows.assign(slots=rows.num_bikes_available + rows.num_docks_available, empty=rows.num_bikes_available.eq(0),
                       full=rows.num_docks_available.eq(0), change=rows.num_bikes_available - rows.bikes_1h)
    out = rows.groupby('station_id').agg(
        nearby_stations=('station_id_n', 'size'), bikes=('num_bikes_available', 'sum'), docks=('num_docks_available', 'sum'),
        slots=('slots', 'sum'), nearby_empty_share=('empty', 'mean'), nearby_full_share=('full', 'mean'),
        change_sum=('change', 'sum'), change_known=('change', 'count')).reset_index()
    out['nearby_bike_change_1h'] = out.change_sum.where(out.change_known > 0)  # Missing when no neighbor has an hour-earlier reading
    out['nearby_bike_share'] = out.bikes / out.slots.where(out.slots > 0)
    out['nearby_dock_share'] = out.docks / out.slots.where(out.slots > 0)
    return out[['station_id'] + NEARBY_COLS]


def neighbor_pairs(cohort_locations, all_locations, radius_m=NEARBY_RADIUS_M):
    """Stations within `radius_m` of each cohort station (great-circle distance), excluding the station itself."""
    def distance_m(lat1, lon1, lat2, lon2):
        """Great-circle distance in metres."""
        p1, p2, dl = np.radians(lat1), np.radians(lat2), np.radians(lon2 - lon1)
        a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
        return 2 * 6_371_000 * np.arcsin(np.sqrt(a))
    pairs = cohort_locations.dropna().merge(all_locations, how='cross', suffixes=('', '_n'))
    pairs['metres'] = distance_m(pairs.lat, pairs.lon, pairs.lat_n, pairs.lon_n)
    return pairs[(pairs.station_id != pairs.station_id_n) & (pairs.metres <= radius_m)][['station_id', 'station_id_n']].reset_index(drop=True)

# COMMAND ----------

## Score every method and pick five stations per method
def score_methods(X, outcome, eligible, models, logistic_params, enabled):
    """Return {method: Risk Score array} for eligible rows (NaN elsewhere). `models` maps fitted-method keys to models
    with `predict_proba`; `enabled` lists the methods to run. The low-count rule scores by the negative current count."""
    count = COUNT[outcome]
    idx = eligible.to_numpy()
    scores = {}
    for method in enabled:
        risk = np.full(len(X), np.nan)
        if idx.any():
            rows = X.loc[eligible]
            if method == 'low_count_rule':
                risk[idx] = -rows[count].to_numpy(dtype=float)
            elif method == 'logistic_regression':
                risk[idx] = logistic_from_parameters(logistic_params['models'][outcome], rows)
            elif method == 'birth_death':
                risk[idx] = birth_death_scores(rows, outcome)
            else:
                risk[idx] = models[(method, outcome)].predict_proba(rows[FEATURES[method]])[:, 1]
        scores[method] = risk
    return scores


def top_five(frame, score_col):
    """Five highest scores among eligible rows; ties broken by station ID so reruns give the same list."""
    pool = frame[frame.eligible & frame[score_col].notna()]
    top = pool.sort_values([score_col, 'station_id'], ascending=[False, True]).head(5)
    return top.assign(rank=np.arange(1, len(top) + 1))
