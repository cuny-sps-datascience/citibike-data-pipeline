"""Team 3 shortage features, labels and the MLflow model wrapper.

Used by the training and scoring notebooks and by the local tests. The definitions
match the approved boosting model (step 03 of the final package):
- usable reading: station report at most 300 s old, positive capacity, valid counts,
  installed, renting (bikes) or returning (docks);
- warm-up: usable readings about 15 and 30 minutes earlier (within 330 s);
- label: zero bikes (or zero open docks) at the reading closest to 60 minutes later,
  within 150 s, when that later reading is usable;
- inputs: 7 station and time inputs plus 6 neighborhood (ACS) inputs; the bike model also uses
  2 July trip rates (average July 2026 departures and arrivals for the station, weekday and hour).
The models were trained on the 100 cohort stations and score every station that has ACS
rows (2,526). The bike model was chosen by the live comparison of December 4-11, 2026. Alerts are the five highest risks per area (four boroughs, and Jersey City
and Hoboken together).
Only columns present in both the class silver table and the Free Edition poller table
are read, so the same code runs in both workspaces (the notebook defaults are the class workspace names).
"""

## Imports
from pathlib import Path

import numpy as np
import pandas as pd

## Fixed definitions
STATUS_COLUMNS = ['station_id', 'fetched_at', 'station_reported_at', 'num_bikes_available',
                  'num_docks_available', 'is_installed', 'is_renting', 'is_returning']
QUALITY_FLAGS = ['_has_parse_error', '_required_value_missing', '_has_negative_count']
STATION_TIME = ['num_bikes_available', 'num_docks_available', 'capacity', 'bike_fraction',
                'dock_fraction', 'hour_sin', 'hour_cos']
ACS_COLS = ['estimated_population_500m', 'bachelors_plus_pct_500m', 'households_no_vehicle_pct_500m',
            'poverty_pct_500m', 'bicycle_commute_pct_500m', 'school_enrollment_pct_500m']
FEATURES = STATION_TIME + ACS_COLS
TRIP_COLS = ['july_departures_per_weekday_hour', 'july_arrivals_per_weekday_hour']
TRIP_KEYS = ['station_id', 'trip_dow', 'trip_hour']
FEATURES_BY_OUTCOME = {'bike': FEATURES + TRIP_COLS, 'dock': FEATURES}
JULY = (pd.Timestamp('2026-07-01'), pd.Timestamp('2026-08-01'))
COUNT = {'bike': 'num_bikes_available', 'dock': 'num_docks_available'}
REPORT_AGE_LIMIT_S = 300
WARMUP_TOLERANCE_S = 330
HORIZON = pd.Timedelta(minutes=60)
MATCH_TOLERANCE = pd.Timedelta(seconds=150)
HGB_SETTINGS = dict(max_iter=100, max_leaf_nodes=15, min_samples_leaf=200, learning_rate=0.1,
                    random_state=42, early_stopping=True)


## Readings
def drop_flagged(status):
    """Drop rows the silver table flags as bad; the poller table has no flags, so nothing is dropped there."""
    flags = [c for c in QUALITY_FLAGS if c in status.columns]
    if not flags:
        return status
    bad = status[flags].fillna(False).astype(bool).any(axis=1)
    return status.loc[~bad]


def add_capacity(status, info):
    """Attach the latest known capacity at or before each reading (point in time)."""
    status = status.sort_values('fetched_at')
    info = (info[['station_id', 'fetched_at', 'capacity']]
            .rename(columns={'fetched_at': 'info_at'}).sort_values('info_at'))
    return pd.merge_asof(status, info, by='station_id', left_on='fetched_at', right_on='info_at',
                         direction='backward').drop(columns='info_at')


def usable(df):
    """Add bike_ok, dock_ok and both_ok: the development usable-reading rules."""
    age = (df.fetched_at - df.station_reported_at).dt.total_seconds()
    base = (age.between(0, REPORT_AGE_LIMIT_S) & (df.capacity > 0) & (df.num_bikes_available >= 0)
            & (df.num_docks_available >= 0) & df.is_installed.fillna(False).astype(bool))
    base = base.fillna(False).astype(bool)
    renting = df.is_renting.fillna(False).astype(bool)
    returning = df.is_returning.fillna(False).astype(bool)
    return df.assign(bike_ok=base & renting, dock_ok=base & returning, both_ok=base & renting & returning)


def add_warmup(df):
    """Add warm: usable readings about 15 and 30 minutes earlier at the same station."""
    df = df.sort_values('fetched_at').reset_index(drop=True)
    warm = pd.Series(True, index=df.index)
    for minutes in (15, 30):
        left = df[['station_id', 'fetched_at']].assign(cutoff=df.fetched_at - pd.Timedelta(minutes=minutes))
        right = df[['station_id', 'fetched_at', 'both_ok']].rename(columns={'fetched_at': 'lag_at', 'both_ok': 'lag_ok'})
        lag = pd.merge_asof(left.sort_values('cutoff'), right.sort_values('lag_at'), by='station_id',
                            left_on='cutoff', right_on='lag_at', direction='backward')
        gap = (lag.cutoff - lag.lag_at).dt.total_seconds()
        lag['ok'] = gap.between(0, WARMUP_TOLERANCE_S) & lag.lag_ok.fillna(False).astype(bool)
        ok = df[['station_id', 'fetched_at']].merge(lag[['station_id', 'fetched_at', 'ok']],
                                                     on=['station_id', 'fetched_at'], how='left', validate='one_to_one')
        warm &= ok.ok.fillna(False).astype(bool).to_numpy()
    return df.assign(warm=warm.to_numpy())


## Cohort and model input
def cohort_fingerprint(station_ids):
    """SHA-256 of the sorted station IDs, one per line (the approved cohort fingerprint)."""
    import hashlib
    return hashlib.sha256('\n'.join(sorted(set(map(str, station_ids)))).encode()).hexdigest()


def model_input(frame):
    """The five raw columns the registered model takes; the reading time is passed as UTC ISO text."""
    out = frame[['station_id', 'fetched_at', 'num_bikes_available', 'num_docks_available', 'capacity']].copy()
    out['fetched_at'] = pd.to_datetime(out.fetched_at, utc=True).dt.strftime('%Y-%m-%dT%H:%M:%SZ')
    out['station_id'] = out.station_id.astype(str)
    return out.astype({'num_bikes_available': 'float64', 'num_docks_available': 'float64', 'capacity': 'float64'})


## Model inputs and labels
def add_station_time(X):
    """Add capacity shares and time of day on a circle (New York clock)."""
    X = X.copy()
    X['bike_fraction'] = X.num_bikes_available / X.capacity
    X['dock_fraction'] = X.num_docks_available / X.capacity
    local = pd.to_datetime(X.fetched_at, utc=True).dt.tz_convert('America/New_York')
    phase = (local.dt.hour + local.dt.minute / 60 + local.dt.second / 3600) * 2 * np.pi / 24
    X['hour_sin'], X['hour_cos'] = np.sin(phase), np.cos(phase)
    return X


def features_for(outcome):
    """Model inputs, in order, for one outcome: the bike model adds the two July trip rates."""
    return FEATURES_BY_OUTCOME[outcome]


def add_trip_profiles(X, profiles):
    """Join the July trip rates for the station, weekday and hour (New York clock); stations without a profile stay missing."""
    local = pd.to_datetime(X.fetched_at, utc=True).dt.tz_convert('America/New_York')
    X = X.assign(trip_dow=local.dt.dayofweek.to_numpy().astype('int64'), trip_hour=local.dt.hour.to_numpy().astype('int64'))
    profiles = profiles[TRIP_KEYS + TRIP_COLS].astype({'station_id': str, 'trip_dow': 'int64', 'trip_hour': 'int64'})
    return X.merge(profiles, on=TRIP_KEYS, how='left', validate='many_to_one')


## July trip profiles
def short_name_map(info, as_of):
    """Trip-file station code (short_name) to station ID, from the latest station information at or before as_of.

    A short name held by two stations at that time is left out, so no trip is given to the wrong station.
    """
    latest = info[info.fetched_at <= as_of].sort_values('fetched_at').drop_duplicates('station_id', keep='last')
    latest = latest[latest.short_name.notna()].astype({'short_name': str, 'station_id': str})
    unique = latest[~latest.short_name.duplicated(keep=False)]
    return dict(zip(unique.short_name, unique.station_id))


def count_trips(chunk, short_to_id):
    """July departures and arrivals per station, weekday and hour in one block of trip records.

    Trip times have no time zone; they are read as New York local time.
    """
    parts = []
    for kind, time_col, id_col in (('depart', 'started_at', 'start_station_id'), ('arrive', 'ended_at', 'end_station_id')):
        x = chunk[chunk[id_col].isin(short_to_id)]
        t = pd.to_datetime(x[time_col], errors='coerce')
        keep = (t >= JULY[0]) & (t < JULY[1])
        x, t = x[keep], t[keep]
        parts.append(pd.DataFrame({'station_id': x[id_col].map(short_to_id).to_numpy(), 'trip_dow': t.dt.dayofweek.to_numpy(),
                                   'trip_hour': t.dt.hour.to_numpy(), 'kind': kind}))
    return pd.concat(parts).groupby(['station_id', 'trip_dow', 'trip_hour', 'kind']).size()


def fill_from_later_archives(counts_by_archive):
    """Combine the trip counts of several archives, the main archive first.

    A station keeps the counts of the first archive that has any trip for it; a later archive (Jersey City and Hoboken)
    only fills stations the earlier ones never saw. This is how the development profiles were built, so a station that
    appears in both archives is not counted twice.
    """
    kept, seen = [], set()
    for counts in counts_by_archive:
        stations = counts.index.get_level_values('station_id')
        new = counts[~stations.isin(seen)]
        kept.append(new)
        seen |= set(new.index.get_level_values('station_id'))
    return pd.concat(kept)


def build_profiles(counts, station_ids):
    """Average July trips per weekday and hour for every station; a station with no July trip at all stays missing."""
    days = pd.Series(pd.date_range(JULY[0], JULY[1] - pd.Timedelta(days=1)).dayofweek).value_counts()
    grid = pd.MultiIndex.from_product([sorted(map(str, station_ids)), range(7), range(24)], names=TRIP_KEYS).to_frame(index=False)
    wide = counts.rename('n').reset_index().pivot_table(index=TRIP_KEYS, columns='kind', values='n', aggfunc='sum', fill_value=0)
    wide = wide.reindex(columns=['depart', 'arrive'], fill_value=0).reset_index()
    out = grid.merge(wide, on=TRIP_KEYS, how='left', validate='one_to_one')
    observed = out.station_id.isin(set(wide.station_id))
    per_day = out.trip_dow.map(days).astype(float)
    out[TRIP_COLS[0]] = np.where(observed, out.depart.fillna(0) / per_day, np.nan)
    out[TRIP_COLS[1]] = np.where(observed, out.arrive.fillna(0) / per_day, np.nan)
    return out[TRIP_KEYS + TRIP_COLS]


def add_acs(X, acs):
    """Join the six neighborhood inputs by station."""
    return X.merge(acs[['station_id'] + ACS_COLS], on='station_id', how='left', validate='many_to_one')


def add_labels(df):
    """Add bike_label and dock_label: 1 if zero at the usable reading closest to 60 minutes later, else 0; NaN if unknown."""
    df = df.assign(target_at=df.fetched_at + HORIZON)
    future = df[['station_id', 'fetched_at', 'bike_ok', 'dock_ok', 'num_bikes_available', 'num_docks_available']].rename(
        columns={'fetched_at': 'future_at', 'bike_ok': 'f_bike_ok', 'dock_ok': 'f_dock_ok',
                 'num_bikes_available': 'f_bikes', 'num_docks_available': 'f_docks'})
    out = pd.merge_asof(df.sort_values('target_at'), future.sort_values('future_at'), by='station_id',
                        left_on='target_at', right_on='future_at', direction='nearest', tolerance=MATCH_TOLERANCE)
    for outcome, plural in (('bike', 'bikes'), ('dock', 'docks')):
        known = out[f'{outcome}_ok'] & out[f'f_{outcome}_ok'].fillna(False).astype(bool)
        out[f'{outcome}_label'] = np.where(known, (out[f'f_{plural}'] == 0).astype(float), np.nan)
    return out.drop(columns=['future_at', 'f_bike_ok', 'f_dock_ok', 'f_bikes', 'f_docks'])


def eligible(df, outcome):
    """Stations the model scores: usable now, warmed up, and not already at zero."""
    return df.both_ok & df.warm & (df[COUNT[outcome]] > 0)


def top_five(frame, score_col='risk_score', by=None):
    """Five highest scores among eligible rows (per group when by is given); ties broken by station ID."""
    pool = frame[frame.eligible & frame[score_col].notna()]
    pool = pool.sort_values([score_col, 'station_id'], ascending=[False, True])
    if by is None:
        top = pool.head(5)
        return top.assign(alert_rank=np.arange(1, len(top) + 1))
    top = pool.groupby(by, sort=False).head(5)
    return top.assign(alert_rank=top.groupby(by, sort=False).cumcount() + 1)


## Stations and areas
def read_areas(path):
    """Station to area lookup (county of the census tract that contains the station)."""
    return pd.read_csv(path, dtype={'station_id': str, 'county_fips': str})


def require_acs(X, acs):
    """Stop if a station has no row in the ACS table; the model would otherwise score it silently with blanks.

    A station that has a row but some missing ACS values (for example a tract with no residents) is kept:
    the boosting model treats those values as missing, as it did in training.
    """
    missing = ~X.station_id.astype(str).isin(set(acs.station_id.astype(str)))
    if missing.any():
        raise ValueError(f'{int(missing.sum())} rows have no ACS row, for example station '
                         f'{X.loc[missing, "station_id"].iloc[0]}')
    return X


def incomplete_acs_stations(acs):
    """Number of stations whose ACS row has at least one missing value."""
    return int(acs[ACS_COLS].isna().any(axis=1).sum())


## MLflow experiment location
def check_profile_grid(profiles, station_ids):
    """Raise unless `profiles` has exactly one row for every station, weekday (0-6) and hour (0-23), and no other row."""
    keys = profiles[TRIP_KEYS].astype({'trip_dow': 'int64', 'trip_hour': 'int64'})
    grid = pd.MultiIndex.from_product([sorted(set(station_ids)), range(7), range(24)], names=TRIP_KEYS)
    have = pd.MultiIndex.from_frame(keys)
    problems = {'repeated': int(have.duplicated().sum()), 'missing': len(grid.difference(have)), 'unexpected': len(have.difference(grid))}
    if any(problems.values()):
        raise ValueError(f'July profiles do not cover every station, weekday and hour exactly once: {problems}')
    return len(grid)


DEFAULT_EXPERIMENT = '/Shared/citibike_team3_mlflow'


def default_experiment(notebook_path=None):
    """The Team 3 MLflow experiment when the `experiment` parameter is empty.

    A fixed workspace path, not a folder next to the notebooks: a job that runs the notebooks from the Git branch has no
    workspace folder of its own to hold an experiment. `notebook_path` is accepted for older callers and ignored.
    """
    return DEFAULT_EXPERIMENT


def model_location():
    """Keyword for `mlflow.pyfunc.log_model`: `name` in MLflow 3, `artifact_path` in MLflow 2.

    A job that runs the notebooks straight from the Git branch may start on an older serverless environment; this keeps
    training working there instead of stopping at the first model log.
    """
    import inspect
    import mlflow.pyfunc
    return {'name': 'model'} if 'name' in inspect.signature(mlflow.pyfunc.log_model).parameters else {'artifact_path': 'model'}


## ACS file helpers
def file_sha256(path):
    """SHA-256 of a file's bytes."""
    import hashlib
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read_acs(path, expected_sha256, station_ids):
    """ACS rows for every station from the reviewed CSV; stop if the file or its station list differs."""
    if file_sha256(path) != expected_sha256:
        raise ValueError(f'{path} differs from the reviewed ACS file')
    acs = pd.read_csv(path, dtype={'station_id': str})
    if list(acs.columns) != ['station_id'] + ACS_COLS or not acs.station_id.is_unique:
        raise ValueError('ACS file has unexpected columns or repeated stations')
    if set(acs.station_id) != set(map(str, station_ids)):
        raise ValueError('ACS rows do not match the station list')
    return acs.sort_values('station_id').reset_index(drop=True)


def same_acs(saved, built):
    """True when two ACS tables hold the same stations and values (missing values equal), whatever their row order."""
    tidy = lambda f: f[['station_id'] + ACS_COLS].astype({'station_id': str}).sort_values('station_id').reset_index(drop=True)
    return tidy(saved).astype(tidy(built).dtypes.to_dict()).equals(tidy(built))


## MLflow model wrapper
try:
    import mlflow.pyfunc

    class ShortageModel(mlflow.pyfunc.PythonModel):
        """Registered Team 3 model: takes raw readings, adds the inputs and returns shortage probabilities.

        The scikit-learn model, the ACS rows for every station (2,526) and, for the bike model, the
        July trip profiles for every station are stored with the model, so scoring needs only the
        status and station information tables. A station without ACS row stops the call instead of
        being scored with blank inputs.
        """

        def load_context(self, context):
            """Load the fitted classifier (MLflow scikit-learn format), the stored ACS rows and the July trip profiles when the model uses them."""
            import mlflow.sklearn
            self.model = mlflow.sklearn.load_model(context.artifacts['classifier'])
            self.features = list(self.model.feature_names_in_)
            self.acs = pd.read_csv(context.artifacts['acs'], dtype={'station_id': str})
            self.profiles = (pd.read_csv(context.artifacts['profiles'], dtype={'station_id': str})
                             if 'profiles' in context.artifacts else None)

        def predict(self, context, model_input, params=None):
            """Return the probability of a shortage within 60 minutes for each row."""
            X = require_acs(add_acs(add_station_time(model_input), self.acs), self.acs)
            if self.profiles is not None:
                X = add_trip_profiles(X, self.profiles)
            return self.model.predict_proba(X[self.features])[:, 1]
except ImportError:  # Local tests run without MLflow
    ShortageModel = None
