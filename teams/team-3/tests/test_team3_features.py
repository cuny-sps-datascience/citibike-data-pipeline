"""Local checks of the Team 3 feature, label and alert rules (no Databricks or MLflow needed)."""

## Imports and paths
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
import team3_features as T  # noqa: E402

START = pd.Timestamp('2026-09-01 12:00', tz='UTC')


## Helpers
def readings(counts, step_min=5, station='s1', capacity=20, **overrides):
    """Readings every step_min minutes for one station with the given bike counts."""
    times = [START + pd.Timedelta(minutes=step_min * i) for i in range(len(counts))]
    df = pd.DataFrame({'station_id': station, 'fetched_at': times, 'station_reported_at': times,
                       'num_bikes_available': counts, 'num_docks_available': [capacity - c for c in counts],
                       'capacity': capacity, 'is_installed': True, 'is_renting': True, 'is_returning': True})
    for col, value in overrides.items():
        df[col] = value
    return df


## Cohort and config
def test_cohort_file_matches_approved_fingerprint():
    """The shipped cohort file is the approved 100 stations."""
    cfg = json.loads((HERE / 'config.json').read_text())
    cohort = pd.read_csv(HERE / 'inputs' / 'cohort_v1.csv', dtype=str).station_id
    # Confirm 100 stations with the approved fingerprint.
    assert len(cohort) == 100
    assert T.cohort_fingerprint(cohort) == cfg['cohort_sha256']


def test_feature_order_and_settings():
    """Seven station and time inputs, then six ACS inputs; approved boosting settings."""
    # Confirm the order the approved model was trained with.
    assert T.FEATURES[:7] == ['num_bikes_available', 'num_docks_available', 'capacity', 'bike_fraction',
                              'dock_fraction', 'hour_sin', 'hour_cos']
    assert len(T.FEATURES) == 13
    # Confirm the approved boosting settings.
    assert T.HGB_SETTINGS == dict(max_iter=100, max_leaf_nodes=15, min_samples_leaf=200, learning_rate=0.1,
                                  random_state=42, early_stopping=True)


## Usable readings and warm-up
def test_usable_rules():
    """Old reports, zero capacity and out-of-service stations are not usable."""
    df = readings([5, 5, 5, 5])
    df.loc[1, 'station_reported_at'] = df.loc[1, 'fetched_at'] - pd.Timedelta(seconds=301)
    df.loc[2, 'capacity'] = 0
    df.loc[3, 'is_renting'] = False
    out = T.usable(df)
    # Confirm each rule removes the right reading.
    assert out.both_ok.tolist() == [True, False, False, False]
    assert out.dock_ok.tolist() == [True, False, False, True]


def test_warmup_needs_readings_15_and_30_minutes_earlier():
    """Only readings with usable readings about 15 and 30 minutes before are warmed up."""
    out = T.add_warmup(T.usable(readings([5] * 10)))
    # Confirm the first six readings (0 to 25 minutes) are not warmed up and later ones are.
    assert out.warm.tolist() == [False] * 6 + [True] * 4


def test_flagged_silver_rows_are_dropped_and_poller_rows_kept():
    """Silver quality flags remove rows; tables without flags are unchanged."""
    df = readings([5, 5, 5])
    # Confirm nothing is dropped without flag columns.
    assert len(T.drop_flagged(df)) == 3
    df['_has_parse_error'] = [False, True, None]
    # Confirm only the flagged row is dropped.
    assert len(T.drop_flagged(df)) == 2


## Labels and capacity
def test_label_is_zero_bikes_about_60_minutes_later():
    """A reading gets label 1 when the usable reading nearest 60 minutes later has zero bikes."""
    counts = [5] * 12 + [0] + [5] * 12
    out = T.add_labels(T.usable(readings(counts))).sort_values('fetched_at').reset_index(drop=True)
    # Confirm the reading at minute 0 sees the zero at minute 60.
    assert out.loc[0, 'bike_label'] == 1.0
    # Confirm the reading at minute 5 sees a non-zero count at minute 65.
    assert out.loc[1, 'bike_label'] == 0.0
    # Confirm readings with no reading 60 minutes later are unknown.
    assert np.isnan(out.loc[len(out) - 1, 'bike_label'])


def test_capacity_is_point_in_time():
    """Capacity comes from the latest station information at or before each reading."""
    df = readings([5, 5]).drop(columns='capacity')
    info = pd.DataFrame({'station_id': ['s1', 's1'], 'capacity': [20, 30],
                         'fetched_at': [START - pd.Timedelta(days=1), START + pd.Timedelta(minutes=2)]})
    out = T.add_capacity(df, info).sort_values('fetched_at')
    # Confirm the second capacity applies only after it was published.
    assert out.capacity.tolist() == [20, 30]


## Model input and alerts
def test_model_input_columns_and_types():
    """The registered model takes five columns with text time and float counts."""
    out = T.model_input(readings([5, 6]))
    # Confirm the input contract.
    assert list(out.columns) == ['station_id', 'fetched_at', 'num_bikes_available', 'num_docks_available', 'capacity']
    assert out.fetched_at.iloc[0] == '2026-09-01T12:00:00Z'
    assert str(out.capacity.dtype) == 'float64'


def test_station_time_matches_from_text_or_timestamp():
    """Time-of-day inputs are the same whether the time arrives as text or a timestamp."""
    a = T.add_station_time(readings([5]))
    b = T.add_station_time(T.model_input(readings([5])))
    # Confirm identical inputs either way.
    assert np.allclose(a[['hour_sin', 'hour_cos', 'bike_fraction']], b[['hour_sin', 'hour_cos', 'bike_fraction']])


def test_top_five_alerts_are_stable():
    """Five highest eligible scores, ties broken by station ID."""
    frame = pd.DataFrame({'station_id': list('gfedcba'), 'risk_score': [0.9, 0.5, 0.5, 0.5, 0.5, 0.1, 0.99],
                          'eligible': [True, True, True, True, True, True, False]})
    top = T.top_five(frame)
    # Confirm the ineligible top score is skipped and ties sort by station ID.
    assert top.station_id.tolist() == ['g', 'c', 'd', 'e', 'f']
    assert top.alert_rank.tolist() == [1, 2, 3, 4, 5]


def test_eligible_excludes_stations_already_at_zero():
    """Stations already at zero bikes are not scored for bikes."""
    df = T.add_warmup(T.usable(readings([5] * 7 + [0])))
    # Confirm only warmed-up readings with bikes left are eligible.
    assert T.eligible(df, 'bike').tolist() == [False] * 6 + [True, False]


## All stations and areas
def test_area_file_matches_reviewed_fingerprint_and_covers_cohort():
    """The station-to-area file has 2,526 stations in five areas and includes every cohort station."""
    cfg = json.loads((HERE / 'config.json').read_text())
    areas = T.read_areas(HERE / cfg['areas_file'])
    cohort = set(pd.read_csv(HERE / 'inputs' / 'cohort_v1.csv', dtype=str).station_id)
    # Confirm the reviewed station list, one area per station, and the cohort inside it.
    assert len(areas) == cfg['areas_stations'] == 2526 and areas.station_id.is_unique
    assert T.cohort_fingerprint(areas.station_id) == cfg['areas_sha256']
    assert set(areas.area) == {'Bronx', 'Brooklyn', 'Manhattan', 'Queens', 'Jersey City and Hoboken'}
    assert cohort <= set(areas.station_id)


def test_top_five_per_area():
    """Five alerts per area at most, ranked 1 to 5 within each area, ignoring ineligible rows."""
    frame = pd.DataFrame({'station_id': [f's{i:02d}' for i in range(14)],
                          'area': ['A'] * 7 + ['B'] * 3 + ['C'] * 4,
                          'risk_score': [0.9, 0.8, 0.7, 0.6, 0.5, 0.4, 0.95, 0.3, 0.2, 0.1, 0.5, 0.5, 0.4, 0.3],
                          'eligible': [True] * 13 + [False]})
    top = T.top_five(frame, by='area')
    # Confirm the counts per area and that the ineligible row is never picked.
    assert top.groupby('area').size().to_dict() == {'A': 5, 'B': 3, 'C': 3}
    assert 's13' not in set(top.station_id)
    # Confirm the ranks within area A follow the scores, and ties break by station ID in area C.
    assert top[top.area == 'A'].sort_values('alert_rank').station_id.tolist() == ['s06', 's00', 's01', 's02', 's03']
    assert top[top.area == 'C'].sort_values('alert_rank').station_id.tolist() == ['s10', 's11', 's12']


def test_top_five_citywide_unchanged():
    """Without an area the rule is still the five highest scores overall."""
    frame = pd.DataFrame({'station_id': [f's{i}' for i in range(7)], 'risk_score': [0.1, 0.7, 0.3, 0.9, 0.5, 0.6, 0.2],
                          'eligible': True})
    # Confirm the five highest in order.
    assert T.top_five(frame).station_id.tolist() == ['s3', 's1', 's5', 's4', 's2']


def test_missing_acs_row_stops_scoring_but_missing_values_do_not():
    """A station with no ACS row stops the call; a row with some missing ACS values is scored as missing."""
    acs = pd.DataFrame({'station_id': ['s1', 's3'], **{c: [1.0, np.nan] for c in T.ACS_COLS}})
    X = T.add_acs(pd.DataFrame({'station_id': ['s1', 's2', 's3']}), acs)
    # Confirm the station without a row is named in the error.
    try:
        T.require_acs(X, acs)
    except ValueError as err:
        assert 's2' in str(err)
    else:
        raise AssertionError('a station without an ACS row was not caught')
    # Confirm stations with a row pass, including one whose values are missing.
    kept = X[X.station_id != 's2']
    assert T.require_acs(kept, acs).equals(kept)
    assert T.incomplete_acs_stations(acs) == 1


## July trip profiles (bike model)
def test_bike_model_adds_two_july_rates_and_dock_model_does_not():
    """The bike inputs are the 13 approved inputs then the two July rates, in the order the live-tested model used."""
    # Confirm the bike order and that the dock model keeps the approved 13 inputs.
    assert T.features_for('bike') == T.FEATURES + ['july_departures_per_weekday_hour', 'july_arrivals_per_weekday_hour']
    assert T.features_for('dock') == T.FEATURES


def test_short_name_map_uses_training_start_and_drops_shared_codes():
    """Codes come from the latest information at or before the date; a code held by two stations is left out."""
    t0, t1 = pd.Timestamp('2026-08-01', tz='UTC'), pd.Timestamp('2026-09-01', tz='UTC')
    info = pd.DataFrame({'station_id': ['a', 'a', 'b', 'c', 'd'], 'fetched_at': [t0, t1, t0, t0, t0],
                         'short_name': ['100', '999', '200', '300', '300']})
    mapping = T.short_name_map(info, pd.Timestamp('2026-08-24', tz='UTC'))
    # Confirm the later code for station a is ignored and the shared code 300 is dropped.
    assert mapping == {'100': 'a', '200': 'b'}


def test_profiles_average_july_trips_per_weekday_and_keep_unseen_stations_missing():
    """Counts are divided by the number of that weekday in July 2026; a station with no trip stays missing."""
    trips = pd.DataFrame({'started_at': ['2026-07-06 08:10:00', '2026-07-13 08:50:00', '2026-08-03 08:10:00'],
                          'ended_at': ['2026-07-06 08:30:00', '2026-07-13 09:05:00', '2026-08-03 08:30:00'],
                          'start_station_id': ['100', '100', '100'], 'end_station_id': ['200', '200', '200']}, dtype=str)
    counts = T.count_trips(trips, {'100': 'a', '200': 'b'})
    profiles = T.build_profiles(counts, ['a', 'b', 'c']).set_index(T.TRIP_KEYS)
    # Confirm two Monday 8 a.m. departures from a over four July Mondays, and the August trip ignored.
    assert profiles.loc[('a', 0, 8), 'july_departures_per_weekday_hour'] == 2 / 4
    assert profiles.loc[('a', 0, 8), 'july_arrivals_per_weekday_hour'] == 0
    # Confirm arrivals at b are split by hour (8:30 and 9:05).
    assert profiles.loc[('b', 0, 8), 'july_arrivals_per_weekday_hour'] == 1 / 4
    assert profiles.loc[('b', 0, 9), 'july_arrivals_per_weekday_hour'] == 1 / 4
    # Confirm station c, with no July trip, is missing and every station has 168 rows.
    assert profiles.loc['c'].isna().all().all()
    assert len(profiles) == 3 * 168


def test_trip_rates_join_on_new_york_weekday_and_hour():
    """A reading at 00:30 UTC on a Tuesday is Monday 8:30 p.m. in New York and takes the Monday 20:00 rates."""
    profiles = pd.DataFrame({'station_id': ['s1', 's1'], 'trip_dow': [0, 1], 'trip_hour': [20, 0],
                             'july_departures_per_weekday_hour': [3.0, 9.0], 'july_arrivals_per_weekday_hour': [1.0, 9.0]})
    X = pd.DataFrame({'station_id': ['s1', 's2'], 'fetched_at': ['2026-09-01T00:30:00Z'] * 2})
    out = T.add_trip_profiles(X, profiles)
    # Confirm the New York weekday and hour are used, row order is kept and an unknown station stays missing.
    assert out.july_departures_per_weekday_hour.iloc[0] == 3.0
    assert np.isnan(out.july_departures_per_weekday_hour.iloc[1])
    assert list(out.station_id) == ['s1', 's2']


def test_jersey_city_archive_only_fills_stations_without_new_york_trips():
    """A station in both archives keeps its New York counts only; a station only in the second archive is filled from it."""
    idx = ['station_id', 'trip_dow', 'trip_hour', 'kind']
    nyc = pd.Series([4, 2], index=pd.MultiIndex.from_tuples([('a', 0, 8, 'depart'), ('b', 0, 8, 'arrive')], names=idx))
    jc = pd.Series([9, 3], index=pd.MultiIndex.from_tuples([('a', 0, 8, 'depart'), ('c', 1, 9, 'depart')], names=idx))
    combined = T.fill_from_later_archives([nyc, jc])
    # Confirm station a is not counted twice and station c comes from the second archive.
    assert combined[('a', 0, 8, 'depart')] == 4
    assert combined[('c', 1, 9, 'depart')] == 3
    assert len(combined) == 3


## July profile grid
def test_profile_grid_accepts_a_full_grid_and_rejects_gaps():
    """A full station, weekday and hour grid passes; a missing hour hidden by a repeated or out-of-range row fails."""
    grid = pd.DataFrame([{'station_id': s, 'trip_dow': d, 'trip_hour': h} for s in ('a', 'b') for d in range(7) for h in range(24)])
    # Confirm a complete grid passes and returns its size.
    assert T.check_profile_grid(grid, ['a', 'b']) == 2 * 168
    gap = grid.drop(index=5)
    for broken in (pd.concat([gap, grid.iloc[[6]]]), pd.concat([gap, grid.iloc[[0]].assign(trip_hour=24)])):
        try:
            T.check_profile_grid(broken, ['a', 'b'])
        except ValueError:
            continue
        # Confirm the same row count with a hidden gap is not accepted.
        raise AssertionError('a hidden gap passed the profile check')


## Class workspace additions (December 14)
CFG = json.loads((HERE / 'config.json').read_text())


def test_acs_file_matches_fingerprint_and_covers_every_station():
    areas = T.read_areas(HERE / CFG['areas_file'])
    acs = T.read_acs(HERE / CFG['acs_file'], CFG['acs_sha256'], areas.station_id)
    # Confirm one row per scored station, the six model measures, and the four stations with some missing values.
    assert len(acs) == 2526 and list(acs.columns) == ['station_id'] + T.ACS_COLS
    assert T.incomplete_acs_stations(acs) == 4


def test_acs_file_is_refused_when_changed_or_incomplete(tmp_path):
    areas = T.read_areas(HERE / CFG['areas_file'])
    changed = tmp_path / 'acs.csv'
    changed.write_bytes((HERE / CFG['acs_file']).read_bytes() + b'\n')
    # Confirm a changed file is refused by its fingerprint.
    try:
        T.read_acs(changed, CFG['acs_sha256'], areas.station_id)
        raise AssertionError('changed file accepted')
    except ValueError:
        pass
    # Confirm a station list that differs from the file is refused.
    try:
        T.read_acs(HERE / CFG['acs_file'], CFG['acs_sha256'], list(areas.station_id)[:-1])
        raise AssertionError('short station list accepted')
    except ValueError:
        pass


def test_same_acs_ignores_row_order_and_detects_a_change():
    acs = pd.read_csv(HERE / CFG['acs_file'], dtype={'station_id': str})
    # Confirm reordered rows (with missing values) still compare equal.
    assert T.same_acs(acs.sample(frac=1, random_state=1), acs)
    changed = acs.copy()
    changed.loc[0, 'poverty_pct_500m'] += 0.001
    # Confirm one changed value is detected.
    assert not T.same_acs(changed, acs)


def test_defaults_point_to_the_class_workspace():
    # Confirm no notebook default or config value names a Free Edition table or schema.
    for path in list(HERE.glob('*.py')) + list(HERE.glob('*.md')) + [HERE / 'config.json'] + list((HERE / 'jobs').glob('*.yml')):
        text = path.read_text()
        assert 'workspace.citibike_team3' not in text and 'workspace.default.' not in text, path.name
    # Confirm the experiment is a fixed path (a job run from the Git branch has no folder of its own).
    assert T.default_experiment('/any/path/notebook') == T.DEFAULT_EXPERIMENT == '/Shared/citibike_team3_mlflow'


def test_models_use_mlflow_format_and_jobs_use_standard_mode():
    # Confirm no notebook saves or loads a joblib file (the classifier is stored in MLflow's scikit-learn format).
    for path in HERE.glob('*.py'):
        code = '\n'.join(line for line in path.read_text().splitlines() if not line.lstrip().startswith('#'))
        assert 'joblib' not in code, path.name
    # Confirm every job file runs serverless in Standard mode (the lower-cost setting).
    jobs = list((HERE / 'jobs').glob('*.yml'))
    assert len(jobs) == 5
    for path in jobs:
        assert 'performance_target: STANDARD' in path.read_text(), path.name


def test_scoring_jobs_are_defined_paused():
    # Confirm neither scoring job starts on its own before training (dev) or promotion (production).
    for name in ('team3_scoring_dev.yml', 'team3_scoring.yml'):
        assert 'pause_status: PAUSED' in (HERE / 'jobs' / name).read_text(), name
