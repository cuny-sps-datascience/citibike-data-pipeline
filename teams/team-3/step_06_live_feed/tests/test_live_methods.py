"""Local checks for the live feed's six ranking methods, daily window and export columns, using synthetic stations."""

## Load the live notebooks' functions without Databricks
import ast  # Extract functions and constants from the notebooks
import json  # Configuration
import unittest  # Software checks
from pathlib import Path  # Notebook sources

import numpy as np, pandas as pd  # Arrays and tables
from scipy.linalg import expm  # Birth-death reference
from sklearn.ensemble import HistGradientBoostingClassifier  # Stand-in fitted models

ROOT = Path(__file__).parents[1]
CFG = json.loads((ROOT / 'inputs' / 'live_config_v2.json').read_text())
ns = {}
exec(compile((ROOT / 'tasks' / 'live_models.py').read_text(), 'live_models.py', 'exec'), ns)
EXPORT = (ROOT / 'tasks' / 'live_export.py').read_text()
export_ns = {'pd': pd, 'np': np}
nodes = [n for n in ast.parse(EXPORT).body if (isinstance(n, ast.FunctionDef) and n.name in {'ny_day', 'ny_day_slots'})
         or (isinstance(n, ast.Assign) and {getattr(t, 'id', None) for t in n.targets} & {'TS', 'EXTRA_METHODS', 'EXTRA_COLS', 'PRED_COLS', 'OUT_COLS'})]
exec(compile(ast.Module(body=nodes, type_ignores=[]), 'live_export.py', 'exec'), export_ns)
TASK = (ROOT / 'tasks' / 'live_score_one_interval.py').read_text()


def stations(n=12, seed=0):
    """Synthetic eligible cohort rows at one decision time."""
    rng = np.random.default_rng(seed)
    cap = rng.integers(15, 40, n)
    bikes = rng.integers(1, 10, n)
    frame = pd.DataFrame({'station_id': [f's{i:02d}' for i in range(n)], 'capacity': cap, 'num_bikes_available': bikes,
                          'num_docks_available': cap - bikes - 1, 'fetched_at': pd.Timestamp('2026-12-03T22:16:00Z')})
    for c in ns['ACS_COLS']:
        frame[c] = rng.random(n)
    frame['july_departures_per_weekday_hour'], frame['july_arrivals_per_weekday_hour'] = rng.random(n) * 6, rng.random(n) * 6
    return ns['add_station_time'](frame)


## Confirm each method reproduces its development formula
class MethodTests(unittest.TestCase):
    def test_station_time_uses_new_york_clock(self):
        X = stations()
        # 22:16 UTC is 17:16 in New York in December.
        self.assertEqual(int(X.trip_hour.iloc[0]), 17)
        self.assertAlmostEqual(float(X.hour_sin.iloc[0]), np.sin((17 + 16 / 60) * 2 * np.pi / 24), places=9)

    def test_logistic_matches_the_phase_1_formula(self):
        X = stations()
        params = {'intercept': -1.0, 'mean': [1.0] * 7, 'scale': [2.0] * 7, 'coef': [0.1, -0.2, 0.0, 0.3, -0.1, 0.05, 0.02]}
        z = -1.0 + ((X[ns['STATION_TIME']].to_numpy(float) - 1.0) / 2.0) @ np.array(params['coef'])
        np.testing.assert_allclose(ns['logistic_from_parameters'](params, X), 1 / (1 + np.exp(-z)))

    def test_birth_death_matches_the_phase_8_chain(self):
        X = stations()
        r = X.iloc[3]
        c, n0 = int(r.num_bikes_available + r.num_docks_available), int(r.num_bikes_available)
        q = np.zeros((c + 1, c + 1))
        q[np.arange(c), np.arange(1, c + 1)] = r.july_arrivals_per_weekday_hour
        q[np.arange(1, c + 1), np.arange(c)] = r.july_departures_per_weekday_hour
        q[np.diag_indices(c + 1)] = -q.sum(axis=1)
        p = expm(q)
        self.assertAlmostEqual(ns['birth_death_scores'](X, 'bike')[3], p[n0, 0], places=12)
        self.assertAlmostEqual(ns['birth_death_scores'](X, 'dock')[3], p[n0, c], places=12)

    def test_missing_july_profile_gets_zero_rates(self):
        X = stations().assign(july_departures_per_weekday_hour=np.nan, july_arrivals_per_weekday_hour=np.nan)
        # With no movement, a station that is not empty has zero chance of becoming empty.
        self.assertTrue((ns['birth_death_scores'](X, 'bike') == 0).all())

    def test_low_count_ranks_like_the_package_rule(self):
        X = stations().assign(eligible=True)
        scores = ns['score_methods'](X, 'bike', X.eligible, {}, {}, ['low_count_rule'])
        top = ns['top_five'](X.assign(risk_score=scores['low_count_rule']), 'risk_score')
        expected = X.sort_values(['num_bikes_available', 'station_id']).head(5).station_id.tolist()
        self.assertEqual(top.station_id.tolist(), expected)
        self.assertEqual(top['rank'].tolist(), [1, 2, 3, 4, 5])

    def test_fitted_methods_use_their_own_inputs_and_skip_ineligible_rows(self):
        X = stations(40, seed=1)
        y = (X.num_bikes_available < 4).astype(int)
        models = {}
        for method in ('histogram_gradient_boosting', 'hgb_july_trips'):
            models[(method, 'bike')] = HistGradientBoostingClassifier(max_iter=5).fit(X[ns['FEATURES'][method]], y)
        eligible = pd.Series([True] * 30 + [False] * 10)
        out = ns['score_methods'](X, 'bike', eligible, models, {}, ['histogram_gradient_boosting', 'hgb_july_trips'])
        for method, risk in out.items():
            self.assertTrue(np.isnan(risk[30:]).all() and np.isfinite(risk[:30]).all(), method)

    def test_nearby_inputs_match_the_experiment_definitions(self):
        pairs = pd.DataFrame({'station_id': ['a', 'a', 'b'], 'station_id_n': ['n1', 'n2', 'n1']})
        t = pd.Timestamp('2026-12-03T22:16:00Z')
        readings = pd.DataFrame({'station_id': ['n1', 'n2', 'n1', 'n2'], 'fetched_at': [t, t, t - pd.Timedelta(hours=1), t - pd.Timedelta(minutes=50)],
                                 'num_bikes_available': [0, 4, 3, 9], 'num_docks_available': [10, 6, 7, 1]})
        out = ns['nearby_inputs'](pairs, readings, t).set_index('station_id')
        self.assertEqual(int(out.at['a', 'nearby_stations']), 2)
        self.assertAlmostEqual(out.at['a', 'nearby_bike_share'], 4 / 20)
        self.assertAlmostEqual(out.at['a', 'nearby_empty_share'], 0.5)
        # Only n1 has a reading about an hour earlier (n2's is 50 minutes earlier, outside the 10-minute tolerance).
        self.assertEqual(out.at['a', 'nearby_bike_change_1h'], -3)

    def test_neighbor_pairs_use_500_metres(self):
        cohort = pd.DataFrame({'station_id': ['a'], 'lat': [40.7], 'lon': [-74.0]})
        everyone = pd.DataFrame({'station_id': ['a', 'near', 'far'], 'lat': [40.7, 40.703, 40.72], 'lon': [-74.0, -74.0, -74.0]})
        self.assertEqual(ns['neighbor_pairs'](cohort, everyone).station_id_n.tolist(), ['near'])


## Confirm the daily window, export columns and write boundaries
class WindowAndExportTests(unittest.TestCase):
    def test_daily_window_has_58_slots_and_follows_new_york_time(self):
        for day in ('20261203', '20260308', '20261101'):
            _, slots = export_ns['ny_day_slots'](day, CFG['daily_window_new_york'])
            with self.subTest(day=day):
                self.assertEqual(len(slots), 58)
                local = pd.to_datetime(slots, utc=True).tz_convert('America/New_York').strftime('%H:%M')
                self.assertEqual((local[0], local[-1]), ('06:00', '20:15'))

    def test_files_keep_version_1_columns_and_add_two_per_extra_method(self):
        self.assertEqual(export_ns['PRED_COLS'][:25][-1], 'no_vehicle_group')
        self.assertEqual(len(export_ns['EXTRA_COLS']), 8)
        self.assertEqual(export_ns['PRED_COLS'][-8:], export_ns['EXTRA_COLS'])
        self.assertEqual(export_ns['OUT_COLS'][-8:], export_ns['EXTRA_COLS'])

    def test_export_writes_only_live_or_test_prefixes(self):
        self.assertIn("prefix == cfg['live_prefix'] and data_kind == 'LIVE'", EXPORT)
        self.assertIn("prefix.startswith(cfg['test_prefix_root']) and data_kind == 'DEVELOPMENT-TEST'", EXPORT)
        self.assertNotIn('pilot/v1/', CFG['live_prefix'])
        self.assertEqual(CFG['live_prefix'], 'contributions/team-3/pilot/v2/')

    def test_task_scores_only_inside_the_scoring_window_and_skips_outside_collection(self):
        self.assertIn("score_now = on_time and in_score", TASK)
        self.assertIn("'status': 'outside_window'", TASK)
        self.assertEqual(CFG['daily_window_new_york'], {'collect_first': '06:00', 'score_first': '06:30', 'score_last': '19:15', 'collect_last': '20:15'})

    def test_live_mode_has_no_stop_time_and_test_mode_requires_one(self):
        self.assertIn("assert P['run_label'] == CFG['live_run_label'] and not P['stop_after_utc']", TASK)
        self.assertIn("assert re.fullmatch(r'dev_[a-z0-9_]{1,40}', P['run_label']) and P['stop_after_utc']", TASK)

    def test_guard_block_matches_task_version_3(self):
        reference = (ROOT / 'tests' / 'reference' / 'guard_block_v3.py').read_text()
        block = reference[reference.index('def project_day_dbu('):]
        self.assertIn(block.strip(), TASK)


if __name__ == '__main__':
    unittest.main()
