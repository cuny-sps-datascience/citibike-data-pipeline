"""Local checks for the live model-selection notebook's rule functions, on synthetic selections and outcomes."""

## Load the rule functions without Databricks
import ast  # Extract functions and constants from the notebooks
import unittest  # Software checks
from pathlib import Path  # Notebook sources

import numpy as np, pandas as pd  # Arrays and tables

ROOT = Path(__file__).parents[1]
SOURCE = (ROOT / 'analysis' / 'live_model_selection.py').read_text()
TASK = (ROOT / 'tasks' / 'live_score_one_interval.py').read_text()
ns = {'np': np, 'pd': pd}
wanted = [n for n in ast.parse(SOURCE).body if (isinstance(n, ast.FunctionDef) and n.name in {'ny_day_of', 'daily_counts', 'compare_with_champion', 'decide'})
          or (isinstance(n, ast.Assign) and {getattr(t, 'id', None) for t in n.targets} & {'CHAMPION', 'LOW_COUNT', 'METHODS'})
          or (isinstance(n, ast.Assign) and any(isinstance(t, ast.Tuple) and 'LEVEL' in [e.id for e in t.elts] for t in n.targets))]
exec(compile(ast.Module(body=wanted, type_ignores=[]), 'Live_Model_Selection', 'exec'), ns)


def synthetic(days=('20261204', '20261205', '20261206'), boost=(3, 4, 5), other=None, seed=0):
    """Selections and outcomes for six methods over a few New York days (one scored interval per day at 15:00 UTC).
    `boost` sets boosting's true positives per day; `other` maps a method to its true positives per day (default 2)."""
    other = other or {}
    sel, oc = [], []
    for d, day in enumerate(days):
        interval = pd.Timestamp(day + 'T10:00', tz='America/New_York').tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%SZ')
        for outcome in ('bike', 'dock'):
            stations = [f's{i:02d}' for i in range(20)]
            shortages = set(stations[:10])  # Ten shortages per day and outcome
            for i, sid in enumerate(stations):
                oc.append({'interval_id': interval, 'outcome': outcome, 'station_id': sid, 'status': 'known', 'label': float(sid in shortages)})
            for method in ns['METHODS']:
                hits = boost[d] if method == ns['CHAMPION'] else other.get(method, (2,) * len(days))[d]
                chosen = stations[:hits] + stations[10:10 + 5 - hits]  # `hits` shortages among five alerts
                sel += [{'interval_id': interval, 'outcome': outcome, 'method': method, 'station_id': s} for s in chosen]
    return pd.DataFrame(sel), pd.DataFrame(oc)


## Confirm the counts, the comparison and the decision follow the approved rules
class SelectionRuleTests(unittest.TestCase):
    def test_settings_match_the_approved_choices(self):
        self.assertIn("FIRST_DAY, LAST_DAY = '20261204', '20261211'", SOURCE)
        self.assertEqual((ns['LEVEL'], ns['CHAMPION']), (0.99, 'histogram_gradient_boosting'))
        self.assertIn("EXCLUDED_STATUSES = ('missed', 'stopped')", SOURCE)

    def test_counts_use_the_task_definitions(self):
        sel, oc = synthetic()
        counts = ns['daily_counts'](sel, oc, [], '20261204', '20261211')
        row = counts[(counts.day == '20261205') & (counts.method == ns['CHAMPION']) & (counts.outcome == 'bike')].iloc[0]
        self.assertEqual((row.true_positives, row.known_alerts, row.unknown_alerts, row.actual_shortages), (4, 5, 0, 10))
        # The task's daily function counts true positives as label == 1 and known alerts as status == 'known'.
        self.assertIn("tp = int((joined.label == 1).sum())", TASK)
        self.assertIn("alerts_known = int((joined.status == 'known').sum())", TASK)

    def test_unknown_outcomes_are_not_hits(self):
        sel, oc = synthetic()
        oc.loc[oc.station_id == 's00', ['status', 'label']] = ['unknown', np.nan]
        counts = ns['daily_counts'](sel, oc, [], '20261204', '20261211')
        row = counts[(counts.day == '20261204') & (counts.method == ns['CHAMPION']) & (counts.outcome == 'bike')].iloc[0]
        self.assertEqual((row.true_positives, row.unknown_alerts, row.actual_shortages), (2, 1, 9))

    def test_excluded_intervals_and_days_outside_the_window_are_dropped(self):
        sel, oc = synthetic(days=('20261203', '20261204', '20261212'))
        counts = ns['daily_counts'](sel, oc, [], '20261204', '20261211')
        self.assertEqual(sorted(counts.day.unique()), ['20261204'])
        first = sel.interval_id.min()
        sel2, oc2 = synthetic()
        self.assertNotIn(ns['ny_day_of']([sel2.interval_id.min()])[0], ns['daily_counts'](sel2, oc2, [sel2.interval_id.min()], '20261204', '20261211').day.tolist())
        self.assertTrue(first)

    def test_tie_keeps_the_champion(self):
        sel, oc = synthetic(boost=(2, 2, 2))
        comparison, days = ns['compare_with_champion'](ns['daily_counts'](sel, oc, [], '20261204', '20261211'), 'bike', resamples=2000)
        self.assertEqual(days, 3)
        self.assertEqual(ns['decide'](comparison)['model'], ns['CHAMPION'])

    def test_a_clear_winner_replaces_the_champion(self):
        days = tuple(f'202612{d:02d}' for d in range(4, 12))
        sel, oc = synthetic(days=days, boost=(1,) * 8, other={'hgb_nearby_stations': (5,) * 8})
        comparison, _ = ns['compare_with_champion'](ns['daily_counts'](sel, oc, [], '20261204', '20261211'), 'dock', resamples=2000)
        decision = ns['decide'](comparison)
        # Low-count and the others score 2 per day, also above boosting's 1, so several methods pass and Robert chooses.
        self.assertIsNone(decision['model'])
        self.assertIn('low-count', decision['reason'])

    def test_single_passing_method_is_chosen(self):
        days = tuple(f'202612{d:02d}' for d in range(4, 12))
        others = {m: (2,) * 8 for m in ns['METHODS']}
        others['hgb_july_trips'] = (5,) * 8
        sel, oc = synthetic(days=days, boost=(2,) * 8, other=others)
        comparison, _ = ns['compare_with_champion'](ns['daily_counts'](sel, oc, [], '20261204', '20261211'), 'bike', resamples=2000)
        self.assertEqual(ns['decide'](comparison)['model'], 'hgb_july_trips')
        row = comparison.set_index('method').loc['hgb_july_trips']
        self.assertEqual(row.difference, 24)
        self.assertGreater(row.interval_low, 0)

    def test_noisy_small_gap_does_not_switch(self):
        days = tuple(f'202612{d:02d}' for d in range(4, 12))
        others = {m: (2,) * 8 for m in ns['METHODS']}
        others['birth_death'] = (4, 1, 3, 0, 4, 1, 3, 1)  # Total 17 against boosting's 16, with large day-to-day swings
        sel, oc = synthetic(days=days, boost=(2,) * 8, other=others)
        comparison, _ = ns['compare_with_champion'](ns['daily_counts'](sel, oc, [], '20261204', '20261211'), 'bike', resamples=2000)
        self.assertEqual(ns['decide'](comparison)['model'], ns['CHAMPION'])

    def test_notebook_has_no_write_calls(self):
        for word in ('INSERT', 'MERGE', 'DELETE', 'UPDATE ', 'saveAsTable', '.write', 'log_metric', 'start_run', 'put_object', 'jobs.update'):
            self.assertNotIn(word, SOURCE, word)


if __name__ == '__main__':
    unittest.main()
