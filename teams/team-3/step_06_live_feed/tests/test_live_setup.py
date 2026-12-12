"""Local checks for the live feed's table setup, job staging notebook and nearby-station training notebook."""

## Load the setup files and the training notebook's nearby-input function
import ast  # Extract one function from a notebook
import re  # Parse table definitions
import unittest  # Software checks
from pathlib import Path  # Notebook sources

import numpy as np, pandas as pd  # Arrays and tables

ROOT = Path(__file__).parents[1]
SQL = (ROOT / 'setup' / 'live_create_tables.sql').read_text()
STAGE = (ROOT / 'setup' / 'stage_live_job.py').read_text()
TRAIN = (ROOT / 'setup' / 'train_nearby_candidate.py').read_text()
TASK = (ROOT / 'tasks' / 'live_score_one_interval.py').read_text()
live = {}
exec(compile((ROOT / 'tasks' / 'live_models.py').read_text(), 'live_models.py', 'exec'), live)
train_ns = {'pd': pd, 'np': np, 'nearby': live['NEARBY_COLS']}
node = next(n for n in ast.parse(TRAIN).body if isinstance(n, ast.FunctionDef) and n.name == 'nearby_inputs')
exec(compile(ast.Module(body=[node], type_ignores=[]), 'train_nearby_candidate.py', 'exec'), train_ns)


def table_columns(table):
    """Column names of one table in the setup SQL."""
    body = re.search(rf'\.{table} \((.*?)\) USING DELTA', SQL, re.S).group(1)
    return [part.split()[0] for part in body.replace('\n', ' ').split(',') if part.strip()]


## Confirm the setup SQL, staging notebook and training notebook match the task
class SetupTests(unittest.TestCase):
    def test_sql_creates_one_schema_and_seven_tables(self):
        statements = [p for p in '\n'.join(l for l in SQL.splitlines() if not l.startswith('--')).split(';') if p.strip()]
        self.assertEqual(len(statements), 8)
        self.assertEqual(SQL.count('CREATE TABLE workspace.citibike_team3_example_label.'), 7)

    def test_extra_tables_hold_every_column_the_task_writes(self):
        self.assertEqual(table_columns('method_scores_v1'),
                         ['interval_id', 'station_id', 'outcome', 'method', 'risk_score', 'run_label', 'model_version'])
        self.assertEqual(table_columns('neighbor_readings_v1'),
                         ['interval_id', 'fetched_at', 'station_id', 'num_bikes_available', 'num_docks_available', 'run_label'])

    def test_staging_uses_the_live_schedule_and_keeps_the_trigger_paused_by_default(self):
        self.assertIn("cron, zone = '0 0/15 6-20 * * ?', 'America/New_York'", STAGE)
        self.assertIn("dbutils.widgets.dropdown('resume_trigger', 'no', ['no', 'yes'])", STAGE)
        self.assertIn('pause_status=jobs.PauseStatus.PAUSED', STAGE)
        # The task requires these settings, so staging must create and check them.
        for setting in ('max_concurrent_runs=1', 'queue=jobs.QueueSettings(enabled=False)', 'disable_auto_optimization=True',
                        'max_retries=0', 'retry_on_timeout=False', 'PERFORMANCE_OPTIMIZED'):
            self.assertIn(setting, STAGE)

    def test_staging_and_task_read_the_same_config_and_parameters(self):
        self.assertIn("'live_config_v2.json'", STAGE)
        self.assertIn("live_config_v2.json", TASK)
        self.assertIn("parameters = ['mode', 'run_label', 'trigger_time', 'stop_after_utc', 'job_id', 'job_run_id']", TASK)
        for key in ('mode', 'run_label', 'trigger_time', 'stop_after_utc', 'job_id', 'job_run_id'):
            self.assertIn(f"'{key}':", STAGE)

    def test_training_stops_before_the_reserved_week_and_logs_the_live_input_order(self):
        self.assertIn("reserved_start = pd.Timestamp('2026-10-05T04:00:00Z')", TRAIN)
        self.assertIn("fold_start, fold_end = pd.Timestamp('2026-09-28T04:00:00Z'), reserved_start", TRAIN)
        self.assertIn('features = station_time + acs_features + nearby', TRAIN)
        self.assertIn("list(model.feature_names_in_) == features", TRAIN)
        self.assertIn("mlflow.sklearn.log_model(model, name='model'", TRAIN)

    def test_live_nearby_inputs_equal_the_training_definition(self):
        rng = np.random.default_rng(3)
        t = pd.Timestamp('2026-12-03T22:15:00Z')
        times = [t - pd.Timedelta(minutes=m) for m in (75, 60, 45, 30, 15, 0)]
        ids = [f'n{i}' for i in range(6)]
        readings = pd.DataFrame([{'station_id': s, 'fetched_at': when + pd.Timedelta(seconds=int(rng.integers(0, 40))),
                                  'num_bikes_available': int(rng.integers(0, 8)), 'num_docks_available': int(rng.integers(0, 8))}
                                 for when in times for s in ids if rng.random() > 0.2])
        pairs = pd.DataFrame({'station_id': ['a'] * 4 + ['b'] * 3, 'station_id_n': ['n0', 'n1', 'n2', 'n3', 'n3', 'n4', 'n5']})
        decision = t + pd.Timedelta(seconds=60)
        expected = train_ns['nearby_inputs'](pairs, readings, np.array([decision])).drop(columns='decision_at')
        got = live['nearby_inputs'](pairs, readings, decision)
        pd.testing.assert_frame_equal(got.sort_values('station_id').reset_index(drop=True),
                                      expected.sort_values('station_id').reset_index(drop=True), check_dtype=False)


if __name__ == '__main__':
    unittest.main()
