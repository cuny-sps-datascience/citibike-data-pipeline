# Databricks notebook source
# MAGIC %md
# MAGIC # Choose the live model for each outcome (rules approved December 4, 2026)
# MAGIC Read-only. Applies `docs/live_model_selection_rules.md` to the six-method live feed (`live_v1`):
# MAGIC
# MAGIC | Rule | Setting |
# MAGIC |---|---|
# MAGIC | Window | Scored intervals of New York days December 4 to December 11, 2026, weekends included |
# MAGIC | Excluded | Intervals the task marked `missed` or `stopped` (a daily-budget skip is recorded as `missed`); nothing else |
# MAGIC | Measure | True positives at five alerts per interval, bikes and open docks separately; unknown outcomes never counted |
# MAGIC | Default | Boosting version 1 (`histogram_gradient_boosting`); a tie goes to it |
# MAGIC | Switch | A method replaces it for an outcome only if the 99% day-level bootstrap interval of its true-positive difference is above zero |
# MAGIC
# MAGIC Counts are computed from the live tables with the same definitions the task uses for its daily MLflow runs, and checked against
# MAGIC those runs where they exist. Before the window has ended and settled, the output is marked **interim** and gives no decision
# MAGIC (the rules allow interim reports only as description). It prints one line, `MODEL_SELECTION`. Nothing is written.

# COMMAND ----------

## Settings
import json  # Printed summary
from pathlib import Path  # Workspace paths

import mlflow, numpy as np, pandas as pd  # Daily runs, resampling, tables

S, LABEL = 'workspace.citibike_team3_live', 'live_v1'
FIRST_DAY, LAST_DAY = '20261204', '20261211'  # New York days, both included (decision A)
LEVEL, RESAMPLES, SEED = 0.99, 10_000, 20261204  # Decision C; fixed seed so reruns agree
CHAMPION = 'histogram_gradient_boosting'
LOW_COUNT = 'low_count_rule'
METHODS = ['low_count_rule', 'logistic_regression', 'histogram_gradient_boosting', 'birth_death', 'hgb_july_trips', 'hgb_nearby_stations']
EXCLUDED_STATUSES = ('missed', 'stopped')

# COMMAND ----------

## Rule functions (no Spark, so the same code runs in local tests)
def ny_day_of(interval_ids):
    """New York calendar day (YYYYMMDD) of each UTC interval ID."""
    return pd.to_datetime(pd.Series(interval_ids), utc=True).dt.tz_convert('America/New_York').dt.strftime('%Y%m%d').to_numpy()


def daily_counts(selections, outcomes, excluded_intervals, first_day, last_day):
    """Per New York day, method and outcome: true positives, known and unknown alerts, actual shortages and pending outcomes.
    Same definitions as the task's daily MLflow runs; intervals in `excluded_intervals` and days outside the window are dropped."""
    sel = selections[~selections.interval_id.isin(excluded_intervals)].assign(day=lambda d: ny_day_of(d.interval_id))
    oc = outcomes[~outcomes.interval_id.isin(excluded_intervals)].assign(day=lambda d: ny_day_of(d.interval_id))
    sel, oc = sel[sel.day.between(first_day, last_day)], oc[oc.day.between(first_day, last_day)]
    joined = sel.merge(oc[['interval_id', 'outcome', 'station_id', 'status', 'label']], on=['interval_id', 'outcome', 'station_id'], how='left')
    counts = joined.groupby(['day', 'method', 'outcome']).agg(
        true_positives=('label', lambda s: int((s == 1).sum())), known_alerts=('status', lambda s: int((s == 'known').sum())),
        unknown_alerts=('status', lambda s: int((s != 'known').sum()))).reset_index()
    known = oc[oc.status == 'known']
    actual = known.groupby(['day', 'outcome']).label.apply(lambda s: int((s == 1).sum())).rename('actual_shortages').reset_index()
    pending = oc[oc.status == 'pending'].groupby(['day', 'outcome']).size().rename('pending_outcomes').reset_index()
    counts = counts.merge(actual, on=['day', 'outcome'], how='left').merge(pending, on=['day', 'outcome'], how='left')
    return counts.fillna({'actual_shortages': 0, 'pending_outcomes': 0}).astype({'actual_shortages': int, 'pending_outcomes': int})


def compare_with_champion(counts, outcome, champion=CHAMPION, level=LEVEL, resamples=RESAMPLES, seed=SEED):
    """For one outcome: each method's total true positives, recall, precision and unknown alerts, and its difference from the
    champion with a percentile interval from resampling whole days (the same resampled days for every method)."""
    table = counts[counts.outcome == outcome].pivot_table(index='day', columns='method', values='true_positives', aggfunc='sum').fillna(0)
    days = table.index.to_numpy()
    rng = np.random.default_rng(seed)
    draws = rng.integers(0, len(days), size=(resamples, len(days)))
    totals = counts[counts.outcome == outcome].groupby('method')[['true_positives', 'known_alerts', 'unknown_alerts']].sum()
    actual = counts[counts.outcome == outcome].drop_duplicates('day').actual_shortages.sum()
    rows = []
    for method in table.columns:
        diff = (table[method] - table[champion]).to_numpy(dtype=float)
        boot = diff[draws].sum(axis=1)
        low, high = np.quantile(boot, [(1 - level) / 2, 1 - (1 - level) / 2])
        t = totals.loc[method]
        rows.append({'method': method, 'true_positives': int(t.true_positives), 'actual_shortages': int(actual),
                     'recall': t.true_positives / actual if actual else None,
                     'precision': t.true_positives / t.known_alerts if t.known_alerts else None,
                     'unknown_alerts': int(t.unknown_alerts), 'difference': int(diff.sum()),
                     'interval_low': float(low), 'interval_high': float(high), 'beats_champion': bool(method != champion and low > 0)})
    return pd.DataFrame(rows).sort_values('true_positives', ascending=False).reset_index(drop=True), len(days)


def decide(comparison, champion=CHAMPION, low_count=LOW_COUNT):
    """Apply rules 1, 4, 5 and 6: keep the champion unless a method's interval is above zero. If the low-count rule passes, or more
    than one method passes, the choice goes to Robert (the approved rules do not pick between them)."""
    passing = comparison[comparison.beats_champion].method.tolist()
    if not passing:
        return {'model': champion, 'reason': 'no method beat boosting version 1 at the 99% level', 'passing': []}
    if low_count in passing:
        return {'model': None, 'reason': 'the low-count rule beat boosting version 1: refer to Robert (rule 6)', 'passing': passing}
    if len(passing) > 1:
        return {'model': None, 'reason': 'more than one method beat boosting version 1: Robert chooses among them', 'passing': passing}
    return {'model': passing[0], 'reason': 'only method whose 99% interval is above zero', 'passing': passing}

# COMMAND ----------

## Read the live tables (read-only)
runs = spark.sql(f"SELECT interval_id, status FROM {S}.interval_runs_v2 WHERE run_label = '{LABEL}'").toPandas()
excluded = runs[runs.status.isin(EXCLUDED_STATUSES)].interval_id.tolist()
selections = spark.sql(f"SELECT interval_id, outcome, method, station_id FROM {S}.selections_v2 WHERE run_label = '{LABEL}'").toPandas()
outcomes = spark.sql(f"SELECT interval_id, outcome, station_id, status, label FROM {S}.outcomes_v2 WHERE run_label = '{LABEL}'").toPandas()
counts = daily_counts(selections, outcomes, excluded, FIRST_DAY, LAST_DAY)
# Confirm every method was scored in the window.
assert set(counts.method) == set(METHODS), sorted(set(counts.method))

# COMMAND ----------

## Check the counts against the task's daily MLflow runs, where logged
home = Path('/Workspace/Users') / spark.sql('SELECT current_user() AS u').first().u
EXPERIMENT = str(home / 'Citi Bike Team 3 - Refactor Development 2026-11-23' / 'citibike_team3_live')
logged = mlflow.search_runs(experiment_names=[EXPERIMENT], filter_string=f"tags.run_label = '{LABEL}'") if mlflow.get_experiment_by_name(EXPERIMENT) else pd.DataFrame()
if len(logged):
    logged = logged.rename(columns={'tags.new_york_day': 'day', 'tags.method': 'method', 'tags.outcome': 'outcome',
                                    'metrics.true_positives': 'mlflow_true_positives'})[['day', 'method', 'outcome', 'mlflow_true_positives']]
    check = counts.merge(logged, on=['day', 'method', 'outcome'], how='inner')
    # Excluded intervals are never selected, so the two counts should agree for days whose outcomes had settled when logged.
    mlflow_mismatches = int((check.true_positives != check.mlflow_true_positives).sum())
    mlflow_days = sorted(check.day.unique().tolist())
else:
    mlflow_mismatches, mlflow_days = None, []

# COMMAND ----------

## Compare and decide (interim reports give no decision)
today_ny = pd.Timestamp.now(tz='America/New_York').strftime('%Y%m%d')
pending_total = int(counts.drop_duplicates(['day', 'outcome']).pending_outcomes.sum())
final = today_ny > LAST_DAY and pending_total == 0
result = {'window': [FIRST_DAY, LAST_DAY], 'final': final, 'pending_outcomes': pending_total, 'excluded_intervals': len(excluded),
          'mlflow_days_checked': mlflow_days, 'mlflow_mismatches': mlflow_mismatches, 'outcomes': {}}
for outcome in ('bike', 'dock'):
    comparison, n_days = compare_with_champion(counts, outcome)
    display(comparison)
    result['outcomes'][outcome] = {'days': n_days, 'comparison': comparison.to_dict('records'),
                                   'decision': decide(comparison) if final else 'interim: descriptive only, no decision'}
print('MODEL_SELECTION ' + json.dumps(result, default=str))
