# Databricks notebook source
# MAGIC %md
# MAGIC # Citi Bike Team 3: predicting station shortages one hour ahead
# MAGIC **Question.** Which Citi Bike stations will run out of bikes, or out of open docks, in the next hour? Every 15 minutes the
# MAGIC live feed reads the public station feed, scores the team's cohort of stations with six methods, and sends five alerts per
# MAGIC method and outcome. One hour later it records whether each station actually ran out.
# MAGIC
# MAGIC **This notebook is read-only.** It shows the feed's status, the six registered models, the development results and the live
# MAGIC results so far, and applies the model-selection rules (section 6). Run all cells; it takes about a minute.
# MAGIC
# MAGIC *Live figures start on December 4, 2026, the first live day.*

# COMMAND ----------

## 1. Links
from databricks.sdk import WorkspaceClient  # Find the job, experiment, models and dashboard by name

w = WorkspaceClient()
HOST = w.config.host.rstrip('/')
ME = spark.sql('SELECT current_user() AS u').first().u
JOB_NAME = 'Citi Bike Team 3 - Live 15-minute feed'
EXPERIMENT = f'/Users/{ME}/Citi Bike Team 3 - Refactor Development 2026-11-23/citibike_team3_live'
DASHBOARD = 'Citi Bike Team 3 - Live Model Comparison'
MODEL_SCHEMA = 'workspace.citibike_team3_final'
job = next(j for j in w.jobs.list(name=JOB_NAME) if j.settings.name == JOB_NAME)
experiment_id = w.experiments.get_by_name(EXPERIMENT).experiment.experiment_id
dashboard = next((d for d in w.lakeview.list() if d.display_name == DASHBOARD), None)
links = [('Live job (runs every 15 minutes)', f'{HOST}/jobs/{job.job_id}'),
         ('MLflow experiment (daily results per method)', f'{HOST}/ml/experiments/{experiment_id}'),
         ('Registered models (alias live)', f"{HOST}/explore/data/models/{MODEL_SCHEMA.replace('.', '/')}"),
         ('Dashboard', f'{HOST}/dashboardsv3/{dashboard.dashboard_id}/published' if dashboard else None)]
displayHTML('<ul style="font-size:15px">' + ''.join(f'<li><a href="{u}" target="_blank">{t}</a></li>' if u else f'<li>{t}: not created yet</li>'
                                                    for t, u in links) + '</ul>')

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The six methods
# MAGIC | Method | What it is | Trained model |
# MAGIC |---|---|---|
# MAGIC | Low-count rule | The five stations with the fewest bikes (or open docks) right now | None |
# MAGIC | Logistic regression | The submitted MVP model: 7 station and time inputs | Stored coefficients |
# MAGIC | **Boosting v1** | Approved histogram gradient boosting: 7 station and time inputs + 6 neighborhood (ACS) inputs | `bike_boosting_v1`, `dock_boosting_v1` |
# MAGIC | Birth–death | A queue model: July rental and return rates move the count up and down over the hour | None (calculated) |
# MAGIC | Boosting + July trips | Boosting v1's inputs + July departures and arrivals for that weekday and hour | `bike_boosting_july_trips`, `dock_boosting_july_trips` |
# MAGIC | Boosting + nearby stations | Boosting v1's inputs + bikes, docks, empty and full shares at stations within 500 m | `bike_boosting_nearby_stations`, `dock_boosting_nearby_stations` |
# MAGIC
# MAGIC Every method scores the same eligible stations at the same 15-minute decision times and picks five alerts per outcome, so the comparison is paired.

# COMMAND ----------

## 3. Live feed status today (New York time)
import json  # Interval details
import pandas as pd  # Tables

today = pd.Timestamp.now(tz='America/New_York').normalize()
runs = [r for r in w.jobs.list_runs(job_id=job.job_id, start_time_from=int(today.tz_convert('UTC').timestamp() * 1000))]
finished = [r for r in runs if r.state and r.state.result_state]
intervals = spark.sql("SELECT interval_id, status FROM workspace.citibike_team3_live.interval_runs_v2 WHERE run_label = 'live_v1'").toPandas()
intervals['ny_time'] = pd.to_datetime(intervals.interval_id, utc=True).dt.tz_convert('America/New_York')
FIRST_LIVE_DAY = pd.Timestamp('2026-12-04', tz='America/New_York')  # The December 3 8:15 p.m. collection-only interval is left out
intervals = intervals[intervals.ny_time >= FIRST_LIVE_DAY]
todays = intervals[intervals.ny_time >= today]
status = pd.DataFrame([
    {'Measure': 'Job trigger', 'Value': w.jobs.get(job.job_id).settings.schedule.pause_status.value.title()},
    {'Measure': 'Runs started today', 'Value': len(runs)},
    {'Measure': 'Runs succeeded today', 'Value': f"{sum(r.state.result_state.value == 'SUCCESS' for r in finished)} of {len(finished)} finished"},
    {'Measure': 'Intervals recorded today', 'Value': ', '.join(f'{s}: {n}' for s, n in todays.status.value_counts().items()) or 'none yet'},
    {'Measure': 'Latest interval', 'Value': todays.ny_time.max().strftime('%I:%M %p') if len(todays) else 'none yet'},
    {'Measure': 'Live days so far', 'Value': intervals.ny_time.dt.date.nunique()}])
display(status)

# COMMAND ----------

## 4. The six registered models (alias `live`)
from mlflow import MlflowClient  # Registry
import mlflow

mlflow.set_registry_uri('databricks-uc')
client = MlflowClient()
models = []
for key in ('boosting_v1', 'boosting_july_trips', 'boosting_nearby_stations'):
    for outcome in ('bike', 'dock'):
        name = f'{MODEL_SCHEMA}.{outcome}_{key}'
        version = client.get_model_version_by_alias(name, 'live')
        models.append({'Registered model': name.split('.')[-1], 'Version (alias live)': version.version,
                       'Checked identical to the live model': version.tags.get('verified_equal_to_live', 'not checked'),
                       'Description': client.get_registered_model(name).description.split('. ')[0]})
display(pd.DataFrame(models))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Development results (September 28 – October 4, 2026; five alerts per poll, 2,004 polls)
# MAGIC Shortages caught out of all known shortages among eligible stations. The reserved October 5–11 test week was never used.

# COMMAND ----------

## Development table (counts from the write-up V3 and its evidence files)
DEV = [('Low-count rule', 1575, 2179), ('Logistic regression', 1612, 2296), ('Boosting v1', 1814, 2656),
       ('Birth–death', 1556, 2450), ('Boosting + July trips', 1833, 2723), ('Boosting + nearby stations', 1851, 2728)]
BIKE_SHORTAGES, DOCK_SHORTAGES = 3024, 5444
dev = pd.DataFrame([{'Method': m, 'Bikes caught': f'{b:,}/{BIKE_SHORTAGES:,} ({b / BIKE_SHORTAGES:.1%})',
                     'Open docks caught': f'{d:,}/{DOCK_SHORTAGES:,} ({d / DOCK_SHORTAGES:.1%})'} for m, b, d in DEV])
display(dev)
print('Note: the nearby-station model was checked on this same week after training on earlier data, so its row is not a held-out test.')

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Live results and the model choice
# MAGIC The next cell runs `step_06_live_feed/analysis/live_model_selection`: it counts each method's shortages caught per day from the live tables and applies the
# MAGIC rules fixed on December 4 (window December 4–11, bikes and open docks separately, boosting v1 kept unless another method's 99%
# MAGIC day-level interval is above zero). Before December 11 has ended and settled, the result is marked interim and gives no decision.

# COMMAND ----------

# MAGIC %run ../step_06_live_feed/analysis/live_model_selection

# COMMAND ----------

## Daily shortages caught per method, and each method's difference from boosting v1
import numpy as np  # Bar positions
import matplotlib.pyplot as plt  # Charts

LABELS = {'low_count_rule': 'Low-count rule', 'logistic_regression': 'Logistic regression', 'histogram_gradient_boosting': 'Boosting v1',
          'birth_death': 'Birth–death', 'hgb_july_trips': 'Boosting + July trips', 'hgb_nearby_stations': 'Boosting + nearby stations'}
ORDER = list(LABELS.values())  # Fixed method order, so colors and positions match across panels
COLORS = {'Boosting v1': '#1f4e79', 'Low-count rule': '#9e9e9e', 'Logistic regression': '#c4a35a', 'Birth–death': '#7a9e7e',
          'Boosting + July trips': '#d17a22', 'Boosting + nearby stations': '#8e5ea2'}
fig, axes = plt.subplots(2, 2, figsize=(15, 9.5))
for col, (outcome, title) in enumerate([('bike', 'No bikes left'), ('dock', 'No open docks left')]):
    daily = counts[counts.outcome == outcome].assign(Method=lambda d: d.method.map(LABELS))
    days = sorted(daily.day.unique())
    width = 0.8 / len(ORDER)
    ax = axes[0, col]
    for i, method in enumerate(ORDER):
        values = daily[daily.Method == method].set_index('day').true_positives.reindex(days).fillna(0)
        ax.bar(np.arange(len(days)) + (i - (len(ORDER) - 1) / 2) * width, values, width=width, color=COLORS[method], label=method)
    ax.set_xticks(np.arange(len(days)), [pd.to_datetime(d, format='%Y%m%d').strftime('%a %b %d') for d in days])
    ax.set_title(f'{title}\nshortages caught per day (five alerts per interval)', fontsize=12, loc='left')
    ax.set_ylabel('Shortages caught'); ax.grid(axis='y', alpha=0.25); ax.spines[['top', 'right']].set_visible(False)
    comp = pd.DataFrame(result['outcomes'][outcome]['comparison'])
    comp = comp[comp.method != CHAMPION].assign(Method=lambda d: d.method.map(LABELS)).sort_values('difference')
    ax = axes[1, col]
    ax.errorbar(comp.difference, comp.Method, xerr=[comp.difference - comp.interval_low, comp.interval_high - comp.difference],
                fmt='o', color='#1f4e79', ecolor='#7f9cb8', capsize=4)
    ax.axvline(0, color='#444', lw=1)
    ax.set_title(f'{title}\ndifference from boosting v1 over the window (99% interval)', fontsize=12, loc='left')
    ax.set_xlabel('Shortages caught minus boosting v1'); ax.grid(axis='x', alpha=0.25); ax.spines[['top', 'right']].set_visible(False)
axes[0, 1].legend(frameon=False, fontsize=9, loc='upper left', bbox_to_anchor=(1.0, 1.0))
fig.tight_layout()
plt.show()  # Shown once

# COMMAND ----------

## Summary per outcome
summary_rows = []
for outcome, title in [('bike', 'No bikes left'), ('dock', 'No open docks left')]:
    comp = pd.DataFrame(result['outcomes'][outcome]['comparison'])
    for _, r in comp.iterrows():
        summary_rows.append({'Outcome': title, 'Method': LABELS[r.method], 'Shortages caught': f"{r.true_positives}/{r.actual_shortages}",
                             'Recall': f'{r.recall:.1%}' if pd.notna(r.recall) else '', 'Precision': f'{r.precision:.1%}' if pd.notna(r.precision) else '',
                             'Unknown alerts': r.unknown_alerts,
                             'Difference from boosting v1 (99% interval)': '' if r.method == CHAMPION else f"{r.difference:+d} ({r.interval_low:+.0f} to {r.interval_high:+.0f})"})
display(pd.DataFrame(summary_rows))
for outcome, title in [('bike', 'No bikes left'), ('dock', 'No open docks left')]:
    decision = result['outcomes'][outcome]['decision']
    text = decision if isinstance(decision, str) else (f"{LABELS.get(decision['model'], 'Referred to Robert')}: {decision['reason']}")
    days = result['outcomes'][outcome]['days']
    print(f"{title} ({days} day{'' if days == 1 else 's'}): {text}")
