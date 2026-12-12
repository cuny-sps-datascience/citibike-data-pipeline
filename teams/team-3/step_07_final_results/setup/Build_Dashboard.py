# Databricks notebook source
# MAGIC %md
# MAGIC # Build the live model-comparison dashboard
# MAGIC - Every figure starts on New York day December 4, 2026, the first live day.
# MAGIC - The two per-day charts are full-width grouped bars, one group per day; the health chart also labels days.
# MAGIC - A refresh schedule (`REFRESH_CRON`) updates the published view, which otherwise shows its last cached result.
# MAGIC
# MAGIC Creates (or updates) the dashboard *Citi Bike Team 3 - Live Model Comparison* in the final folder and publishes it. Every
# MAGIC dataset is a read-only query on the live tables (`workspace.citibike_team3_live`, run label `live_v1`); nothing else is
# MAGIC written. The dashboard uses the workspace's serverless SQL warehouse, found by name. It prints one line, `DASHBOARD`.

# COMMAND ----------

## Settings
import json  # Dashboard definition

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import dashboards

w = WorkspaceClient()
NAME = 'Citi Bike Team 3 - Live Model Comparison'
here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
FOLDER = here.rsplit('/', 2)[0]  # The final folder (this notebook is in its setup/ subfolder)
S, LABEL = 'workspace.citibike_team3_live', 'live_v1'
START = '2026-12-04T05:00:00Z'  # Midnight New York, December 4: the first live day
REFRESH_CRON, REFRESH_TZ = '0 50 8-20/2 * * ?', 'America/New_York'  # 8:50 a.m. to 8:50 p.m., every two hours (7 refreshes a day)
SCHEDULE_NAME = 'Refresh during the live feed'
warehouses = sorted(w.warehouses.list(), key=lambda x: ('starter' not in (x.name or '').lower(), x.name or ''))
# Confirm a SQL warehouse exists to run the dashboard queries.
assert warehouses, 'No SQL warehouse found'
WAREHOUSE = warehouses[0].id
WAREHOUSE_INFO = {'name': warehouses[0].name, 'size': warehouses[0].cluster_size, 'auto_stop_mins': warehouses[0].auto_stop_mins}

# COMMAND ----------

## Datasets (read-only SQL on the live tables)
NY_DAY = "date(from_utc_timestamp(to_timestamp({col}, \"yyyy-MM-dd'T'HH:mm:ss'Z'\"), 'America/New_York'))"
DAY_LABEL = "date_format({day}, 'MMM dd')"  # A text label ('Dec 04'), so charts treat days as categories in date order
LIVE = f"run_label = '{LABEL}' AND interval_id >= '{START}'"  # Every dataset starts on December 4
LIVE_S = f"s.run_label = '{LABEL}' AND s.interval_id >= '{START}'"  # The same filter on the selections alias
METHOD_LABEL = """CASE {col} WHEN 'histogram_gradient_boosting' THEN 'Boosting v1' WHEN 'low_count_rule' THEN 'Low-count rule'
  WHEN 'logistic_regression' THEN 'Logistic regression' WHEN 'birth_death' THEN 'Birth-death'
  WHEN 'hgb_july_trips' THEN 'Boosting + July trips' WHEN 'hgb_nearby_stations' THEN 'Boosting + nearby stations' END"""
OUTCOME_LABEL = "CASE {col} WHEN 'bike' THEN 'No bikes left' ELSE 'No open docks left' END"
PICKS = f"""SELECT {NY_DAY.format(col='s.interval_id')} AS ny_day, s.outcome, {OUTCOME_LABEL.format(col='s.outcome')} AS outcome_label,
  {METHOD_LABEL.format(col='s.method')} AS method_label, o.status, o.label
FROM {S}.selections_v2 s LEFT JOIN {S}.outcomes_v2 o
  ON o.interval_id = s.interval_id AND o.outcome = s.outcome AND o.station_id = s.station_id AND o.variant = 'single'
WHERE {LIVE_S}"""
DAILY = f"""SELECT ny_day, {DAY_LABEL.format(day='ny_day')} AS day_label, outcome, outcome_label, method_label, COUNT(*) AS alerts,
  SUM(CASE WHEN status = 'known' THEN 1 ELSE 0 END) AS known_alerts, SUM(CASE WHEN label = 1 THEN 1 ELSE 0 END) AS true_positives,
  SUM(CASE WHEN status = 'unknown' THEN 1 ELSE 0 END) AS unknown_alerts
FROM ({PICKS}) GROUP BY ny_day, day_label, outcome, outcome_label, method_label"""
SHORTAGES = f"""SELECT outcome, SUM(CASE WHEN status = 'known' AND label = 1 THEN 1 ELSE 0 END) AS actual_shortages
FROM {S}.outcomes_v2 WHERE {LIVE} AND variant = 'single' GROUP BY outcome"""
DATASETS = {
    'headline': f"""SELECT
  (SELECT COUNT(DISTINCT interval_id) FROM {S}.selections_v2 WHERE {LIVE}) AS scored_intervals,
  (SELECT COUNT(DISTINCT {NY_DAY.format(col='interval_id')}) FROM {S}.selections_v2 WHERE {LIVE}) AS live_days,
  (SELECT COUNT(*) FROM {S}.outcomes_v2 WHERE {LIVE} AND status = 'known') AS known_outcomes,
  (SELECT ROUND(100 * AVG(CASE WHEN status = 'complete' THEN 1 ELSE 0 END), 1) FROM {S}.interval_runs_v2 WHERE {LIVE}) AS pct_intervals_complete""",
    'totals': f"""SELECT d.outcome_label, d.method_label, SUM(d.true_positives) AS true_positives, MAX(t.actual_shortages) AS actual_shortages,
  ROUND(100 * SUM(d.true_positives) / NULLIF(MAX(t.actual_shortages), 0), 1) AS recall_pct,
  ROUND(100 * SUM(d.true_positives) / NULLIF(SUM(d.known_alerts), 0), 1) AS precision_pct, SUM(d.unknown_alerts) AS unknown_alerts
FROM ({DAILY}) d JOIN ({SHORTAGES}) t ON t.outcome = d.outcome GROUP BY d.outcome_label, d.method_label""",
    'daily_bike': f"SELECT * FROM ({DAILY}) WHERE outcome = 'bike'",
    'daily_dock': f"SELECT * FROM ({DAILY}) WHERE outcome = 'dock'",
    'health': f"""SELECT ny_day, {DAY_LABEL.format(day='ny_day')} AS day_label, status, COUNT(*) AS intervals
FROM (SELECT {NY_DAY.format(col='interval_id')} AS ny_day, status FROM {S}.interval_runs_v2 WHERE {LIVE}) GROUP BY 1, 2, 3""",
    'latest_alerts': f"""WITH latest AS (SELECT MAX(interval_id) AS interval_id FROM {S}.selections_v2 WHERE {LIVE})
SELECT date_format(from_utc_timestamp(to_timestamp(s.interval_id, "yyyy-MM-dd'T'HH:mm:ss'Z'"), 'America/New_York'), 'yyyy-MM-dd h:mm a') AS decision_time,
  {OUTCOME_LABEL.format(col='s.outcome')} AS outcome_label, {METHOD_LABEL.format(col='s.method')} AS method_label, s.rank, st.station_name,
  st.lat, st.lon, s.current_count
FROM {S}.selections_v2 s JOIN latest l ON s.interval_id = l.interval_id LEFT JOIN {S}.stations_v2 st ON st.station_id = s.station_id
WHERE {LIVE_S}""",
}

# COMMAND ----------

## Widgets
def query(dataset, fields, aggregated=True):
    """One widget query: `fields` maps a field name to its SQL expression."""
    return [{'name': 'main_query', 'query': {'datasetName': dataset, 'disaggregated': not aggregated,
                                             'fields': [{'name': n, 'expression': e} for n, e in fields.items()]}}]


def frame(title, description=None):
    """Widget title (and optional subtitle)."""
    f = {'showTitle': True, 'title': title}
    if description:
        f.update(showDescription=True, description=description)
    return f


def text(name, lines, x, y, width, height):
    """A text box."""
    return {'widget': {'name': name, 'multilineTextboxSpec': {'lines': lines}}, 'position': {'x': x, 'y': y, 'width': width, 'height': height}}


def counter(name, field, title, x, y):
    """A single number."""
    return {'widget': {'name': name, 'queries': query('headline', {field: f'`{field}`'}, aggregated=False),
                       'spec': {'version': 2, 'widgetType': 'counter', 'encodings': {'value': {'fieldName': field, 'displayName': title}},
                                'frame': frame(title)}},
            'position': {'x': x, 'y': y, 'width': 1, 'height': 2}}


def bar(name, title, description, x, y):
    """Total shortages caught per method, grouped by outcome."""
    fields = {'method_label': '`method_label`', 'outcome_label': '`outcome_label`', 'sum(true_positives)': 'SUM(`true_positives`)'}
    return {'widget': {'name': name, 'queries': query('totals', fields),
                       'spec': {'version': 3, 'widgetType': 'bar', 'frame': frame(title, description), 'mark': {'layout': 'group'},
                                'encodings': {'x': {'fieldName': 'method_label', 'scale': {'type': 'categorical'}, 'displayName': 'Method'},
                                              'y': {'fieldName': 'sum(true_positives)', 'scale': {'type': 'quantitative'}, 'displayName': 'Shortages caught'},
                                              'color': {'fieldName': 'outcome_label', 'scale': {'type': 'categorical'}, 'displayName': 'Outcome'}}}},
            'position': {'x': x, 'y': y, 'width': 6, 'height': 6}}


def daily_bars(name, dataset, title, x, y):
    """Shortages caught per day, one bar per method, grouped by day (readable from the first day on)."""
    fields = {'day_label': '`day_label`', 'ny_day': '`ny_day`', 'method_label': '`method_label`', 'sum(true_positives)': 'SUM(`true_positives`)'}
    return {'widget': {'name': name, 'queries': query(dataset, fields),
                       'spec': {'version': 3, 'widgetType': 'bar', 'frame': frame(title), 'mark': {'layout': 'group'},
                                'encodings': {'x': {'fieldName': 'day_label', 'scale': {'type': 'categorical'},
                                                    'displayName': 'Day (New York)'},
                                              'y': {'fieldName': 'sum(true_positives)', 'scale': {'type': 'quantitative'}, 'displayName': 'Shortages caught'},
                                              'color': {'fieldName': 'method_label', 'scale': {'type': 'categorical'}, 'displayName': 'Method'}}}},
            'position': {'x': x, 'y': y, 'width': 6, 'height': 6}}


def table(name, dataset, columns, title, x, y, width, height):
    """A table; `columns` maps a field name to its header."""
    fields = {c: f'`{c}`' for c in columns}
    cols = [{'fieldName': c, 'displayName': h} for c, h in columns.items()]
    return {'widget': {'name': name, 'queries': query(dataset, fields, aggregated=False),
                       'spec': {'version': 2, 'widgetType': 'table', 'encodings': {'columns': cols}, 'frame': frame(title)}},
            'position': {'x': x, 'y': y, 'width': width, 'height': height}}


def health(name, x, y):
    """Interval statuses per day."""
    fields = {'day_label': '`day_label`', 'ny_day': '`ny_day`', 'status': '`status`', 'sum(intervals)': 'SUM(`intervals`)'}
    return {'widget': {'name': name, 'queries': query('health', fields),
                       'spec': {'version': 3, 'widgetType': 'bar', 'frame': frame('Feed health: 15-minute intervals per day by status'),
                                'encodings': {'x': {'fieldName': 'day_label', 'scale': {'type': 'categorical'},
                                                    'displayName': 'Day (New York)'},
                                              'y': {'fieldName': 'sum(intervals)', 'scale': {'type': 'quantitative'}, 'displayName': 'Intervals'},
                                              'color': {'fieldName': 'status', 'scale': {'type': 'categorical'}, 'displayName': 'Status'}}}},
            'position': {'x': x, 'y': y, 'width': 3, 'height': 5}}


layout = [
    text('title', ['# Citi Bike Team 3: live model comparison'], 0, 0, 6, 1),
    text('intro', ['Six methods score the same stations every 15 minutes (6:30 a.m. – 7:15 p.m. New York) and each sends five alerts per outcome. '
                   'A **shortage caught** is an alert whose station had no bikes (or no open docks) one hour later. '
                   'The model is chosen after December 11 with rules fixed before any live result.'], 0, 1, 6, 2),
    counter('scored', 'scored_intervals', 'Scored intervals', 0, 2),
    counter('days', 'live_days', 'Live days', 1, 2),
    counter('known', 'known_outcomes', 'Settled outcomes', 2, 2),
    counter('complete', 'pct_intervals_complete', 'Intervals complete (%)', 3, 2),
    text('note', ['**Boosting v1** is the approved model and the default. Unknown outcomes are never counted as hits or misses. '
                  'Figures start on December 4, 2026.'], 4, 2, 2, 2),
    bar('totals_bar', 'Shortages caught by method', 'Live feed totals; every method sends the same number of alerts', 0, 4),
    daily_bars('daily_bike', 'daily_bike', 'No bikes left: shortages caught per day', 0, 10),
    daily_bars('daily_dock', 'daily_dock', 'No open docks left: shortages caught per day', 0, 16),
    table('totals_table', 'totals', {'outcome_label': 'Outcome', 'method_label': 'Method', 'true_positives': 'Shortages caught',
                                     'actual_shortages': 'All shortages', 'recall_pct': 'Recall (%)', 'precision_pct': 'Precision (%)',
                                     'unknown_alerts': 'Unknown'}, 'Recall and precision by method', 0, 22, 6, 7),
    table('latest', 'latest_alerts', {'decision_time': 'Decision time', 'outcome_label': 'Outcome', 'method_label': 'Method', 'rank': 'Rank',
                                      'station_name': 'Station', 'current_count': 'Count at decision'}, 'Latest alerts, all six methods', 0, 29, 3, 8),
    health('health', 3, 29),
]
for item in layout[2:]:
    item['position']['y'] += 1  # Make room for the separate introduction box
definition = {'datasets': [{'name': n, 'displayName': n.replace('_', ' ').title(), 'queryLines': [q]} for n, q in DATASETS.items()],
              'pages': [{'name': 'live', 'displayName': 'Live model comparison', 'layout': layout}]}

# COMMAND ----------

## Create or update, then publish
existing = [d for d in w.lakeview.list() if d.display_name == NAME]
# Confirm there is at most one dashboard with this name.
assert len(existing) <= 1
body = dashboards.Dashboard(display_name=NAME, parent_path=FOLDER, warehouse_id=WAREHOUSE, serialized_dashboard=json.dumps(definition))
if existing:
    dash = w.lakeview.update(existing[0].dashboard_id, dashboard=dashboards.Dashboard(
        display_name=NAME, warehouse_id=WAREHOUSE, serialized_dashboard=json.dumps(definition)))
else:
    dash = w.lakeview.create(dashboard=body)
w.lakeview.publish(dash.dashboard_id, embed_credentials=True, warehouse_id=WAREHOUSE)

# COMMAND ----------

## Refresh schedule for the published view (created once; rerunning adds nothing)
schedules = [x for x in w.lakeview.list_schedules(dash.dashboard_id) if x.display_name == SCHEDULE_NAME]
cron = dashboards.CronSchedule(quartz_cron_expression=REFRESH_CRON, timezone_id=REFRESH_TZ)
if not schedules:
    try:  # Newer SDKs take a Schedule object
        created = w.lakeview.create_schedule(dash.dashboard_id, schedule=dashboards.Schedule(
            cron_schedule=cron, display_name=SCHEDULE_NAME, warehouse_id=WAREHOUSE))
    except TypeError:  # Older SDKs take the fields directly
        created = w.lakeview.create_schedule(dash.dashboard_id, cron, display_name=SCHEDULE_NAME)
    schedules = [created]
# Confirm exactly one refresh schedule with the intended timing, and that it is active.
assert len(schedules) == 1
assert schedules[0].cron_schedule.quartz_cron_expression == REFRESH_CRON and schedules[0].cron_schedule.timezone_id == REFRESH_TZ
assert str(getattr(schedules[0].pause_status, 'value', schedules[0].pause_status)) != 'PAUSED'
print('DASHBOARD ' + json.dumps({'name': NAME, 'folder': FOLDER, 'datasets': len(DATASETS), 'widgets': len(layout), 'updated': bool(existing),
                                 'start': START, 'refresh': f'{REFRESH_CRON} {REFRESH_TZ}', 'warehouse': WAREHOUSE_INFO}, default=str))
