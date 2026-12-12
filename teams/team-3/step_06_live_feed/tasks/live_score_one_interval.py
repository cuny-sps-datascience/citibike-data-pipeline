# Databricks notebook source
# MAGIC %md
# MAGIC # Live feed: score one 15-minute interval with six methods
# MAGIC A scheduled job runs this notebook every quarter hour from 06:00 to 20:15 New York time. Each run:
# MAGIC 1. checks the job settings and the job's own billed usage for the New York day (65 DBU cap, daily guard version 3);
# MAGIC 2. records skipped quarter hours inside the daily window as `missed`;
# MAGIC 3. reads station status once from the public Citi Bike feed (cohort stations, plus their neighbors for the nearby inputs);
# MAGIC 4. from 06:30 to 19:15, scores the eligible cohort stations with six methods and saves five alerts per method and outcome;
# MAGIC 5. settles outcomes whose one-hour target has passed, from saved readings only;
# MAGIC 6. writes the dashboard files that are due;
# MAGIC 7. at the first interval of each day (06:00), logs each method's results for the previous New York day to the MLflow live experiment (by then every outcome of that day is settled).
# MAGIC
# MAGIC Based on the tested branch package task (`step_07c_score_one_interval.py`). Changes: a `live` mode (production schema, `pilot/v2/`, no stop time) besides the `test` mode used for development checks; the daily window; the daily usage guard with the same-day ratchet; the four extra methods; and the daily MLflow log.

# COMMAND ----------

# MAGIC %run ./live_shared_inputs

# COMMAND ----------

# MAGIC %run ./live_export

# COMMAND ----------

# MAGIC %run ./live_models

# COMMAND ----------

## Packages, parameters and configuration
import json, time, uuid, hashlib, re  # Summary output, step timings, run ID, fingerprints, label check
from datetime import datetime, timedelta, timezone  # UTC times
from pathlib import Path  # Workspace inputs
from databricks.sdk import WorkspaceClient  # Read this job's settings, runs and schedule
from decimal import Decimal  # Compare DBU amounts without floating-point rounding
from urllib.request import Request, urlopen  # Public feed fetch
import numpy as np, pandas as pd, mlflow  # Arrays, tables, model loading and tracking
from pyspark.sql import functions as F  # Spark column helpers

parameters = ['mode', 'run_label', 'trigger_time', 'stop_after_utc', 'job_id', 'job_run_id']
for name in parameters:
    dbutils.widgets.text(name, '')
P = {name: dbutils.widgets.get(name).strip() for name in parameters}
here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
INPUTS_DIR = '/Workspace' + here.rsplit('/', 2)[0] + '/inputs'
CFG = json.loads(open(f'{INPUTS_DIR}/live_config_v2.json').read())  # Pinned versions, window and methods
HOME = Path('/Workspace/Users') / spark.sql('SELECT current_user() AS u').first().u
PROJECT_INPUTS = HOME / 'Citi Bike Team 3 - Refactor Development 2026-11-23' / 'inputs'  # Cached version 1 models and pilot parameters
# Confirm the mode and its matching label, schema, prefix and job name.
assert P['mode'] in ('live', 'test') and all(re.fullmatch(r'[0-9]+', P[n]) for n in ('job_id', 'job_run_id'))
if P['mode'] == 'live':
    assert P['run_label'] == CFG['live_run_label'] and not P['stop_after_utc']
    S, EXPORT_PREFIX, JOB_NAME, DATA_KIND = CFG['live_schema'], CFG['live_prefix'], CFG['live_job_name'], 'LIVE'
else:
    assert re.fullmatch(r'dev_[a-z0-9_]{1,40}', P['run_label']) and P['stop_after_utc']
    S, EXPORT_PREFIX = 'workspace.citibike_team3_' + P['run_label'], CFG['test_prefix_root'] + P['run_label'] + '/'
    JOB_NAME, DATA_KIND = 'Citi Bike Team 3 - DEV ' + P['run_label'], 'DEVELOPMENT-TEST'
CODE_VERSION = CFG['code_version']
FLAG = {'bike': 'is_renting', 'dock': 'is_returning'}
FINAL_INTERVALS = {'complete', 'late_start', 'missed', 'stopped'}  # Preserve a final interval on replay
FEED = 'https://gbfs.citibikenyc.com/gbfs/en/station_{}.json'  # Public station information and status feeds
TASK_RUN_ID, started = uuid.uuid4().hex, datetime.now(timezone.utc)
utc = lambda s: pd.Timestamp(s).tz_convert('UTC') if pd.Timestamp(s).tzinfo else pd.Timestamp(s, tz='UTC')
trigger = utc(P['trigger_time']) if P['trigger_time'] else pd.Timestamp(started)
interval = trigger.floor(f"{CFG['interval_minutes']}min")
INTERVAL_ID = interval.strftime('%Y-%m-%dT%H:%M:%SZ')
step = pd.Timedelta(minutes=CFG['interval_minutes'])
WINDOW = CFG['daily_window_new_york']
timings = {}


def clock(stamp):
    """New York wall-clock time HH:MM of a UTC timestamp."""
    return utc(stamp).tz_convert('America/New_York').strftime('%H:%M')


in_collect = WINDOW['collect_first'] <= clock(interval) <= WINDOW['collect_last']
in_score = WINDOW['score_first'] <= clock(interval) <= WINDOW['score_last']
if not in_collect:
    # The cron also fires at 20:30 and 20:45; those starts end here without reading data.
    dbutils.notebook.exit(json.dumps({'interval_id': INTERVAL_ID, 'status': 'outside_window', 'scored': False, 'fetches': 0}))

# Verify that the task is attached to the expected job with the expected run limits.
workspace = WorkspaceClient()
job_id = int(P['job_id'])
settings = workspace.jobs.get(job_id).settings
assert settings.name == JOB_NAME and settings.schedule
assert settings.max_concurrent_runs == 1 and settings.queue and settings.queue.enabled is False
assert len(settings.tasks) == 1
task_settings = settings.tasks[0]
assert task_settings.disable_auto_optimization is True  # Serverless auto-optimization can add retries
assert task_settings.max_retries in (None, 0) and task_settings.retry_on_timeout in (None, False)
assert 0 < task_settings.timeout_seconds <= 600
assert task_settings.notebook_task.notebook_path == here
run = workspace.jobs.get_run(int(P['job_run_id']))
assert run.job_id == job_id and run.trigger and run.trigger.value == 'PERIODIC'
stop_after = utc(P['stop_after_utc']) if P['stop_after_utc'] else None


def merge(df, table, keys, update=True, only_pending=False):
    """Write rows by their logical key: insert new keys, update existing ones (only pending rows when `only_pending`)."""
    if df is None or len(df) == 0:
        return 0
    target = spark.table(f'{S}.{table}').schema
    pdf = pd.DataFrame({f.name: df[f.name].to_numpy() if f.name in df else None for f in target})
    kinds = {'int': 'Int64', 'bigint': 'Int64', 'double': 'Float64', 'boolean': 'boolean', 'string': 'string'}
    for f in target:
        kind = f.dataType.simpleString()
        if kind == 'timestamp':
            pdf[f.name] = pd.to_datetime(pdf[f.name], utc=True)
        elif kind in ('int', 'bigint', 'double'):
            pdf[f.name] = pd.to_numeric(pdf[f.name], errors='coerce').astype(kinds[kind])
        else:
            pdf[f.name] = pdf[f.name].astype(kinds[kind])
    spark.createDataFrame(pdf).select([F.col(f.name).cast(f.dataType) for f in target]).createOrReplaceTempView('incoming')
    on = ' AND '.join(f't.{k} = s.{k}' for k in keys)
    when = (f"WHEN MATCHED AND t.status = 'pending' THEN UPDATE SET * " if only_pending else 'WHEN MATCHED THEN UPDATE SET * ') if update else ''
    spark.sql(f'MERGE INTO {S}.{table} t USING incoming s ON {on} {when}WHEN NOT MATCHED THEN INSERT *')
    return len(df)


def record(status, **details):
    """Record this interval's status and timings for this run label."""
    merge(pd.DataFrame([{'run_label': P['run_label'], 'interval_id': INTERVAL_ID, 'status': status, 'task_run_id': TASK_RUN_ID,
                         'job_run_id': P['job_run_id'] or None, 'started_at': started, 'finished_at': datetime.now(timezone.utc),
                         'start_delay_seconds': (pd.Timestamp(started) - interval).total_seconds(), 'fetches': details.pop('fetches', None),
                         'details': json.dumps(details, default=str)}]), 'interval_runs_v2', ['run_label', 'interval_id'])


def pause_and_exit(reason, record_stop=True):
    """Pause this job's trigger and record why."""
    from databricks.sdk.service import jobs
    current = workspace.jobs.get(job_id).settings
    assert current.name == JOB_NAME and current.schedule
    schedule = current.schedule
    if schedule.pause_status != jobs.PauseStatus.PAUSED:
        workspace.jobs.update(job_id=job_id, new_settings=jobs.JobSettings(schedule=jobs.CronSchedule(
            quartz_cron_expression=schedule.quartz_cron_expression, timezone_id=schedule.timezone_id,
            pause_status=jobs.PauseStatus.PAUSED)))
    details = {'reason': reason, 'paused_own_schedule': True}
    if record_stop:
        record('stopped', **details)
    dbutils.notebook.exit(json.dumps({'status': 'stopped', **details}))


## Daily usage guard (copied unchanged from tasks/P4v2_Interval_Task_v3.py, which has 15 local tests)
DAILY_EXPECTED_DBU = Decimal('0.6015')  # Settled rehearsal average per start: 10.2255 DBU / 17 starts
BILLING_SETTLE_MS = 24 * 60 * 60 * 1000  # Billing for a run counts as complete 24 hours after it ends
NEW_YORK = 'America/New_York'  # Daily caps follow the New York calendar day


def new_york_day_bounds_ms(start_ms):
    """Return a run's New York start date and that day's half-open UTC bounds in epoch milliseconds."""
    from zoneinfo import ZoneInfo
    zone = ZoneInfo(NEW_YORK)
    day = datetime.fromtimestamp(start_ms / 1000, timezone.utc).astimezone(zone).date()
    lower = datetime.combine(day, datetime.min.time(), zone)
    upper = datetime.combine(day + timedelta(days=1), datetime.min.time(), zone)
    return day.isoformat(), int(lower.timestamp() * 1000), int(upper.timestamp() * 1000)


def project_day_dbu(day_runs, billed, unattributed, current_run_id, observed_ms, cap, reserve, expected):
    """Project one New York day's DBU and decide whether the current run may work.

    `day_runs` maps each run ID started that day (including the current run) to (start_ms, end_ms or 0).
    `billed` maps run IDs to signed net DBU. `unattributed` is that day's job billing with no run ID.
    """
    # Confirm the limits are usable before projecting.
    if not all(value.is_finite() and value > 0 for value in (cap, reserve, expected)):
        raise ValueError('Cap, reserve and expected charge must be positive, finite DBU amounts.')
    if reserve < expected:
        raise ValueError('The current run reserve must cover the expected charge.')
    if current_run_id not in day_runs:
        raise ValueError('The current run must belong to its own day.')
    zero = Decimal(0)
    # Same-day ratchet: raise the floor to the largest charge already billed to a finished run started today.
    floor = max([expected] + [billed.get(run_id, zero) for run_id, (_, end_ms) in day_runs.items()
                              if run_id != current_run_id and end_ms])
    reserve = max(reserve, floor)
    billed_total, pending, held = max(zero, unattributed), zero, zero
    for run_id, (start_ms, end_ms) in day_runs.items():
        amount = max(zero, billed.get(run_id, zero))  # Net of retractions, floored at zero
        billed_total += amount
        if run_id == current_run_id:
            held = max(zero, reserve - amount)
        elif not end_ms or observed_ms - end_ms < BILLING_SETTLE_MS or amount == zero:
            pending += max(zero, floor - amount)  # Top up an unsettled or unbilled run to the day's floor
    projected = billed_total + pending + held
    return {'runs_today': len(day_runs), 'floor_dbu': floor, 'billed_dbu': billed_total, 'pending_dbu': pending,
            'reserved_dbu': held, 'projected_dbu': projected, 'cap_dbu': cap, 'admit': projected <= cap}


def check_daily_usage_budget(workspace, spark_session, job_id, current_run_id, observed_at, cap, reserve, expected):
    """Read this job's runs and billing for the current run's New York start day, and project that day's DBU."""
    current = workspace.jobs.get_run(current_run_id)
    # Confirm the scheduler reported when this run started.
    if not current.start_time:
        raise ValueError('The current run has no start time.')
    day, lower, upper = new_york_day_bounds_ms(current.start_time)
    runs = {str(r.run_id): (r.start_time, r.end_time or 0)
            for r in workspace.jobs.list_runs(job_id=job_id, start_time_from=lower, start_time_to=upper - 1)
            if r.start_time and lower <= r.start_time < upper}  # All pages: failed, cancelled and manual starts too
    runs[str(current_run_id)] = (current.start_time, 0)
    rows = spark_session.sql("""
        SELECT usage_metadata.job_run_id AS run_id, SUM(usage_quantity) AS dbu
        FROM system.billing.usage
        WHERE workspace_id = :workspace_id AND usage_metadata.job_id = :job_id AND usage_unit = 'DBU'
          AND (usage_metadata.job_run_id IS NOT NULL
               OR (usage_start_time >= CAST(:lower AS TIMESTAMP) AND usage_start_time < CAST(:upper AS TIMESTAMP)))
        GROUP BY usage_metadata.job_run_id
        """, args={'workspace_id': str(workspace.get_workspace_id()), 'job_id': str(job_id),
                   'lower': datetime.fromtimestamp(lower / 1000, timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),
                   'upper': datetime.fromtimestamp(upper / 1000, timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}).collect()
    billed = {str(row.run_id): Decimal(row.dbu) for row in rows if row.run_id}  # Billing selected by run ID, whatever its date
    unattributed = sum((Decimal(row.dbu) for row in rows if not row.run_id), Decimal(0))
    observed_ms = int(observed_at.timestamp() * 1000)
    return {'new_york_day': day, **project_day_dbu(runs, billed, unattributed, str(current_run_id),
                                                   observed_ms, cap, reserve, expected)}


def collection_and_scoring(prior, late, saved, has_later_interval):
    """Return whether to fetch and score without changing final intervals or filling old gaps."""
    if prior in FINAL_INTERVALS or (prior == 'started' and late):
        return False, False
    if not saved and has_later_interval:
        return False, False
    return not saved, not late


def window_gaps(last, current):
    """Quarter hours strictly between two recorded intervals that fall inside the daily collection window."""
    slots = pd.date_range(last + step, current - step, freq=step)
    return [s for s in slots if WINDOW['collect_first'] <= clock(s) <= WINDOW['collect_last']]

# COMMAND ----------

## Stop rules, earlier interval status, and missed intervals
runs = spark.sql(f"SELECT interval_id, status FROM {S}.interval_runs_v2 WHERE run_label = '{P['run_label']}'").toPandas()
last3 = runs[runs.interval_id < INTERVAL_ID].sort_values('interval_id').status.tail(3).tolist()
prior = runs.loc[runs.interval_id == INTERVAL_ID, 'status']
prior = prior.iloc[0] if len(prior) else None
if stop_after is not None and interval >= stop_after:
    pause_and_exit('stop time passed', record_stop=prior not in FINAL_INTERVALS)
try:
    budget = check_daily_usage_budget(workspace, spark, job_id, int(P['job_run_id']), datetime.now(timezone.utc),
                                      Decimal(CFG['daily_cap_dbu']), Decimal(CFG['daily_reserve_dbu']), DAILY_EXPECTED_DBU)
except Exception as error:
    print('USAGE_CHECK_FAILED', type(error).__name__)
    pause_and_exit('usage could not be verified', record_stop=prior is None)
print('USAGE_CHECK', json.dumps(budget, default=str))
if not budget['admit']:
    # Skip this interval without pausing: the next New York day is checked against a fresh cap.
    if prior is None:
        record('missed', reason='daily DBU budget would be exceeded', budget=budget)
    dbutils.notebook.exit(json.dumps({'prior_status': prior, 'status': 'budget_skip', 'scored': False,
                                      'fetches': 0, 'budget': budget}, default=str))
if len(last3) == 3 and all(s in ('started', 'late_start') for s in last3):
    pause_and_exit('three consecutive failed or late runs', record_stop=prior not in FINAL_INTERVALS)
if prior in ('missed', 'stopped'):
    dbutils.notebook.exit(json.dumps({'prior_status': prior, 'status': prior, 'scored': False, 'fetches': 0}))
if len(runs):
    gaps = window_gaps(utc(runs.interval_id.max()), interval)
    merge(pd.DataFrame({'run_label': P['run_label'], 'interval_id': [g.strftime('%Y-%m-%dT%H:%M:%SZ') for g in gaps], 'status': 'missed'}),
          'interval_runs_v2', ['run_label', 'interval_id'], update=False)
late = (pd.Timestamp(started) - interval).total_seconds() > float(CFG['late_start_seconds'])
saved_here = spark.table(f'{S}.readings_v2').where(
    (F.col('interval_id') == INTERVAL_ID) & (F.col('run_label') == P['run_label'])).agg(F.max('available_at')).first()[0]
has_later_interval = bool((runs.interval_id > INTERVAL_ID).any())
collect_now, on_time = collection_and_scoring(prior, late, saved_here is not None, has_later_interval)
if prior is None and not collect_now and saved_here is None:
    record('missed')
    dbutils.notebook.exit(json.dumps({'prior_status': None, 'status': 'missed', 'scored': False, 'fetches': 0}))
active = prior is None or (prior == 'started' and on_time)
score_now = on_time and in_score
collect_now = collect_now and active
if prior == 'started' and score_now:
    # A partial earlier attempt: remove its scores, selections and still-pending outcomes so they can be rebuilt once.
    for table, extra in [('scores_v2', ''), ('method_scores_v1', ''), ('selections_v2', ''), ('outcomes_v2', " AND status = 'pending'")]:
        spark.sql(f"DELETE FROM {S}.{table} WHERE interval_id = :slot AND run_label = :label{extra}",
                  args={'slot': INTERVAL_ID, 'label': P['run_label']})
if active:
    record('started')

# COMMAND ----------

## Collect one station-status poll (cohort stations and their neighbors)
t0 = time.time()


def fetch(kind):
    """Read one public feed (`information` or `status`) as JSON."""
    with urlopen(Request(FEED.format(kind), headers={'User-Agent': 'DATA622-Team3-Pilot/2.0'}), timeout=20) as r:
        return json.loads(r.read())


rows, neighbor_rows = [], []
cohort = {r.station_id for r in spark.table(CFG['cohort_table']).collect()}
# Confirm these are the approved 100 cohort stations before collecting.
assert hashlib.sha256('\n'.join(sorted(cohort)).encode()).hexdigest() == CFG['cohort_sha256']
info = pd.DataFrame(fetch('information')['data']['stations'])[['station_id', 'lat', 'lon', 'capacity']]
info = info.astype({'lat': float, 'lon': float})
pairs = neighbor_pairs(info[info.station_id.isin(cohort)][['station_id', 'lat', 'lon']], info[['station_id', 'lat', 'lon']])
neighbors = set(pairs.station_id_n)
if collect_now:
    capacity = dict(zip(info.station_id, info.capacity))
    fetched_at = datetime.now(timezone.utc)
    status = fetch('status')
    available_at = datetime.now(timezone.utc)
    for s in status['data']['stations']:
        sid = s.get('station_id')
        if sid in cohort:
            rows.append({'interval_id': INTERVAL_ID, 'fetched_at': fetched_at, 'station_id': sid, 'fetch_index': 0,
                         'available_at': available_at, 'station_reported_at': pd.to_datetime(s.get('last_reported'), unit='s', utc=True),
                         'status_last_updated': pd.to_datetime(status['last_updated'], unit='s', utc=True),
                         'num_bikes_available': s.get('num_bikes_available'), 'num_docks_available': s.get('num_docks_available'),
                         'capacity': capacity.get(sid), 'is_installed': bool(s.get('is_installed')),
                         'is_renting': bool(s.get('is_renting')), 'is_returning': bool(s.get('is_returning')),
                         'run_label': P['run_label'], 'task_run_id': TASK_RUN_ID, 'written_at': available_at})
        if sid in neighbors:
            neighbor_rows.append({'interval_id': INTERVAL_ID, 'fetched_at': fetched_at, 'station_id': sid,
                                  'num_bikes_available': s.get('num_bikes_available'), 'num_docks_available': s.get('num_docks_available'),
                                  'run_label': P['run_label']})
merge(pd.DataFrame(rows), 'readings_v2', ['interval_id', 'fetched_at', 'station_id'])
merge(pd.DataFrame(neighbor_rows), 'neighbor_readings_v1', ['interval_id', 'station_id'], update=False)
fetches = int(bool(rows))
decision_at = utc(rows[-1]['available_at'] if rows else saved_here if saved_here is not None else started)
settle_at = max(decision_at, utc(started))
timings['collect_seconds'] = round(time.time() - t0, 1)
if late and active:
    record('late_start', fetches=fetches, reason='late start')

# COMMAND ----------

## Usable readings and two-interval warm-up (unchanged from the package task)
def usable(df):
    """Add the development usable-snapshot flags: fresh report, positive capacity, valid counts, installed, in service."""
    age = (df.fetched_at - df.station_reported_at).dt.total_seconds()
    base = (age.between(0, CFG['report_age_limit_seconds']) & (df.capacity > 0) & (df.num_bikes_available >= 0)
            & (df.num_docks_available >= 0) & df.is_installed).fillna(False).astype(bool)
    return df.assign(bike_ok=base & df.is_renting, dock_ok=base & df.is_returning, both_ok=base & df.is_renting & df.is_returning)


def selected(df):
    """Use the first reading of each interval."""
    first_fetch = df.fetched_at == df.groupby('interval_id').fetched_at.transform('min')
    return df.loc[first_fetch].assign(variant='single').reset_index(drop=True)


lookback = (interval - 2 * step).strftime('%Y-%m-%dT%H:%M:%SZ')
recent = usable(spark.table(f'{S}.readings_v2').where(F.col('interval_id') >= lookback)
                .where(F.col('run_label') == P['run_label'])
                .where(F.col('fetched_at') <= F.lit(decision_at.to_pydatetime())).toPandas()
                .astype({'is_installed': bool, 'is_renting': bool, 'is_returning': bool}))
for c in ['fetched_at', 'station_reported_at']:
    recent[c] = pd.to_datetime(recent[c], utc=True)
picks = selected(recent)
now = picks[picks.interval_id == INTERVAL_ID].copy()
for k, minutes in [(1, 15), (2, 30)]:
    earlier = picks[picks.interval_id == (interval - k * step).strftime('%Y-%m-%dT%H:%M:%SZ')][['variant', 'station_id', 'fetched_at', 'both_ok']]
    now = now.merge(earlier.rename(columns={'fetched_at': f'at_{k}', 'both_ok': f'ok_{k}'}), on=['variant', 'station_id'], how='left')
    gap = (now.fetched_at - now[f'at_{k}']).dt.total_seconds() - minutes * 60
    now[f'warm_{k}'] = now[f'ok_{k}'].fillna(False).astype(bool) & gap.abs().le(CFG['warmup_tolerance_seconds'])
now['warm'] = now.warm_1 & now.warm_2

# COMMAND ----------

## Load the six methods' inputs and models
def load_methods():
    """Load and check every model and input file; return (models, logistic parameters, July rates, enabled methods)."""
    models = {}
    for outcome in COUNT:
        cached = CFG['model_cache'][outcome]
        folder = PROJECT_INPUTS / cached['path']
        # Confirm the cached file is the approved version 1 before scoring.
        assert cached['version'] == '1' and hashlib.sha256((folder / 'model.pkl').read_bytes()).hexdigest() == cached['model_pkl_sha256']
        models[('histogram_gradient_boosting', outcome)] = mlflow.sklearn.load_model(str(folder))
    enabled = ['low_count_rule', 'logistic_regression', 'histogram_gradient_boosting', 'birth_death']
    for method in ('hgb_july_trips', 'hgb_nearby_stations'):
        ids = CFG['mlflow_models'][method]
        if ids['bike'] and ids['dock']:
            for outcome in COUNT:
                models[(method, outcome)] = mlflow.sklearn.load_model(f"models:/{ids[outcome]}")
            enabled.append(method)
    for key, model in models.items():
        # Confirm column 1 of predict_proba is the shortage probability and the inputs match the method.
        assert list(model.classes_) == [0, 1], key
        assert list(model.feature_names_in_) == FEATURES[key[0]], key
    params = json.loads((PROJECT_INPUTS / CFG['logistic_parameters']['path']).read_text())
    # Confirm the stored pilot parameters are the version used in the development comparison.
    assert params['version'] == CFG['logistic_parameters']['version']
    found = []
    for path in sorted(HOME.glob(CFG['july_profiles']['glob'])):
        audit = json.loads(path.with_name('manifest.json').read_text())
        if all(audit.get(k) == CFG['july_profiles'][k] for k in ('nyc_archive_sha256', 'jc_archive_sha256')):
            found.append(path)
    # Confirm exactly one approved July profile bundle.
    assert len(found) == 1, 'Identify the saved July profile bundle'
    rates = pd.read_parquet(found[0])[['station_id', 'trip_dow', 'trip_hour'] + TRIP_COLS]
    return models, params, rates, enabled

# COMMAND ----------

## Risk Scores and five alerts per method
t0 = time.time()
versions, enabled = {}, []
scores = pd.DataFrame()
if score_now and len(now):
    models, logistic_params, rates, enabled = load_methods()
    versions = {'histogram_gradient_boosting': '1', 'logistic_regression': logistic_params['version'],
                **{m: CFG['mlflow_models'][m] for m in ('hgb_july_trips', 'hgb_nearby_stations') if m in enabled}}
    acs = load_acs_from_s3(s3_client(), CFG)
    X = add_station_time(now.merge(acs[['station_id'] + ACS_COLS], on='station_id', how='left', validate='many_to_one'))
    X = X.merge(rates, on=['station_id', 'trip_dow', 'trip_hour'], how='left', validate='many_to_one')
    hist = spark.table(f'{S}.neighbor_readings_v1').where(F.col('run_label') == P['run_label']).where(
        F.col('fetched_at') >= F.lit((decision_at - pd.Timedelta(minutes=75)).to_pydatetime())).toPandas()
    X = X.merge(nearby_inputs(pairs, hist, decision_at), on='station_id', how='left', validate='many_to_one')
    X['target_at'] = X.fetched_at + pd.Timedelta(minutes=CFG['horizon_minutes'])
    score_rows, method_rows, picks_out, pending = [], [], [], []
    for outcome, count in COUNT.items():
        eligible = X.both_ok & X.warm & (X[count] > 0)
        by_method = score_methods(X, outcome, eligible, models, logistic_params, enabled)
        frame = X.assign(outcome=outcome, eligible=eligible, risk_score=by_method['histogram_gradient_boosting'],
                         current_count=X[count], usable_now=X.both_ok,
                         ineligible_reason=np.select([~X.both_ok, ~X.warm, ~(X[count] > 0)], ['not usable now', 'no warm-up', 'already at zero'], ''),
                         reading_fetched_at=X.fetched_at, decision_at=decision_at, model_name=CFG['models'][outcome],
                         model_version='1', acs_table=acs_source(CFG), acs_version=CFG['acs_version'], acs_sha256=CFG['acs_sha256'],
                         cohort_sha256=CFG['cohort_sha256'], code_version=CODE_VERSION, run_label=P['run_label'],
                         scored_at=datetime.now(timezone.utc))
        score_rows.append(frame)
        for method in enabled:
            scored = frame.assign(method=method, risk_score=by_method[method])
            if method not in ('histogram_gradient_boosting', 'low_count_rule'):
                method_rows.append(scored.loc[scored.eligible, ['interval_id', 'station_id', 'outcome', 'method', 'risk_score', 'run_label']]
                                   .assign(model_version=json.dumps(versions.get(method, ''))))
            top = top_five(scored, 'risk_score')
            picks_out.append(top.assign(selected_at=datetime.now(timezone.utc),
                                        risk_score=top.risk_score if method != 'low_count_rule' else np.nan,
                                        model_version=json.dumps(versions.get(method, '')) if method != 'low_count_rule' else None))
        pending.append(frame[frame.eligible].assign(status='pending', evaluated_at=datetime.now(timezone.utc)))
    scores = pd.concat(score_rows, ignore_index=True).assign(bike_model_version='1', dock_model_version='1')
    merge(scores, 'scores_v2', ['interval_id', 'variant', 'station_id', 'outcome'])
    if method_rows:
        merge(pd.concat(method_rows, ignore_index=True), 'method_scores_v1', ['interval_id', 'station_id', 'outcome', 'method'])
    merge(pd.concat(picks_out, ignore_index=True), 'selections_v2', ['interval_id', 'variant', 'outcome', 'method', 'station_id'])
    merge(pd.concat(pending, ignore_index=True), 'outcomes_v2', ['interval_id', 'variant', 'station_id', 'outcome'], update=False)
timings['score_seconds'] = round(time.time() - t0, 1)

# COMMAND ----------

## Settle outcomes that are now due, from saved readings only (unchanged from the package task)
t0 = time.time()
tol = pd.Timedelta(seconds=CFG['match_tolerance_seconds'])
due = (spark.table(f'{S}.outcomes_v2').where((F.col('status') == 'pending') & (F.col('run_label') == P['run_label']))
       .where(F.col('variant') == 'single')
       .where(F.col('target_at') <= F.lit((settle_at - tol).to_pydatetime()))
       .select('interval_id', 'variant', 'station_id', 'outcome', 'target_at').toPandas())
settled = pd.DataFrame()
if len(due):
    due['target_at'] = pd.to_datetime(due.target_at, utc=True)
    window = spark.table(f'{S}.readings_v2').where(F.col('fetched_at') >= F.lit((due.target_at.min() - tol - pd.Timedelta(minutes=5)).to_pydatetime()))
    saved = usable(window.where(F.col('run_label') == P['run_label']).where(F.col('fetched_at') <= F.lit(settle_at.to_pydatetime())).toPandas()
                   .astype({'is_installed': bool, 'is_renting': bool, 'is_returning': bool}))
    for c in ['fetched_at', 'station_reported_at']:
        saved[c] = pd.to_datetime(saved[c], utc=True)
    chosen = selected(saved).drop(columns='variant').sort_values('fetched_at')
    matched = pd.merge_asof(due.sort_values('target_at'), chosen, by='station_id', left_on='target_at',
                            right_on='fetched_at', direction='nearest', tolerance=tol, suffixes=('', '_m'))
    ok = np.where(matched.outcome == 'bike', matched.bike_ok, matched.dock_ok).astype(bool) & matched.fetched_at.notna()
    count = np.where(matched.outcome == 'bike', matched.num_bikes_available, matched.num_docks_available)
    settled = matched.assign(status=np.where(ok, 'known', 'unknown'), label=np.where(ok, (count == 0).astype(float), np.nan),
                             matched_fetched_at=matched.fetched_at, matched_count=count, run_label=P['run_label'],
                             evaluated_at=datetime.now(timezone.utc))
    merge(settled, 'outcomes_v2', ['interval_id', 'variant', 'station_id', 'outcome'], only_pending=True)
timings['settle_seconds'] = round(time.time() - t0, 1)

# COMMAND ----------

## Check the changed intervals for duplicate keys
touched_outcomes = sorted({INTERVAL_ID, *settled.get('interval_id', [])})
assert all(re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z', slot) for slot in touched_outcomes)
outcome_slots = ', '.join(f"'{slot}'" for slot in touched_outcomes)
dups = spark.sql(f"""SELECT
  (SELECT COUNT(*) - COUNT(DISTINCT fetched_at, station_id) FROM {S}.readings_v2 WHERE interval_id = :slot) +
  (SELECT COUNT(*) - COUNT(DISTINCT variant, station_id, outcome) FROM {S}.scores_v2 WHERE interval_id = :slot) +
  (SELECT COUNT(*) - COUNT(DISTINCT station_id, outcome, method) FROM {S}.method_scores_v1 WHERE interval_id = :slot) +
  (SELECT COUNT(*) - COUNT(DISTINCT variant, outcome, method, station_id) FROM {S}.selections_v2 WHERE interval_id = :slot) +
  (SELECT COUNT(*) - COUNT(DISTINCT interval_id, variant, station_id, outcome) FROM {S}.outcomes_v2
   WHERE interval_id IN ({outcome_slots})) AS d""", args={'slot': INTERVAL_ID}).first().d
summary = {'interval_id': INTERVAL_ID, 'mode': P['mode'], 'prior_status': prior, 'late': late, 'scored': bool(score_now and len(now)),
           'methods': enabled, 'versions': versions,
           'eligible': {o: int(scores[scores.outcome == o].eligible.sum()) for o in COUNT} if len(scores) else {},
           'settled': len(settled), 'known': int((settled.get('status') == 'known').sum()) if len(settled) else 0,
           'duplicate_keys': int(dups), 'timings': timings, 'fetches': fetches, 'budget': budget}
if not late and active:
    record('complete', **summary)
if dups:
    pause_and_exit('duplicate keys found', record_stop=prior not in FINAL_INTERVALS)

# COMMAND ----------

## Publish due dashboard files
export_started = pd.Timestamp.now(tz='UTC')
publication = export(S, CFG, EXPORT_PREFIX, P['run_label'], 'single', export_started, data_kind=DATA_KIND)
summary['publication'] = {'write_count': len(publication['written']), 'changed_existing_count': len(publication['differs']),
                          'export_seconds': (pd.Timestamp.now(tz='UTC') - export_started).total_seconds()}
assert not publication['differs'], 'A concurrent publication differs from the prepared file.'

# COMMAND ----------

## At the first interval of the day, log each method's results for the previous day to MLflow
def daily_method_results(S, run_label, day):
    """Per method and outcome for one New York day: true positives, actual shortages, known and unknown alerts, from settled outcomes."""
    _, slots = ny_day_slots(day, WINDOW)
    keys = ','.join(f"'{s}'" for s in slots)
    sel = spark.sql(f"SELECT interval_id, outcome, method, station_id FROM {S}.selections_v2 WHERE run_label = '{run_label}' AND interval_id IN ({keys})").toPandas()
    oc = spark.sql(f"SELECT interval_id, outcome, station_id, status, label FROM {S}.outcomes_v2 WHERE run_label = '{run_label}' AND interval_id IN ({keys})").toPandas()
    known = oc[oc.status == 'known']
    rows = []
    for (method, outcome), group in sel.groupby(['method', 'outcome']):
        joined = group.merge(oc, on=['interval_id', 'outcome', 'station_id'], how='left')
        tp = int((joined.label == 1).sum())
        actual = int((known[known.outcome == outcome].label == 1).sum())
        alerts_known = int((joined.status == 'known').sum())
        rows.append({'method': method, 'outcome': outcome, 'true_positives': tp, 'actual_shortages': actual, 'known_alerts': alerts_known,
                     'unknown_alerts': int((joined.status != 'known').sum()), 'pending_outcomes': int((oc.status == 'pending').sum()),
                     'recall': tp / actual if actual else None, 'precision': tp / alerts_known if alerts_known else None})
    return rows


EXPERIMENT_PATH = str(HOME / 'Citi Bike Team 3 - Refactor Development 2026-11-23' / CFG['live_experiment'])
log_day = None
if active and clock(interval) == WINDOW['collect_first']:
    log_day = (utc(INTERVAL_ID).tz_convert('America/New_York') - pd.Timedelta(days=1)).strftime('%Y%m%d')  # Live: the previous day
elif active and stop_after is not None and interval + step == stop_after:
    log_day = ny_day(INTERVAL_ID)  # Test: the test day, at its last interval, so the logging step is exercised
if log_day:
    mlflow.set_experiment(EXPERIMENT_PATH)
    done = mlflow.search_runs(experiment_names=[EXPERIMENT_PATH],
                              filter_string=f"tags.new_york_day = '{log_day}' AND tags.run_label = '{P['run_label']}'")
    log_day = None if len(done) else log_day  # Log each day once
if log_day:
    day = log_day
    results = daily_method_results(S, P['run_label'], day)
    for r in results:
        with mlflow.start_run(run_name=f"{day} {r['outcome']} {r['method']}"):
            mlflow.set_tags({'project': 'citibike-team3', 'mode': P['mode'], 'run_label': P['run_label'], 'new_york_day': day,
                             'method': r['method'], 'outcome': r['outcome'], 'code_version': CODE_VERSION,
                             'model_version': json.dumps(versions.get(r['method'], ''))})
            mlflow.log_metrics({k: float(v) for k, v in r.items() if k not in ('method', 'outcome') and v is not None})
    summary['mlflow_daily_runs'] = len(results)

print('TASK_SUMMARY', json.dumps(summary, default=str))
dbutils.notebook.exit(json.dumps(summary, default=str))
