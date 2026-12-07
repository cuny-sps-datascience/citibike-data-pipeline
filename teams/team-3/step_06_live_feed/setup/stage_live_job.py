# Databricks notebook source
# MAGIC %md
# MAGIC # Stage the live feed job (or a development test of it)
# MAGIC Creates the run's schema and seven empty tables once, then creates the 15-minute job with its trigger **paused** and reads every
# MAGIC setting back. With `resume_trigger = yes` (used only at the approved cutover) it unpauses the trigger after the read-back passes.
# MAGIC
# MAGIC | Mode | Run label | Schema | Trigger | Stop |
# MAGIC |---|---|---|---|---|
# MAGIC | `live` | `live_v1` | `workspace.citibike_team3_live` | every 15 minutes, 06:00–20:45 New York (the task skips starts after 20:15) | none |
# MAGIC | `test` | `dev_...` | `workspace.citibike_team3_<label>` | the cron given (UTC) | `stop_after_utc` |
# MAGIC
# MAGIC Existing jobs, including the old pilot, are only inspected here; pausing the old pilot is a separate, recorded step.

# COMMAND ----------

## Settings
import json, re  # Printed summary, label check
from pathlib import Path  # Workspace files

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

for name, default in [('mode', 'test'), ('run_label', ''), ('test_cron_utc', ''), ('stop_after_utc', '')]:
    dbutils.widgets.text(name, default)
dbutils.widgets.dropdown('stage_job', 'no', ['no', 'yes'])
dbutils.widgets.dropdown('resume_trigger', 'no', ['no', 'yes'])
W = {name: dbutils.widgets.get(name).strip() for name in ('mode', 'run_label', 'test_cron_utc', 'stop_after_utc', 'stage_job', 'resume_trigger')}
# Confirm intent before creating anything.
assert W['stage_job'] == 'yes', 'Enable only after Robert approves this run.'
here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
root = here.rsplit('/', 2)[0]  # .../Team3_Live_Feed_2026-12-03
task_path = f'{root}/tasks/live_score_one_interval'
CFG = json.loads((Path('/Workspace' + root) / 'inputs' / 'live_config_v2.json').read_text())
workspace = WorkspaceClient()
# Confirm the four task notebooks were imported where the task's `%run` lines expect them.
for name in ('live_shared_inputs', 'live_models', 'live_export', 'live_score_one_interval'):
    assert workspace.workspace.get_status(f'{root}/tasks/{name}').object_type.value == 'NOTEBOOK', name

## Mode, label, schema, schedule and task parameters
if W['mode'] == 'live':
    # Confirm the live run has the configured label and no stop time.
    assert W['run_label'] == CFG['live_run_label'] and not W['stop_after_utc'] and not W['test_cron_utc']
    SCHEMA, name = CFG['live_schema'], CFG['live_job_name']
    cron, zone = '0 0/15 6-20 * * ?', 'America/New_York'
else:
    # Confirm a development label, a test cron and a stop time; a test never resumes as live.
    assert W['mode'] == 'test' and re.fullmatch(r'dev_[a-z0-9_]{1,40}', W['run_label']) and W['stop_after_utc'] and W['test_cron_utc']
    SCHEMA, name = 'workspace.citibike_team3_' + W['run_label'], 'Citi Bike Team 3 - DEV ' + W['run_label']
    cron, zone = W['test_cron_utc'], 'UTC'
parameters = {'mode': W['mode'], 'run_label': W['run_label'], 'stop_after_utc': W['stop_after_utc'],
              'trigger_time': '{{job.trigger.time.iso_datetime}}', 'job_id': '{{job.id}}', 'job_run_id': '{{job.run_id}}'}

# COMMAND ----------

## Create the schema and seven empty tables once
TABLES = ['readings_v2', 'interval_runs_v2', 'scores_v2', 'selections_v2', 'outcomes_v2', 'method_scores_v1', 'neighbor_readings_v1']
setup = (Path('/Workspace' + here).parent / 'live_create_tables.sql').read_text().replace('workspace.citibike_team3_example_label', SCHEMA)
statements = [part.strip() for part in '\n'.join(line for line in setup.splitlines() if not line.startswith('--')).split(';') if part.strip()]
assert len(statements) == 1 + len(TABLES)  # One schema and seven tables
created = not spark.catalog.databaseExists(SCHEMA)
if created:
    for statement in statements:
        spark.sql(statement)
# Confirm all seven tables exist; a new schema's tables start empty.
for table in TABLES:
    rows = spark.table(f'{SCHEMA}.{table}').count()
    assert not created or rows == 0, f'{table} is not empty'

# COMMAND ----------

## Create the job with its trigger paused (or find the one already created)
matches = [job for job in workspace.jobs.list(name=name) if job.settings.name == name]
assert len(matches) <= 1
job_id = matches[0].job_id if matches else workspace.jobs.create(
    name=name, max_concurrent_runs=1, queue=jobs.QueueSettings(enabled=False),
    performance_target=jobs.PerformanceTarget.PERFORMANCE_OPTIMIZED, timeout_seconds=600,
    schedule=jobs.CronSchedule(quartz_cron_expression=cron, timezone_id=zone, pause_status=jobs.PauseStatus.PAUSED),
    tasks=[jobs.Task(task_key='interval_task', max_retries=0, retry_on_timeout=False, disable_auto_optimization=True,
                     timeout_seconds=600, notebook_task=jobs.NotebookTask(notebook_path=task_path, base_parameters=parameters))],
).job_id

## Read the saved settings back before the trigger is enabled
settings = workspace.jobs.get(job_id).settings
# Confirm the run limits, schedule and task settings the interval task itself checks.
assert settings.name == name and settings.max_concurrent_runs == 1 and settings.queue.enabled is False
assert settings.performance_target.value == 'PERFORMANCE_OPTIMIZED' and settings.timeout_seconds == 600
assert settings.schedule.quartz_cron_expression == cron and settings.schedule.timezone_id == zone and len(settings.tasks) == 1
task = settings.tasks[0]
assert task.disable_auto_optimization is True and task.max_retries in (None, 0)
assert task.retry_on_timeout in (None, False) and task.timeout_seconds == 600
assert task.notebook_task.notebook_path == task_path and task.notebook_task.base_parameters == parameters

## Unpause the trigger only when asked (the approved cutover or test start)
if W['resume_trigger'] == 'yes':
    schedule = jobs.CronSchedule(quartz_cron_expression=cron, timezone_id=zone, pause_status=jobs.PauseStatus.UNPAUSED)
    workspace.jobs.update(job_id, new_settings=jobs.JobSettings(schedule=schedule))
state = workspace.jobs.get(job_id).settings.schedule.pause_status.value
# Confirm the trigger state is the one requested.
assert state == ('UNPAUSED' if W['resume_trigger'] == 'yes' else 'PAUSED'), state
staged = json.dumps({'job_id': job_id, 'mode': W['mode'], 'schema': SCHEMA, 'tables_created': created, 'cron': cron, 'zone': zone,
                     'trigger': state})
print('LIVE_JOB_STAGED ' + staged)
dbutils.notebook.exit(staged)
