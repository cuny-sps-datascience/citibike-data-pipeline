# Databricks notebook source
# MAGIC %md
# MAGIC # Citi Bike Team 3: final project
# MAGIC Predicting which Citi Bike stations will run out of bikes, or of open docks, one hour ahead. Six methods run side by side in a
# MAGIC live feed every 15 minutes (6:00 a.m. – 8:15 p.m. New York), and the best one is chosen from live results with rules fixed in
# MAGIC advance.
# MAGIC
# MAGIC | Question | Where to look |
# MAGIC |---|---|
# MAGIC | Is it running? | The live job (link below): one run every 15 minutes |
# MAGIC | Where are the models? | The registered models in `workspace.citibike_team3_final`: six models, alias `live` |
# MAGIC | How are results tracked? | The MLflow experiment: one run per method, outcome and day (filter `run_label = live_v1`) |
# MAGIC | Which model is best, and why? | `01_Final_Results` (the whole story), which runs `step_06_live_feed/analysis/live_model_selection` (the rules applied) |
# MAGIC | Show me the results | The dashboard *Citi Bike Team 3 - Live Model Comparison* |
# MAGIC
# MAGIC `setup/` holds the two notebooks that registered the models and built the dashboard. The development notebooks and evidence stay
# MAGIC in *Citi Bike Team 3 - Refactor Development 2026-11-23*.

# COMMAND ----------

## Links (found by name, so no ID is stored in this notebook)
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
HOST, ME = w.config.host.rstrip('/'), spark.sql('SELECT current_user() AS u').first().u
job = next(j for j in w.jobs.list(name='Citi Bike Team 3 - Live 15-minute feed') if j.settings.name == 'Citi Bike Team 3 - Live 15-minute feed')
experiment = w.experiments.get_by_name(f'/Users/{ME}/Citi Bike Team 3 - Refactor Development 2026-11-23/citibike_team3_live').experiment
dashboard = next((d for d in w.lakeview.list() if d.display_name == 'Citi Bike Team 3 - Live Model Comparison'), None)
links = [('Live job', f'{HOST}/jobs/{job.job_id}'), ('MLflow experiment', f'{HOST}/ml/experiments/{experiment.experiment_id}'),
         ('Registered models', f'{HOST}/explore/data/models/workspace/citibike_team3_final'),
         ('Dashboard', f'{HOST}/dashboardsv3/{dashboard.dashboard_id}/published' if dashboard else None)]
displayHTML('<ul style="font-size:15px">' + ''.join(f'<li><a href="{u}" target="_blank">{t}</a></li>' if u else f'<li>{t}: not created yet</li>'
                                                    for t, u in links) + '</ul>')
