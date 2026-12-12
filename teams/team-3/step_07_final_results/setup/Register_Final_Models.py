# Databricks notebook source
# MAGIC %md
# MAGIC # Register the six live models in one clean schema
# MAGIC Puts the six fitted models the live feed uses into `workspace.citibike_team3_final`, one registered model per method and
# MAGIC outcome, each with the alias `live`, a description and tags. Nothing is retrained and the live job is not changed:
# MAGIC
# MAGIC | Registered model | Source (the model the live feed loads) |
# MAGIC |---|---|
# MAGIC | `bike_boosting_v1`, `dock_boosting_v1` | Approved boosting version 1 (`workspace.citibike_team3_dev.<outcome>_shortage_risk`, version 1, alias `champion`) |
# MAGIC | `bike_boosting_july_trips`, `dock_boosting_july_trips` | July trip-profile models named in the live configuration |
# MAGIC | `bike_boosting_nearby_stations`, `dock_boosting_nearby_stations` | Nearby-station models named in the live configuration |
# MAGIC
# MAGIC Each new version is checked against the exact model the live task loads (the cached boosting v1 file, or the logged model ID
# MAGIC in the live configuration): Risk Scores must be identical on 500 test rows. Model IDs are read from the live configuration in
# MAGIC `step_06_live_feed/inputs/`, next to this folder, after its placeholders are replaced with your MLflow IDs, so none is
# MAGIC written here. Rerunning registers nothing twice. It prints one line, `FINAL_MODELS`.

# COMMAND ----------

## Settings
import hashlib, json  # File fingerprint and printed summary
from datetime import datetime, timezone  # Verification time
from pathlib import Path  # Workspace files

import mlflow, numpy as np, pandas as pd  # Registry, test rows
from mlflow import MlflowClient  # Registered models, tags and aliases

mlflow.set_registry_uri('databricks-uc')
client = MlflowClient()
HOME = Path('/Workspace/Users') / spark.sql('SELECT current_user() AS u').first().u
PROJECT = HOME / 'Citi Bike Team 3 - Refactor Development 2026-11-23'
here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
LIVE_FEED = Path('/Workspace' + here.rsplit('/', 3)[0]) / 'step_06_live_feed'  # The live feed folder next to step_07_final_results
CFG = json.loads((LIVE_FEED / 'inputs' / 'live_config_v2.json').read_text())
SCHEMA, DEV_SCHEMA, ALIAS = 'workspace.citibike_team3_final', 'workspace.citibike_team3_dev', 'live'
METHODS = {
    'boosting_v1': {'method': 'histogram_gradient_boosting', 'title': 'Histogram gradient boosting, version 1 (approved)',
                    'inputs': '7 station and time inputs + 6 ACS neighborhood inputs'},
    'boosting_july_trips': {'method': 'hgb_july_trips', 'title': 'Boosting with July trip profiles',
                            'inputs': '13 approved inputs + July departures and arrivals per weekday hour'},
    'boosting_nearby_stations': {'method': 'hgb_nearby_stations', 'title': 'Boosting with nearby-station readings',
                                 'inputs': '13 approved inputs + 6 summaries of stations within 500 m'},
}
OUTCOME_TEXT = {'bike': 'no bikes left', 'dock': 'no open docks left'}
APPROVED_INPUTS = ['num_bikes_available', 'num_docks_available', 'capacity', 'bike_fraction', 'dock_fraction', 'hour_sin', 'hour_cos',
                   'estimated_population_500m', 'bachelors_plus_pct_500m', 'households_no_vehicle_pct_500m', 'poverty_pct_500m',
                   'bicycle_commute_pct_500m', 'school_enrollment_pct_500m']  # Boosting v1 input order, if the file stores no names

# COMMAND ----------

## The exact models the live task loads
def live_model(key, outcome):
    """Load the model the live task scores with: the hash-checked cached boosting v1 file, or the configured logged model."""
    if key == 'boosting_v1':
        cached = CFG['model_cache'][outcome]
        folder = PROJECT / 'inputs' / cached['path']
        # Confirm the cached file is the approved version 1 file the live task checks.
        assert hashlib.sha256((folder / 'model.pkl').read_bytes()).hexdigest() == cached['model_pkl_sha256']
        return mlflow.sklearn.load_model(str(folder))
    return mlflow.sklearn.load_model(f"models:/{CFG['mlflow_models'][METHODS[key]['method']][outcome]}")


def source_uri(key, outcome):
    """Where the new registered version is copied from."""
    if key == 'boosting_v1':
        name = f'{DEV_SCHEMA}.{outcome}_shortage_risk'
        version = client.get_model_version_by_alias(name, 'champion').version
        # Confirm the champion is still version 1, the approved model.
        assert str(version) == '1', version
        return f'models:/{name}/1'
    return f"models:/{CFG['mlflow_models'][METHODS[key]['method']][outcome]}"


def input_names(model):
    """The model's input columns: stored names when the model was fitted on a table, otherwise the approved order."""
    return list(getattr(model, 'feature_names_in_', APPROVED_INPUTS))


def test_rows(model, n=500, seed=0):
    """Rows with the model's own input columns and plausible ranges; used only to compare two models' Risk Scores."""
    rng = np.random.default_rng(seed)
    names = input_names(model)
    X = pd.DataFrame(rng.random((n, len(names))), columns=names)
    for c in X.columns:
        if c in ('num_bikes_available', 'num_docks_available', 'capacity', 'nearby_stations', 'estimated_population_500m'):
            X[c] = np.floor(X[c] * 40)
        elif c.startswith(('hour_sin', 'hour_cos')):
            X[c] = X[c] * 2 - 1
        elif c.endswith('_1h') or 'per_weekday_hour' in c:
            X[c] = X[c] * 10 - (5 if c.endswith('_1h') else 0)
    return X

# COMMAND ----------

## Register, describe, tag, alias and verify each model once
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA} COMMENT 'Citi Bike Team 3: the six fitted models used by the live feed (alias live)'")
rows = []
for key, meta in METHODS.items():
    for outcome in ('bike', 'dock'):
        name = f'{SCHEMA}.{outcome}_{key}'
        try:
            versions = client.search_model_versions(f"name = '{name}'")
        except mlflow.exceptions.MlflowException:
            versions = []  # Not registered yet
        if versions:
            version = min(int(v.version) for v in versions)  # Already registered: keep the first version
        elif key == 'boosting_v1':
            version = int(client.copy_model_version(source_uri(key, outcome), name).version)
        else:
            version = int(mlflow.register_model(source_uri(key, outcome), name).version)
        # Confirm the registered version scores exactly like the model the live task loads.
        live, registered = live_model(key, outcome), mlflow.sklearn.load_model(f'models:/{name}/{version}')
        X = test_rows(live)
        same = bool(np.array_equal(live.predict_proba(X)[:, 1], registered.predict_proba(X)[:, 1]))
        assert same and input_names(live) == input_names(registered), name
        client.update_registered_model(name, description=(
            f"{meta['title']}. Predicts the chance that a Citi Bike station has {OUTCOME_TEXT[outcome]} one hour after a reading. "
            f"Inputs: {meta['inputs']}. Used by the six-method live feed from December 4, 2026; alias `{ALIAS}` is the version it scores with."))
        for tag, value in {'project': 'citibike-team3', 'method': meta['method'], 'outcome': outcome, 'live_feed': 'active'}.items():
            client.set_registered_model_tag(name, tag, value)
        client.set_model_version_tag(name, str(version), 'verified_equal_to_live',
                                     datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%MZ'))
        client.set_registered_model_alias(name, ALIAS, str(version))
        rows.append({'model': name, 'version': version, 'alias': ALIAS, 'inputs': len(input_names(live)), 'identical_scores': same})

# COMMAND ----------

## Summary
summary = pd.DataFrame(rows)
display(summary)
# Confirm six models, each with the alias pointing at a verified version.
assert len(summary) == 6 and summary.identical_scores.all()
for r in rows:
    assert int(client.get_model_version_by_alias(r['model'], ALIAS).version) == r['version']
print('FINAL_MODELS ' + json.dumps(rows))
