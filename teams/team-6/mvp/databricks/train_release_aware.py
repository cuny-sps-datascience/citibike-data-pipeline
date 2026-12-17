# Databricks notebook source
# MAGIC %md
# MAGIC # Release-aware training and model registration
# MAGIC Development runs log the matched comparison. Registry runs publish both model families.

# COMMAND ----------

# MAGIC %pip install -r ../requirements-databricks.txt

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import sys
from datetime import date
from pathlib import Path

import mlflow
import pandas as pd
from mlflow import MlflowClient

MVP_ROOT = Path.cwd().parent
sys.path.insert(0, str(MVP_ROOT / "scripts"))
from forecast_registry import MODEL_NAME, existing_alias, publish_version
from mvp_data import SPLITS_COMMON, WEATHER_FEATURES
from next_hour import issue_time
from release_backtest import MIN_TRAIN_DAYS, load_release_receipts, month_cutoff, read_prepared_panel, run_backtest

dbutils.widgets.text("data_dir", "", "Input volume directory (blank uses Git-folder MVP data)")
dbutils.widgets.text("historical_panel_root", "", "Versioned expanded panel root (blank uses six stations)")
dbutils.widgets.text("prepared_panel_dir", "", "Optional compact prepared panel directory")
dbutils.widgets.text("operation_evidence_path", "", "Optional verified operating-hour Parquet")
dbutils.widgets.text("weather_class_table", "", "Optional Unity Catalog weather request table")
dbutils.widgets.text("max_stations", "32", "Maximum stations for expanded runs")
dbutils.widgets.text("min_train_days", str(MIN_TRAIN_DAYS), "Minimum initial training days")
dbutils.widgets.text("evaluation_start", SPLITS_COMMON["test"][0], "First evaluation date in New York")
dbutils.widgets.text("evaluation_end", SPLITS_COMMON["test"][1], "Last evaluation date in New York")
dbutils.widgets.text("artifact_root", "/Volumes/citibike_project/team_6/exports/team6_next_hour",
                     "Model output root")
dbutils.widgets.text("fit_cutoff_utc", "", "Historical/deployment cutoff (blank uses now)")
dbutils.widgets.text("release_receipts", "", "Optional verified release CSV")
dbutils.widgets.dropdown("run_mode", "dev", ["dev", "register"], "Run mode")
dbutils.widgets.text("registered_model", MODEL_NAME, "Unity Catalog registered model")
dbutils.widgets.text("champion_bootstrap_dir", "", "Previously verified bundle for first registration")

data_dir = Path(dbutils.widgets.get("data_dir").strip() or MVP_ROOT / "data")
artifact_root = dbutils.widgets.get("artifact_root").strip()
if not artifact_root.startswith("/Volumes/"):
    raise ValueError("Set artifact_root to a writable Unity Catalog volume directory.")

now = pd.Timestamp.now(tz="UTC")
fit_cutoff = dbutils.widgets.get("fit_cutoff_utc").strip() or now.isoformat()
receipt_path = dbutils.widgets.get("release_receipts").strip()
receipts = load_release_receipts(receipt_path) if receipt_path else None
evaluation_window = tuple(
    date.fromisoformat(dbutils.widgets.get(widget).strip()).isoformat()
    for widget in ("evaluation_start", "evaluation_end")
)
if evaluation_window[0] > evaluation_window[1]:
    raise ValueError("Evaluation start date cannot be after its end date.")
register = dbutils.widgets.get("run_mode") == "register"
model_name = dbutils.widgets.get("registered_model").strip()
bootstrap = dbutils.widgets.get("champion_bootstrap_dir").strip()
run_id = now.strftime("%Y%m%dT%H%M%S%fZ")
model_dir = Path(artifact_root) / "models" / run_id

mlflow.set_tracking_uri("databricks")
mlflow.set_registry_uri("databricks-uc")
user = spark.sql("SELECT current_user()").first()[0]
experiment = f"/Users/{user}/team6-next-hour" + ("" if register else "-dev")
mlflow.set_experiment(experiment)
client = MlflowClient()

with mlflow.start_run(run_name="release-aware-next-hour") as run:
    panel_root = dbutils.widgets.get("historical_panel_root").strip()
    prepared_path = dbutils.widgets.get("prepared_panel_dir").strip()
    operation_path = dbutils.widgets.get("operation_evidence_path").strip()
    weather_class_table = dbutils.widgets.get("weather_class_table").strip()
    panel_inputs = {}
    if prepared_path:
        if panel_root or operation_path or weather_class_table:
            raise ValueError("Choose either a compact prepared panel or historical panel inputs.")
        prepared_dir = Path(prepared_path)
        panel_inputs = read_prepared_panel(prepared_dir)
        coverage = pd.read_csv(prepared_dir / "coverage.csv", dtype={"station_id": str})
        display(coverage)
        mlflow.log_table(coverage, "station_coverage.json")
        mlflow.set_tag("prepared_panel_dir", prepared_path)
    elif panel_root:
        from expanded_panel import PANEL_ROOT, prepare_expanded_panel

        spark.conf.set("spark.sql.session.timeZone", "UTC")
        operation_evidence = spark.read.parquet(operation_path) if operation_path else None
        weather_classes = spark.table(weather_class_table) if weather_class_table else None
        if weather_classes is None and panel_root.rstrip("/") == PANEL_ROOT:
            requests = pd.read_csv(MVP_ROOT / "data" / "weather_request_locations.csv")
            weather_classes = spark.createDataFrame(
                list(requests.itertuples(index=False, name=None)),
                "dataset_build_id STRING, weather_request_class INT, request_latitude DOUBLE, request_longitude DOUBLE",
            )
        verified_releases = None if receipts is None else spark.createDataFrame(
            [(month, released.to_pydatetime()) for month, released in receipts.items()],
            "target_month STRING, label_available_at_utc TIMESTAMP",
        )
        selection_cutoff = min(issue_time(fit_cutoff), month_cutoff(evaluation_window[0][:7]))
        frame, station_map, coverage = prepare_expanded_panel(
            spark, panel_root, training_cutoff=selection_cutoff,
            max_stations=int(dbutils.widgets.get("max_stations")),
            operation_evidence=operation_evidence, weather_classes=weather_classes,
            release_receipts=verified_releases,
        )
        timing_columns = ["label_available_at_utc", "operation_verified_at_utc"]
        panel_inputs = {
            "prepared_frame": frame.filter("label_eligible AND weather_eligible").select(
                "station_id", "target_hour_utc", "departures", "label_eligible", "weather_eligible",
                *WEATHER_FEATURES, *[column for column in timing_columns if column in frame.columns],
            ).toPandas(),
            "station_map": station_map.toPandas(),
        }
        coverage = coverage.toPandas()
        display(coverage)
        mlflow.log_table(coverage, "station_coverage.json")
        mlflow.set_tag("historical_panel_root", panel_root)
    elif operation_path or weather_class_table:
        raise ValueError("Set historical_panel_root when supplying expanded-panel inputs.")
    report = run_backtest(
        data_dir, model_dir, fit_cutoff, receipts, evaluation_window=evaluation_window,
        min_train_days=int(dbutils.widgets.get("min_train_days")), **panel_inputs,
    )
    mlflow.log_params({
        **report["settings"], "release_basis": report["release_basis"],
        "candidate_alpha": report["candidate_fit"]["alpha"],
        "fit_cutoff_utc": report["fit_cutoff_utc"], "bundle_version": report["bundle_version"],
    })
    for step, fold in enumerate(report["folds"], start=1):
        for metric in fold["metrics"]:
            mlflow.log_metrics({f"fold_{metric['model']}_{name}": metric[name] for name in (
                "poisson_log_loss", "weighted_poisson_log_loss", "mae", "rmse", "rows",
            )}, step=step)
    for metric in report["metrics"]:
        mlflow.log_metrics({f"pooled_{metric['model']}_{name}": metric[name] for name in (
            "poisson_log_loss", "weighted_poisson_log_loss", "mae", "rmse", "rows",
        )})
    mlflow.log_dict(report, "folds_and_metrics.json")
    mlflow.set_tag("volume_model_dir", str(model_dir))
    if register:
        versions = {}
        for family, relative_path in report["bundles"].items():
            with mlflow.start_run(run_name=f"register-{family}", nested=True):
                mlflow.set_tag("source_bundle", str(model_dir / relative_path))
                versions[family] = publish_version(model_dir / relative_path, model_name)
            mlflow.set_tag(f"{family}_version", versions[family])
            print(f"{family.upper()}_VERSION={versions[family]}")
        client.set_registered_model_alias(model_name, "challenger", versions["poisson_glm"])
        mlflow.set_tag("challenger_version", versions["poisson_glm"])
        print(f"CHALLENGER_VERSION={versions['poisson_glm']}")

if register and bootstrap and existing_alias(client, model_name, "champion") is None:
    with mlflow.start_run(run_name="bootstrap-previously-verified-lightgbm"):
        champion = publish_version(Path(bootstrap), model_name)
        mlflow.set_tag("source_bundle", bootstrap)
        if existing_alias(client, model_name, "champion") is None:
            client.set_registered_model_alias(model_name, "champion", champion)
            mlflow.set_tag("champion_version", champion)
            print(f"CHAMPION_VERSION={champion}")

print(f"MODEL_DIR={model_dir}")
print(f"MLFLOW_RUN_ID={run.info.run_id}")
display(pd.DataFrame(report["metrics"]))
display(pd.DataFrame([
    {"target_month": fold["target_month"], "validation_month": fold["validation_month"], **metric}
    for fold in report["folds"] for metric in fold["metrics"]
]))
