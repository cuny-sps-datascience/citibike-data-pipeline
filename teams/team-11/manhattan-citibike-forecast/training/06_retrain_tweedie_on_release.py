# Databricks notebook source
# MAGIC %pip install xgboost==3.2.0 scikit-learn

# COMMAND ----------

# MAGIC %run ./tweedie_scoring

# COMMAND ----------

# MAGIC %run ./tweedie_training

# COMMAND ----------

import json
import re
from pathlib import Path
from tempfile import TemporaryDirectory

import mlflow
import mlflow.xgboost

spark.sql("SET TIME ZONE 'UTC'")
dbutils.widgets.text("project_schema", "workspace.manhattan_citibike")
schema = dbutils.widgets.get("project_schema").strip()
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", schema):
    raise ValueError("project_schema must be catalog.schema.")
dbutils.widgets.text("model_data", "")
dbutils.widgets.text("production_bundle", "tweedie-databricks-benchmark-dec03")
dbutils.widgets.text("experiment", "/Users/YOUR_WORKSPACE_USER/Manhattan Citi Bike/manhattan_citibike_models")
dbutils.widgets.dropdown("training_device", "cpu", ["cpu", "cuda"])
training_device = dbutils.widgets.get("training_device")
volume_override = dbutils.widgets.get("model_data").strip()
volume = Path(volume_override or f"/Volumes/{schema.replace('.', '/')}/model_data")
published = volume / dbutils.widgets.get("production_bundle")
examples = f"{schema}.live_weather_training_examples"
releases = f"{schema}.trip_release_status"
pending = spark.sql(f"""
    SELECT r.release_name
    FROM {releases} r JOIN {examples} e ON r.release_name = e.release_name
    WHERE r.ingested_at_utc IS NOT NULL AND r.trained_at_utc IS NULL
    GROUP BY r.release_name
    HAVING COUNT(DISTINCT e.forecast_origin_utc) > 1
    ORDER BY r.release_name
    LIMIT 1
""").first()
if pending is None:
    dbutils.notebook.exit(json.dumps({"status": "no_released_data_with_training_and_evaluation_hours"}))

release = pending.release_name
month = release.split("-", 1)[0]
if len(month) != 6 or not month.isdecimal():
    raise ValueError(f"Unexpected trip release name: {release}")
candidate = volume / f"tweedie-release-{month}"
manifest = candidate / "training.json"

if not manifest.exists():
    rows = add_local_time(spark.sql(f"""
        SELECT release_name, station_code, forecast_origin_utc, target_hour_utc, forecast_horizon,
               forecast_temperature_f, forecast_precipitation_in, rental_count
        FROM {examples} WHERE release_name <= :release
    """, args={"release": release}).toPandas())
    keys = ["forecast_origin_utc", "target_hour_utc", "station_code", "forecast_horizon"]
    if rows.duplicated(keys).any():
        raise ValueError("Released forecast examples contain duplicate keys.")
    newest = rows.loc[rows["release_name"].eq(release)]
    origins = newest["forecast_origin_utc"].drop_duplicates().sort_values()
    cutoff = origins.iloc[min(len(origins) - 1, int(len(origins) * 0.8))]
    additional = rows.loc[rows["target_hour_utc"] < cutoff]
    holdout = newest.loc[newest["forecast_origin_utc"] >= cutoff]
    if additional.empty or holdout.empty:
        dbutils.notebook.exit(json.dumps({"status": "insufficient_nonoverlapping_hours", "release": release}))

    current = json.loads((published / "features.json").read_text())
    metadata = dict(current, station_categories=sorted(
        set(current["station_categories"]).union(additional["station_code"].unique())
    ))
    geography = pd.read_parquet(published / "geography.parquet").set_index("station_code")
    parts = sorted((volume / "xgb_train_v1").glob("part-*.parquet"))
    full_train_rows = 30_503_724
    model = fit_tweedie(parts, full_train_rows, additional, geography, metadata, device=training_device)
    model.set_params(device="cpu")

    scored = holdout.join(geography, on="station_code", validate="many_to_one")
    before = score_bundle(published / "model.ubj", bundled_inputs(scored, current))
    after = model.predict(bundled_inputs(scored, metadata))
    if not np.isfinite(after).all() or (after < 0).any():
        raise ValueError("Candidate returned invalid forecasts.")
    profiles = [("2026-05", "2026-06-04T15:24:19Z", read_level(published / "level-2026-05.parquet"))]
    level, _, age = correction_inputs(scored, profiles, metadata["timezone"])
    half_life = metadata["half_life_days"]
    forecasts = {"production": decay_correction(before, level, age, half_life),
                 "candidate": decay_correction(after, level, age, half_life)}
    metrics = metrics_by_horizon(scored, forecasts)
    candidate.mkdir(exist_ok=True)

    mlflow.set_experiment(dbutils.widgets.get("experiment"))
    with TemporaryDirectory() as tmp, mlflow.start_run(run_name=f"Tweedie release {month}") as run:
        tmp_path = Path(tmp)
        model_file = tmp_path / "model.ubj"
        model.save_model(model_file)
        (tmp_path / "features.json").write_text(json.dumps(metadata, indent=2))
        metrics.to_csv(tmp_path / "evaluation.csv", index=False)
        mlflow.log_params({"release": release, "training_rows": full_train_rows + len(additional),
                           "new_training_rows": len(additional), "holdout_rows": len(holdout),
                           "holdout_cutoff_utc": cutoff.isoformat(), "training_device": training_device})
        for row in metrics.to_dict(orient="records"):
            prefix = f"{row['model']}_h{row['horizon']}"
            mlflow.log_metrics({f"{prefix}_{key}": row[key] for key in ("mae", "rmse", "bias_pct")
                                if np.isfinite(row[key])})
        mlflow.log_artifacts(tmp, artifact_path="forecast_candidate")
        for file in tmp_path.iterdir():
            (candidate / file.name).write_bytes(file.read_bytes())
        for file in ("geography.parquet", "level-2026-05.parquet"):
            (candidate / file).write_bytes((published / file).read_bytes())
        report = {"status": "candidate_saved", "release": release, "model_id": candidate.name,
                  "mlflow_run_id": run.info.run_id, "candidate_volume": str(candidate),
                  "training_rows": full_train_rows + len(additional), "holdout_rows": len(holdout),
                  "holdout_cutoff_utc": cutoff.isoformat(), "training_device": training_device}
    manifest.write_text(json.dumps(report, indent=2))

# If the run is retried after saving the candidate, finish the release record without refitting.
report = json.loads(manifest.read_text())
if report["release"] != release or report["model_id"] != candidate.name:
    raise ValueError("Saved candidate manifest does not match the pending release.")
spark.sql(f"""
    UPDATE {releases}
    SET trained_at_utc = current_timestamp(), model_id = :model_id
    WHERE release_name = :release AND ingested_at_utc IS NOT NULL AND trained_at_utc IS NULL
""", args={"release": release, "model_id": candidate.name})
dbutils.notebook.exit(json.dumps(report))
