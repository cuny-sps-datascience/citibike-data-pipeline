# Databricks notebook source
# MAGIC %md
# MAGIC # Team 6 daily archive and scoring check
# MAGIC Download a verified release when available and prepare the fixed October holdout once. Live scoring and the app are independent.

# COMMAND ----------

from datetime import datetime, timezone
import json
from pathlib import Path
import sys

MVP_ROOT = Path.cwd().parent
sys.path.insert(0, str(MVP_ROOT / "scripts"))
from refresh_october_panel import FOLLOWING_MONTH, prepare_october_panel
from stage_expansion_release import stage_archive

dbutils.widgets.text("prepared_panel_dir", "", "Frozen 31-station April–October panel")
dbutils.widgets.text("input_root", "", "Weekly Unity Catalog inputs volume")
dbutils.widgets.text("artifact_root", "", "Weekly Unity Catalog exports volume")

base, inputs, artifacts = (Path(dbutils.widgets.get(name)) for name in (
    "prepared_panel_dir", "input_root", "artifact_root",
))
if any(not str(path).startswith("/Volumes/") for path in (base, inputs, artifacts)):
    raise ValueError("Set all three paths to Unity Catalog volumes.")
release = json.loads(Path("release.json").read_text())
namespace = release["predictions_table"].rsplit(".", 1)[0]
seed = inputs / "october-seed"
if not (seed / "seed.json").is_file() or not (base / "manifest.json").is_file():
    raise ValueError("The frozen panel and audited October seed must both be staged.")

# COMMAND ----------

now = datetime.now(timezone.utc)
coverage = spark.sql(f"""
    SELECT count(*) AS target_hours, sum(expected_stations) AS expected_station_rows,
           sum(timely_stations) AS timely_station_rows, sum(fresh_weather_stations) AS fresh_weather_rows,
           sum(unsuccessful_runs) AS recorded_unsuccessful_runs,
           count_if(coverage_status IN ('partial', 'missing')) AS incomplete_hours
    FROM {namespace}.team6_station_hourly_operations
    WHERE target_hour_utc > current_timestamp() - INTERVAL 24 HOURS
      AND target_hour_utc <= current_timestamp()
""").first().asDict()
accuracy = spark.sql(f"""
    SELECT count(*) AS scheduled_forecast_rows, count(absolute_error) AS scored_rows,
           count_if(outcome_status = 'pending_release') AS pending_release_rows,
           avg(absolute_error) AS mae_departures_per_hour
    FROM {namespace}.team6_station_forecast_outcomes WHERE trigger_type = 'periodic'
""").first().asDict()

archive = stage_archive(inputs, FOLLOWING_MONTH)
state = {"archive": archive, "checked_at_utc": now.isoformat(),
         "ops_last_24h": coverage, "live_accuracy": accuracy, "candidate_status": "waiting_for_archive"}
training_ready = False
if archive["status"] == "staged":
    version = archive["sha256"][:16]
    panel = inputs / f"october-verified-{version}"
    candidate = artifacts / f"october-candidate-{version}"
    if not (panel / "manifest.json").is_file():
        prepare_october_panel(base, seed, archive, panel)
    manifest = json.loads((panel / "manifest.json").read_text())
    if manifest["november_archive_sha256"] != archive["sha256"]:
        raise ValueError("The prepared panel and staged archive do not match.")
    candidate_runs = sorted(str(path.parent) for path in candidate.glob("models/*/manifest.json"))
    training_ready = not candidate_runs
    state.update(candidate_status="ready" if training_ready else "already_evaluated",
                 october_matched_rows=manifest["october_matched_rows"], completed_candidate_runs=candidate_runs,
                 prepared_panel_dir=str(panel))
    dbutils.jobs.taskValues.set(key="prepared_panel_dir", value=str(panel))
    dbutils.jobs.taskValues.set(key="candidate_artifact_root", value=str(candidate))
    dbutils.jobs.taskValues.set(key="fit_cutoff_utc", value=datetime.now(timezone.utc).isoformat())

dbutils.jobs.taskValues.set(key="training_ready", value="true" if training_ready else "false")
output = artifacts / "daily_checks"
output.mkdir(parents=True, exist_ok=True)
result = json.dumps(state, indent=2, default=str)
(output / f"{now:%Y%m%dT%H%M%S%fZ}.json").write_text(result + "\n")
print(result)
dbutils.notebook.exit(result)
