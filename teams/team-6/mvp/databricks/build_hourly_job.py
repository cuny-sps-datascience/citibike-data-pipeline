"""Render the Databricks job request for the pinned Team 6 hourly release."""

import argparse
import json
from pathlib import Path

JOB_NAME = "DATA622 Team 6 hourly station demand"
RELEASE_PATH = Path(__file__).with_name("release.json")
SCHEDULE = "0 10 * * * ?"


def build_job(release, notebook_path, enable_schedule=False):
    if not notebook_path.startswith("/"):
        raise ValueError("Use an absolute Databricks Workspace notebook path.")
    if not release["model_dir"].startswith("/Volumes/") or not release["artifact_root"].startswith("/Volumes/"):
        raise ValueError("The release bundle and artifact root must be in Unity Catalog volumes.")
    if type(release["expected_station_count"]) is not int or release["expected_station_count"] < 1:
        raise ValueError("The release requires a positive integer station count.")
    if any(not str(release[key]).strip() for key in ("release_id", "model_version", "predictions_table")):
        raise ValueError("The release requires an ID, an exact model version, and a forecast table.")

    return {
        "name": JOB_NAME,
        "description": f"Audit-ready hourly Citi Bike departure counts for release {release['release_id']}.",
        "max_concurrent_runs": 1,
        "queue": {"enabled": False},
        "schedule": {
            "quartz_cron_expression": SCHEDULE,
            "timezone_id": "UTC",
            "pause_status": "UNPAUSED" if enable_schedule else "PAUSED",
        },
        "environments": [{"environment_key": "team6", "spec": {"environment_version": "4"}}],
        "tasks": [{
            "task_key": "score_hour",
            "environment_key": "team6",
            "timeout_seconds": 900,
            "max_retries": 0,
            "retry_on_timeout": False,
            "disable_auto_optimization": True,
            "notebook_task": {
                "notebook_path": notebook_path,
                "source": "WORKSPACE",
                "base_parameters": {
                    "release_id": release["release_id"],
                    "model_dir": release["model_dir"],
                    "expected_model_version": str(release["model_version"]),
                    "expected_station_count": str(release["expected_station_count"]),
                    "artifact_root": release["artifact_root"],
                    "predictions_table": release["predictions_table"],
                    "published_forecast_path": release.get("published_forecast_path", ""),
                    "mode": "both",
                    "scheduled_trigger_utc": "{{job.trigger.time.iso_datetime}}",
                    "job_trigger_type": "{{job.trigger.type}}",
                    "job_run_id": "{{job.run_id}}",
                },
            },
        }],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--notebook-path", required=True)
    parser.add_argument("--release", type=Path, default=RELEASE_PATH)
    parser.add_argument("--enable-schedule", action="store_true")
    args = parser.parse_args()
    print(json.dumps(build_job(json.loads(args.release.read_text()), args.notebook_path, args.enable_schedule), indent=2))
