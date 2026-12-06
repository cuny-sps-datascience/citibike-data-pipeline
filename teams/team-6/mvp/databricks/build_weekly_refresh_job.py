"""Render the bounded December 4–11 Team 6 data and modeling workflow."""

import argparse
import json
from pathlib import Path


def build_job(release, workspace_directory, enabled=False):
    if not workspace_directory.startswith("/"):
        raise ValueError("Use the absolute Databricks folder containing both notebooks.")
    baseline = Path(release["station_geometry_path"]).parent
    input_root = baseline.parent / "weekly-refresh-20261204"
    output_root = Path(release["artifact_root"]).parent / input_root.name
    workspace_directory = workspace_directory.rstrip("/")

    def notebook(name, parameters):
        return {"notebook_path": f"{workspace_directory}/{name}", "source": "WORKSPACE", "base_parameters": parameters}

    return {
        "name": "DATA622 Team 6 week-long data and model refresh",
        "max_concurrent_runs": 1,
        "queue": {"enabled": False},
        "schedule": {"quartz_cron_expression": "0 40 16 5-11 12 ? 2026", "timezone_id": "UTC",
                     "pause_status": "UNPAUSED" if enabled else "PAUSED"},
        "environments": [
            {"environment_key": "release_check", "spec": {"environment_version": "4",
                                                           "dependencies": ["awscrt>=0.23,<1"]}},
            {"environment_key": "training", "spec": {"environment_version": "4"}},
        ],
        "tasks": [
            {"task_key": "check_sources", "environment_key": "release_check", "max_retries": 1,
             "min_retry_interval_millis": 120000, "disable_auto_optimization": True, "timeout_seconds": 1200,
             "notebook_task": notebook("check_weekly_release", {
                 "prepared_panel_dir": str(baseline), "input_root": str(input_root), "artifact_root": str(output_root),
             })},
            {"task_key": "new_verified_panel", "depends_on": [{"task_key": "check_sources"}],
             "condition_task": {"op": "EQUAL_TO", "left": "{{tasks.check_sources.values.training_ready}}",
                                "right": "true"}},
            {"task_key": "train_and_test_october", "depends_on": [{"task_key": "new_verified_panel", "outcome": "true"}],
             "environment_key": "training", "max_retries": 0, "disable_auto_optimization": True,
             "timeout_seconds": 1200,
             "notebook_task": notebook("train_release_aware", {
                 "prepared_panel_dir": "{{tasks.check_sources.values.prepared_panel_dir}}",
                 "artifact_root": "{{tasks.check_sources.values.candidate_artifact_root}}",
                 "fit_cutoff_utc": "{{tasks.check_sources.values.fit_cutoff_utc}}",
                 "evaluation_start": "2026-10-01", "evaluation_end": "2026-10-31",
                 "min_train_days": "21", "run_mode": "dev",
             })},
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--notebooks", required=True)
    parser.add_argument("--enable-schedule", action="store_true")
    args = parser.parse_args()
    release = json.loads(Path(__file__).with_name("release.json").read_text())
    print(json.dumps(build_job(release, args.notebooks, args.enable_schedule), indent=2))
