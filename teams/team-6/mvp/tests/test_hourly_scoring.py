import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "databricks"))
from build_hourly_job import build_job
from hourly_scoring import trigger_and_target, validate_scored_batch


def test_hourly_job_pins_bundle_and_disables_all_automatic_retries():
    release = {
        "release_id": "team6-r1",
        "model_dir": "/Volumes/citibike_project/team_6/exports/r1/lightgbm",
        "model_version": "r1-lightgbm",
        "expected_station_count": 31,
        "predictions_table": "citibike_project.team_6.team6_station_hourly_forecasts",
        "artifact_root": "/Volumes/citibike_project/team_6/exports/r1",
    }
    path = "/Shared/team6/mvp/databricks/score_station_demand"
    job = build_job(release, path)
    assert job["schedule"] == {
        "quartz_cron_expression": "0 10 * * * ?", "timezone_id": "UTC", "pause_status": "PAUSED",
    }
    assert build_job(release, path, enable_schedule=True)["schedule"]["pause_status"] == "UNPAUSED"
    assert not job["queue"]["enabled"]
    task, = job["tasks"]
    assert task["max_retries"] == 0 and task["disable_auto_optimization"]
    widget_values = task["notebook_task"]["base_parameters"]
    assert widget_values["scheduled_trigger_utc"] == "{{job.trigger.time.iso_datetime}}"
    assert widget_values["job_run_id"] == "{{job.run_id}}"
    assert widget_values["expected_model_version"] == release["model_version"]
    assert widget_values["expected_station_count"] == "31"


def test_scheduled_target_uses_trigger_hour_across_new_york_dst_and_rejects_delays():
    issue = pd.Timestamp("2026-11-01T05:12:00Z")
    trigger, target = trigger_and_target("2026-11-01T05:10:00", issue)
    assert trigger == pd.Timestamp("2026-11-01T05:10:00Z")
    assert target.tz_convert("America/New_York").isoformat() == "2026-11-01T01:00:00-05:00"
    with pytest.raises(ValueError, match="before the scheduled target"):
        trigger_and_target(trigger.isoformat(), target)
    with pytest.raises(ValueError, match="before the scheduled target"):
        trigger_and_target(trigger.isoformat(), trigger - pd.Timedelta(seconds=1))


def test_scheduled_batch_requires_exact_model_and_cohort_at_actual_issue():
    issue = pd.Timestamp("2026-12-03T15:11:01Z")
    _, target = trigger_and_target("2026-12-03T15:10:00Z", issue)
    forecasts = pd.DataFrame({
        "station_id": ["001", "002"], "model_version": "r1",
        "issued_at_utc": issue, "target_hour_utc": target,
    })
    validate_scored_batch(forecasts, {"001", "002"}, "r1", issue, target)
    with pytest.raises(ValueError, match="exact release cohort"):
        validate_scored_batch(forecasts, {"001", "003"}, "r1", issue, target)
    with pytest.raises(ValueError, match="pinned release"):
        validate_scored_batch(forecasts, {"001", "002"}, "r2", issue, target)
    with pytest.raises(ValueError, match="validated hourly batch"):
        validate_scored_batch(forecasts, {"001", "002"}, "r1", issue, target + pd.Timedelta(hours=1))
