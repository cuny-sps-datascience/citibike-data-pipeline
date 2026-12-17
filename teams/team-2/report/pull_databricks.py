"""Read-only pull of the Team 2 production record from the class Databricks workspace.

Downloads the live logs and published pages from the Unity Catalog volume
citibike_project.team_2.monitor and lists the run history of the team's jobs.
Only list, get and download calls are made: nothing is written to the workspace,
no job is triggered and no warehouse or cluster is started.

Usage:  python pull_databricks.py            (profile "cuny-professor" in ~/.databrickscfg)
"""

from __future__ import annotations

import csv
from datetime import datetime, timezone
from pathlib import Path

from databricks.sdk import WorkspaceClient

PROFILE = "cuny-professor" # this is the profile in ~/.databrickscfg to use for authentication
VOLUME = "/Volumes/citibike_project/team_2/monitor"
FILES = ["logs/g_status.csv", "logs/predictions.parquet", "site/index.html", "site/warnings.html"]
OUT = Path(__file__).resolve().parent / "data" / "live"


def utc(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if ms else ""


def main() -> None:
    w = WorkspaceClient(profile=PROFILE)
    OUT.mkdir(parents=True, exist_ok=True)

    for rel in FILES:
        dest = OUT / rel.replace("/", "_")
        dest.write_bytes(w.files.download(f"{VOLUME}/{rel}").contents.read())
        print(f"saved {dest.name:28s} {dest.stat().st_size:>9,d} bytes")

    jobs = [j for j in w.jobs.list() if (j.settings.name or "").startswith("team-2")]
    with (OUT / "job_runs.csv").open("w", newline="") as f:
        out = csv.writer(f)
        out.writerow(["job_name", "run_id", "start_utc", "end_utc", "result_state", "duration_s"])
        for job in jobs:
            for run in w.jobs.list_runs(job_id=job.job_id):
                state = run.state
                result = (state.result_state.value if state and state.result_state
                          else state.life_cycle_state.value if state else "")
                duration = round((run.end_time - run.start_time) / 1000, 1) if run.end_time and run.start_time else ""
                out.writerow([job.settings.name, run.run_id, utc(run.start_time), utc(run.end_time), result, duration])
    print("saved job_runs.csv for", ", ".join(j.settings.name for j in jobs))


if __name__ == "__main__":
    main()
