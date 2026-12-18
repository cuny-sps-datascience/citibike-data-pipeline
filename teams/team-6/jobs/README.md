# Team 6 Databricks jobs

The class workspace uses catalog `citibike_project`, schema `team_6`, and the
`inputs` and `exports` Unity Catalog volumes. `hourly_scoring.yml` defines the
31-station scorer, scheduled hourly at :10 UTC. It starts paused so the instructor
can verify the bundle, tables, and run before enabling the schedule.

`training_refresh.yml` is a manual run. It checks the Citi Bike release listing,
reads the class workspace's silver station tables, and trains only after it has
staged a verified November archive and prepared the October evaluation panel.
The training task is gated by `training_ready`; a missing release does not turn
into a zero or launch a partial evaluation.

`reporting_setup.yml` is a manual, one-time initialization of the outcome and
operations views after the hourly forecast table exists. The workspace ID comes
from `{{workspace.id}}`. With `job_id` blank, the notebook looks up the hourly job
by `hourly_job_name` and stops unless exactly one job has that name. Leave `schedule_start_utc` blank while the hourly
job is paused; this keeps the operations view from reporting fictitious due
hours. If the hourly schedule is enabled later, set it to the first active
`:10 UTC` trigger and rerun the setup job.

Before creating the jobs, upload the prepared panel, station map, October seed,
and hourly model bundle to the paths in the job parameters. From the repository
root, the prepared assets are under the ignored `.local` directory:

```sh
databricks fs cp -r teams/team-6/.local/station-expansion-20261202/panel-april-october \
  dbfs:/Volumes/citibike_project/team_6/inputs/team6_next_hour/expansion-april-october-20261203 -p CLASS622
databricks fs cp -r teams/team-6/.local/station-expansion-20261202/october-week-seed \
  dbfs:/Volumes/citibike_project/team_6/inputs/team6_next_hour/weekly-refresh-20261204/october-seed -p CLASS622
databricks fs cp -r teams/team-6/.local/model-handoff/20261203T123817094397Z-lightgbm/model \
  dbfs:/Volumes/citibike_project/team_6/exports/team6_next_hour/expansion-sept-20261203/models/20261203T123817094397Z/lightgbm -p CLASS622
```

Keep training outputs under the `exports` volume. Like Team 3's jobs, these run
the notebooks from Git (`git_source`, branch `team-6`, paths under
`teams/team-6/mvp/databricks/`), so they do not depend on anyone's workspace
folder. Change `git_branch` to `main` for the jobs that run from `main`.

The trainer reports the matched October metrics in MLflow and the notebook
output. Compare those metrics with the documented baseline before changing the
hourly release. The hourly job records row coverage, weather freshness, fallback
count, exact model version, and Delta readback for each scheduled target.
