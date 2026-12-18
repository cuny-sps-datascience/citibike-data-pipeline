# Team 6 class workspace forecast

This folder contains the source and job bundle for the 31-station next-hour
Citi Bike departure forecast in the `CLASS622` Databricks workspace. It includes
hourly scoring, reporting-view setup, and the gated monthly training refresh.

## Deploy

After this PR is merged to `main`, deploy from this directory with the
`CLASS622` Databricks CLI profile:

```sh
databricks bundle validate -t class -p CLASS622
databricks bundle deploy -t class -p CLASS622
```

## Workspace prerequisites

The class workspace must have the `citibike_project.team_6` schema and `inputs`
and `exports` volumes. The prepared panel, October seed, and pinned model bundle
must be staged in those volumes at the paths configured in `jobs/*.yml` and
`mvp/databricks/release.json`; data and model binaries are intentionally not
stored in Git. The job identity also needs access to the Citi Bike silver tables,
Unity Catalog volumes, the Databricks Jobs API, and
`system.lakeflow.job_run_timeline`.

Run `team6_hourly_station_demand` manually first and verify all 31 forecast rows.
It is deployed with its hourly schedule paused. After the forecast table exists,
run `team6_reporting_setup` once to create the outcome and operations views. The
monthly refresh is manual and gated on a verified release and complete October
panel; an unavailable release must remain pending, not become a zero. Leave the
hourly schedule paused until the instructor approves production monitoring.
