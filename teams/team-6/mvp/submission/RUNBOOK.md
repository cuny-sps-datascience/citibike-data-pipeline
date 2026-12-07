# Team 6 production runbook

## Open the pinned release

The app, interactive scoring notebook, and scheduled job use model version `20261203T123817094397Z-lightgbm`. The canonical bundle path, expected 31 stations, table name, and file hashes are in the [release manifest](../databricks/release.json). The hosted app checks the six bundled files against those hashes at startup. Interactive scoring opens with the same mounted bundle selected.

| Databricks resource | Purpose |
|---|---|
| [Team 6 Station Forecast app](https://team6-station-demand-7474644096185196.aws.databricksapps.com) | Choose a station and inspect live bikes, docks, weather, and next-hour expected departures. |
| [Hourly scoring job](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/477648694618742) | Score all 31 stations at :10 UTC every hour. The live notebook checks the full cohort, writes Delta, and reads the saved rows back against the exact run ID, issue, target, and version. |
| `workspace.citibike_3h.team6_station_hourly_forecasts` | Immutable station predictions with trigger time, actual issue, target hour, model and weather receipt, fallback, and job run ID. |
| `workspace.citibike_3h.team6_station_hourly_operations` | Expected versus timely forecasts per due hour, missing station IDs, weather freshness, fallback, and known scheduler failures. |
| `workspace.citibike_3h.team6_station_daily_live_accuracy` | Pending and scored counts and MAE from released verified outcomes, grouped by target day and trigger type. |
| `workspace.citibike_3h.team6_station_forecast_history` | Earlier live records plus the release forecast log, with their respective source and trigger. |

The December 3 Run Now check expected and saved 31 forecasts, with 31 fresh weather receipts, zero missing stations, and zero calendar fallbacks. It issued at 1:41:16 p.m. New York time for the 2 p.m. target. The hourly schedule was enabled for the 2:10 p.m. trigger and subsequent hours. Manual checks stay separate from the hourly coverage denominator. [First production-log run](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/477648694618742/run/136007000706109)

| Recovered target in New York | Earlier issues | Forecast rows |
|---|---:|---:|
| November 23 at 2 p.m. | 3 | 18 |
| December 2 at 10 p.m. | 1 | 6 |
| December 3 at 2 p.m. | 1 | 31 |

Recovery found 55 earlier forecast rows across three calendar dates and three target hours. The new Run Now check adds another 31 rows on December 3. At rehearsal there were 31 live production-log forecasts, all pending, so zero verified outcomes and no live MAE. The recovered runs provide dated evidence, and the hourly schedule counts coverage from its actual first trigger.

The app health check returned the pinned version and 31 stations. For the December 3 Fulton Street rehearsal, the app estimated 6.926 departures with forecast weather, 9.014 with calendar inputs, and 7.653 after raising only the forecast temperature by 10°F. The production log stores 6.926 for the same station and target, with its own issue at `2026-12-03T18:41:16.773021Z` and receipt at about `2026-12-03T18:41:16.209Z`. [Pinned app snapshot](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#apps/team6-station-demand)

## Demo and routine checks

1. Open the app and select **Fulton St & William St** (`5137.11`). Show the next full New York hour, current station status, and expected departures. The app's on-demand requests have their own issue times. The scheduled forecast is the saved record used for traceability.
2. Open the Team 6 review notebook in the `production-20261203/mvp/databricks` workspace folder. Trace the latest saved Fulton Street row from its weather receipt through its actual issue, pinned version, and target. Use its job run ID for the underlying task evidence. [Production grading notebook](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#notebook/3471971625436493) · [Successful rehearsal](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/12916860391931/run/248859391187074)
3. Check hourly coverage. The rate denominator is 31 times the number of scheduled target hours whose deadline has passed. Up to the deadline the view can still show `awaiting_deadline`. Use `team6_station_job_history` alongside the view when scheduler records arrive late. Run Now checks are visible in the forecast history and kept separate from the scheduled coverage rate.
4. Check live accuracy and then open the model card's September table. The first live records remain pending until their outcome data become available. Live MAE is empty whenever zero verified counts can be scored. A validated zero is scored as zero. A station-hour without sufficient operating or trip evidence remains unknown and cannot enter MAE.
5. Run the [shared weather query](DATASET_DATASHEET.md#shared-weather-contribution) from a SQL warehouse. Its temperature, precipitation, and wind use Celsius, millimeters, and meters per second respectively. [September benchmark](MODEL_CARD.md)

## Recover from a failure

Check the scheduled job's latest task, forecast table, and operations view. A weather outage can yield a timely calendar fallback. A missed target, cohort mismatch, or failed Delta readback fails the job and remains visible in coverage. Keep the failed interval in the record. A Run Now smoke test can establish that scoring has recovered with a new actual issue time.

Free Edition can stop an app after 24 hours and suspend compute after the workspace reaches its quota. Start the app from Databricks Apps or run `databricks apps start team6-station-demand -p DATA622`. Recheck the authenticated `/health` response for the pinned version and 31 stations. The app runs independently of the hourly job. [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)

The catalog tables `team6_station_verified_counts` and `team6_station_release_receipts` accept only audited hourly counts and verified target-month release times. Use the existing [trip and operation pipeline](../databricks/README.md#station-expansion-handoff) and stage one row per station-hour with a true count or null. Publish the receipt only after verifying the supplying archives and all supported counts. Requery live accuracy after loading. Citi Bike had published through October as of December 3. November is still needed to complete the October archive boundary.

To recreate the workspace, stage the versioned production notebook directory, requirements, and imported scripts, then use [the job generator](../databricks/build_hourly_job.py). Run the paused job once and verify all 31 saved rows before enabling the schedule. Run [Publish production reporting](../databricks/publish_production_reporting.py) with the workspace ID, job ID, and first enabled trigger. It initializes the label tables, recovers legacy rows, and publishes the reporting views.

## Instructor and submission access

Authenticated app access and the shared weather SQL example worked under the Team 6 operator identity. The live table inherits schema `SELECT` for workspace account users. The instructor did not appear in the current workspace member list. App, catalog, and saved run access under the instructor's sign-in remain unverified.

The [proposal draft](https://github.com/cuny-sps-datascience/citibike-data-pipeline/blob/121f4bdec449c5780e8db1c4dac42ea8369f17b2/teams/team-6/docs/project_proposal.md), [MVP slides](https://github.com/cuny-sps-datascience/citibike-data-pipeline/blob/121f4bdec449c5780e8db1c4dac42ea8369f17b2/teams/team-6/docs/presentations/data622_mvp.pdf), and [demo script](https://github.com/cuny-sps-datascience/citibike-data-pipeline/blob/121f4bdec449c5780e8db1c4dac42ea8369f17b2/teams/team-6/docs/midterm_demo_script.md) are retained. The actual Brightspace proposal submission and the November check-in record still need confirmation from the course.

## December 4–11 background run

- The station scoring job stays on at :10 each hour and collects current ECMWF targets for the six weather classes. The existing :55 source collector independently archives prospective GBFS, MTA and reference weather observations. The web app can be started for the demonstration when needed. [Station scoring](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/477648694618742) · [Prospective source collection](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/1072725421467387)
- The week-long job checks Citi Bike's official archive and the last 24 hours of due forecasts at **11:40 a.m. New York time December 5–11**. Its December 4 preflight found 620 of 620 expected station forecasts and no failed or partial target hours. The November file was still absent, so the job recorded a waiting state. [Job schedule](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/630388869916876) · [Verified preflight](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/630388869916876/run/231779141886112)
- When the November NYC ZIP appears, the job verifies the exact S3 object and its checksum, stages an immutable copy, and reconciles any October starts in the new file against the checksummed October ride keys. Only supported October station-hours enter the refreshed panel. A conditional development task then trains and runs the October holdout once for that verified archive version. The candidate bundle is separate from the deployed model. [Job generator](../databricks/build_weekly_refresh_job.py) · [Release-check notebook](../databricks/check_weekly_release.py)
- The December 4 training smoke test refitted the four September comparison models and exactly reproduced all **20,819** saved holdout predictions. This reran the frozen historical benchmark. The October evaluation remains gated on the official release. [September training and test](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/1045076429155148/run/133494634647707)

Check `/Volumes/workspace/citibike_3h/exports/team6_next_hour/weekly-refresh-20261204/daily_checks` for dated readiness and operational evidence and the matching `inputs/team6_next_hour/weekly-refresh-20261204` folder for official archive receipts and newly prepared panels. Recurring tasks are subject to workspace fair-use quotas and source availability.

## Scheduled forecast API

After verifying a complete periodic batch in Delta, the hourly scorer publishes a small JSON snapshot to the `published_forecast_path` in the [release manifest](../databricks/release.json). It contains the station estimates, issue and target, model version, and Databricks job run ID. Run Now checks stay out of the feed. If publication fails, `published_forecast_status` records the error separately from the successful forecast write.

The app's **Latest scheduled forecast** card reads `/api/scheduled?station=5137.11` for the selected station. The Databricks app uses its managed identity and has read-only access to the dedicated forecast-feed volume. Flask caches the snapshot for one minute and marks the last batch stale once its target hour ends. The interactive weather scenario still runs with the bundled model. [Fulton Street scheduled endpoint](https://team6-station-demand-7474644096185196.aws.databricksapps.com/api/scheduled?station=5137.11) · [Verified initial publication](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/1034368185249527/run/17588920435976)

An external Flask deployment can set `TEAM6_PUBLISHED_FEED_FILE` to a local copy of the snapshot. Use an authorized file transfer and replace the local copy after the download completes. External hosting requires a separate approved sync destination. Browser requests never need Databricks credentials or a warehouse query.
