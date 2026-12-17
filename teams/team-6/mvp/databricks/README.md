# Team 6 next-hour demand in Databricks

For the instructor's class workspace, use profile `CLASS622`, catalog and schema
`citibike_project.team_6`, and the job definitions in [the Team 6 jobs folder](../../jobs/README.md).
The historical run links and paths below document experiments from the original
Free Edition workspace; the release defaults now point to the class workspace.

The model estimates **recorded departures** for the next New York clock hour. Given an issue time of 1:05 p.m., it predicts trips beginning from 2:00 through 2:59 p.m. The [production runbook](../submission/RUNBOOK.md) covers the pinned 31-station release, hourly job, and grading demo. Below are the six-station reproduction and the expanded model's training and evaluation procedures. Inventory and unmet demand require separate evidence.

## Final project plan

Use [PR #82](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/82) as the submission and review thread. The six-station results below are the reproducibility check for the expanded model.

1. **Use three Databricks notebooks.** Run `train_release_aware.py`, `score_station_demand.py`, and `monitor_station_demand.py` in that order. The Python modules share the target, features, maturity rules, baseline, metrics, and bundle format. The trainer exports both model families from the same mature refit. The two Colab demos and fixed-split trainer are in [the archive](../archive/). The [weather handoff notebook](../../03_citibike_archived_weather_spark.ipynb) documents the source build.
2. **Start with up to 32 Manhattan stations.** Read the [versioned 689-station panel](https://github.com/cuny-sps-datascience/citibike-data-pipeline/blob/e425e6b163c18ffd56492c9ea109638695fdc860/teams/team-6/docs/historical_station_panel.md) from the Unity Catalog inputs volume. It covers March 2025 through August 10, 2026. Project the needed columns and filter to horizon 2 before joining features and labels. Select stations using training-period coverage, unique string IDs, weather match, and evidence of operation. Freeze the eligibility thresholds and station list before evaluation. Include a range of station volumes and report exclusions. Treat unsupported zeros, incomplete releases, and ambiguous DST hours as unknown. Preserve the separate six-station baseline. Once the first expanded cohort fits within serverless compute and yields usable monitoring coverage, apply the same checks to the rest of the panel in batches.
3. **Keep recurring compute bounded.** Spark filters to the selected cohort and columns before passing the matched rows to Python. The Poisson model uses sparse station-by-cycle interactions for larger cohorts. The scorer collects weather once per needed class and loads one pinned model per batch. The optional Delta path preserves each forecast by model version, issue, station, and target, and monitoring reads the selected target window. Materialize and benchmark recurring training data refreshes after an expanded cohort qualifies.
4. **Compare like-for-like.** Score the training-only station/weekday/hour mean, calendar-only LightGBM, calendar-plus-weather LightGBM, and the regularized cyclic Poisson challenger on identical eligible station-hours and release-aware folds. Use verified label receipts when available and identify any assumed release dates. Require exact weather target alignment and forecast availability before issue. Report pooled and per-station Poisson log loss, weighted loss, MAE and RMSE, with coverage by station, month and weather availability. Report calendar fallback coverage separately across all known outcomes and reserve a fresh or prospective holdout. The professor's and other teams' stockout classifiers provide workflow comparisons. A direct accuracy comparison requires predictions for the same hourly departure target and rows.
5. **Package the evidence.** Put the ordered Databricks steps, one MLflow comparison table, coverage counts, and run links in this README. Include one prediction example and one monitoring run that joins actuals after release. Report the tested station count, rows, runtime, peak memory, and data and model versions. The [local web demo](../README.md#station-forecast-web-demo) can show weather sensitivity using the same scorer without another notebook.

## Adapting the professor's workflow

The professor's model estimates whether a new stockout will occur in the next 30 minutes. Team 6 estimates an hourly count of recorded departures. We adapted his validation, modeling, and deployment methods to the timing of Citi Bike's monthly count labels and the different daily curves of the six pilot stations. [Professor's training notebook](https://github.com/cuny-sps-datascience/citibike-data-pipeline/blob/a778401df8e1c33ed7b09020b78fa0d6555c155a/free_edition_models/4-train-sklearn-FE.ipynb) · [Professor's live monitoring notebook](https://github.com/cuny-sps-datascience/citibike-data-pipeline/blob/a778401df8e1c33ed7b09020b78fa0d6555c155a/free_edition_models/4-publish-log-loss-chart.ipynb)

1. **Fit using only labels available at the time.** We reused the professor's expanding-window approach. Each outer fold fits five minutes before the first nominal issue time for that New York target month. A row can enter fitting only after its departure hour ends and its month has a release timestamp strictly earlier than fitting. The latest complete mature month is used for tuning. The inner training fit observes its own earlier cutoff. After tuning, both models refit on the same eligible data available to the outer fold. Each fold also rebuilds its historical average and station-hour weights using those fitting rows.
2. **Compare LightGBM with a regularized count model.** The professor's 24-hour and 12-hour sine and cosine terms give a smooth daily cycle and permit two daily peaks. The Poisson challenger gives each station its own cycle, with separate adjustments on weekends. It also uses day of week, holidays, annual terms, and the same forecast weather as LightGBM. The L2 penalty is selected on inner validation using Poisson log loss. The comparison uses the same held-out station-hours for both models. This tests whether the boosted trees improve on a simpler count model with distinct station curves.
3. **Separate training, live scoring, and evaluation.** MLflow records settings, fold losses, tuning decisions, and metrics. A registry run publishes both fitted bundles and assigns the Poisson version to `challenger`. The verified bootstrap bundle can initialize `champion`. Scoring loads the chosen version and saves it on each prediction row along with the issue, target, and forecast receipt times. Monitoring joins frozen forecasts to validated counts once release evidence is available and reports results by version, input mode, station, and local hour. [Databricks model registry and aliases](https://docs.databricks.com/aws/en/machine-learning/manage-model-lifecycle/)

### Release-aware results

The March through Aug 10, 2026 comparison contains 23,358 matched rows in six monthly folds. August is a partial evaluation fold. The Dec 2 Databricks development run completed in 12 minutes 44 seconds and exported both models from the same mature refit. Lower is better for every metric. [Databricks matched comparison](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/1004948365933537/run/801445798510428)

| Model | Poisson log loss | Weighted Poisson log loss | MAE | RMSE |
|---|---:|---:|---:|---:|
| Historical station, weekday and hour average | 3.354 | 2.280 | 4.48 | 7.08 |
| LightGBM with calendar | 2.972 | 2.046 | 3.84 | 6.13 |
| Regularized Poisson with calendar and weather | 3.219 | 2.341 | 4.23 | 6.70 |
| LightGBM with calendar and weather | 2.722 | 1.942 | 3.40 | 5.39 |

LightGBM leads on both versions of log loss. The Poisson model improves the unweighted score over historical averages, while its weighted score is higher. That distinction matters because the weighted score gives quieter station-hours more influence.

The compact historical dataset currently supports **the nominal target-month release assumption** used in Team 6's earlier work. The backtest defaults to month end plus 45 days at 00:00 UTC. This is a retrospective timing assumption. The compact file lacks per-trip-file provenance, and some historical forecast availability times are also reconstructed. A verified receipt must give the timestamp when all files and validated counts supporting that target month became available. The tested March–August window was already used in project development. Keep a fresh period for any final performance claim.

### Run the release-aware workflow

1. Run `train_release_aware.py` with `historical_panel_root` blank for the six-station comparison. Use `run_mode=dev` to export both bundles and log the comparison. The Poisson bundle lives in the printed `MODEL_DIR`, and LightGBM lives in its `lightgbm/` subdirectory. Use `run_mode=register` to publish both versions and assign the Poisson version to `challenger` in `workspace.citibike_3h.team6_next_hour_departures`. Set `champion_bootstrap_dir` to a verified LightGBM bundle only when initializing the champion.
2. Run `score_station_demand.py` with a saved `model_dir`, an alias, or an exact registry `model_version`. Set `predictions_table` to a writable Unity Catalog Delta table name to save keyed forecasts. Leave it blank to write Parquet to `artifact_root`. To replay a forecast, set its original `issued_at_utc` and exact bundle or registry version. Supply the original `weather_snapshot` when one was captured.
3. Run `monitor_station_demand.py` with the same `predictions_table` and an inclusive `target_start_utc` and exclusive `target_end_utc`, or point it at the Parquet `artifact_root`. Provide a validated outcome dataset with `station_id`, `hour_utc`, and `departures`, and a release CSV with unique `target_month` values (YYYY-MM) and timezone-aware `label_available_at_utc` values. Pass the outcomes as `outcomes_path` or, for Delta forecasts, `outcomes_table`. Missing receipts leave forecasts pending. Available receipts with missing counts leave forecasts awaiting validation. Validated zeros enter the metrics.

The same release-receipt CSV can be supplied to historical training to use known availability wherever the receipts cover the study period. Once supplied, missing months are treated as unavailable. Monitoring always requires verified receipts to assign a score.

For a shorter grading run, set `evaluation_start=2026-03-01` and `evaluation_end=2026-03-31`. The default window reproduces all six folds. The Dec 2 manifests and matched prediction rows are saved under `/Volumes/workspace/citibike_3h/exports/team6_next_hour/parallel-validation-20261202-wiLLN9/models/20261203T021911079216Z`.

On Nov 23, 2026 Databricks reproduced the original three-model comparison and registered LightGBM `champion` version 2 and Poisson `challenger` version 1. Both versions scored six stations for the 2 p.m. New York hour using Open-Meteo forecasts captured before issue. The monitoring refresh retained all 12 forecasts as pending because their target hours had yet to finish. Its evaluated-row count was zero. [Training and registration run](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/879427206491328/run/322811839115423) · [Live scoring and monitoring run](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/714909205400302/run/762173014669954)

On Dec 2, Databricks scored all six stations for 10 p.m. New York time with live ECMWF weather and wrote the predictions to an isolated Delta table. Monitoring read back six pending forecasts with UTC weather receipts before issue. Evaluation awaits completed and released counts. [Delta scoring and monitoring](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/721840513342425/run/924189723143823) · [UTC readback](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/582123180340269/run/1058782886804035)

### Expanded station eligibility

The pinned 689-station panel is available at `/Volumes/workspace/citibike_3h/inputs/historical_station_panels/20261027T015443Z-80ae1edf`. Its operation evidence covers parts of April through June 2026. By the September fold cutoff, 31 stations have at least 30 eligible training days. The panel ends August 10. An expanded comparison requires operation-supported counts in both the fitting and later evaluation periods.

The Dec 2 serverless audit confirmed that zero stations meet the 30-day rule before the March 2026 evaluation fold. [Databricks expansion audit](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/1004948365933537/run/62889091042839)

Set `historical_panel_root` to the chosen published panel and set `evaluation_start` and `evaluation_end` to its held-out New York dates. The default cap is 32 and selection runs before the first evaluation fold. An optional `operation_evidence_path` accepts a Parquet with one row per string `station_id` and UTC `target_hour_utc`, with an `operation_verified_at_utc` timestamp at or after that hour ends. Evidence can qualify an existing count. Missing counts stay unknown. Verified release receipts, when supplied, also govern cohort selection. Coverage by station and target month is saved in MLflow.

The pinned panel uses the [six archived weather request locations](../data/weather_request_locations.csv) extracted from the checksummed [October 23 handoff](https://github.com/cuny-sps-datascience/citibike-data-pipeline/releases/tag/team-6-weather-subway-2026-10-23). For a different panel, `weather_class_table` can supply the request coordinates keyed by weather class and build ID.

### Station expansion handoff

The December 3 check of Citi Bike's official NYC archive found ten 2026 monthly ZIPs through October. September and October are staged locally. Their byte counts match the official listing and the ZIP directories list five and four CSV members respectively. November was absent from the listing. S3 last-modified timestamps identify the copies we checked. Use the latest supplying archive timestamp for each target month when building release receipts, including adjacent archives if trips cross a monthly boundary. [Citi Bike trip data](https://citibikenyc.com/system-data) · [Official archive inventory](https://s3.amazonaws.com/tripdata?list-type=2&prefix=2026)

| NYC trip archive | S3 last modified UTC | Bytes |
|---|---|---:|
| `202608-citibike-tripdata.zip` | 2026-09-10 15:28:32 | 1,024,034,405 |
| `202609-citibike-tripdata.zip` | 2026-10-05 19:43:04 | 972,151,835 |
| `202610-citibike-tripdata.zip` | 2026-11-05 16:57:04 | 314,905,579 |

The local staging directory is `teams/team-6/.local/station-expansion-20261202/` in the primary checkout. `operation/candidates.csv` contains 31 string trip station IDs and their pinned crosswalk rows, drawn from known horizon-2 counts with conditional operating support. `operation/raw/` contains all nine daily status and station-information pairs with checksum receipts for September 14–22. `trips/downloads/` contains the September and October ZIPs. Keep raw data in local staging or in the Unity Catalog input volume.

1. **Audit operation.** Fetch the status and dated station-information files for September 15–21, with boundary files on either side. [The archive fetcher](../scripts/fetch_operating_archive.py) writes a SHA-256 and retrieval receipt for each download. The next transformation must join dated UUIDs to unique trip short IDs, check `is_installed` and `is_renting`, and require fresh provider reports and observations bracketing each complete UTC hour. Preserve feed gaps and ambiguous station mappings as unknown. Export supported hours with `station_id`, `target_hour_utc`, and `operation_verified_at_utc`. Export a separate inventory feature using the latest fresh poll at or before the model's issue cutoff. Scale the audit to earlier and later months once the seven-day coverage is measured. [Raw GBFS source audit](https://github.com/cuny-sps-datascience/citibike-data-pipeline/blob/e425e6b163c18ffd56492c9ea109638695fdc860/teams/team-6/docs/alternative_data_sources.md)
2. **Build released labels.** Reuse the existing checksummed hourly trip extracts where applicable. Stream every CSV member of the new ZIPs to count starts for the candidate stations. Reconcile source-file dates and completeness before assigning zeros. Join counts to supported hours, fill an absent count with zero only when trip data is complete and operation is supported, and retain ambiguous local timestamps as unknown. Stage the narrow labels and verified receipt CSV in Unity Catalog.
3. **Run the expanded comparison.** Align the extended labels with archived ECMWF forecasts for the same target hour and preserve forecast run and availability provenance. The existing weather panel ends August 10. The [Open-Meteo Single Runs API](https://open-meteo.com/en/docs/single-runs-api) is the candidate source for extending it. Freeze the cohort and evaluation dates once the audit establishes coverage. Require mature fitting data, a complete validation month, and a later held-out period before reporting expanded accuracy. Run the existing four-model comparison and a separate matched inventory ablation before using bike and dock counts as predictors.

From the Team 6 directory, the source download is reproducible with the following command. Set `AUDIT_ROOT` to the chosen local staging path.

```sh
python mvp/scripts/fetch_operating_archive.py fetch "$AUDIT_ROOT/operation/raw" \
  --start 2026-09-14 --end 2026-09-22
```

#### December 3 evidence and restart point

- `operation/operating_hours.parquet` holds 147,226 supported station-hours of 155,496 audited across the 31 candidates. `operation/inventory_features.parquet` holds 152,584 fresh pre-issue snapshots. The week sample verified 4,857 of 5,208 station-hours. The builder requires two fresh operating observations bracketing each interval, with no poll gap above five minutes, a 15-minute station-report limit, and a unique dated ID and location match. The separate November snapshot audit covers 21,589 supported operating hours. [Operating-hour builder](../scripts/build_operating_hours.py)
- `trips/observed_departures.parquet` holds 109,449 positive station-hour counts across April–October. `trips/daily_release_receipts.parquet` records the verified supplying archives for April–September. September is mature as of October 5 at 19:43:04 UTC. October positives are staged and its full-month receipt awaits the November file. The verified dates and operation evidence intersect at 126,757 station-hours, with 37,614 supported zeros before weather matching.
- `weather/forecast_weather.parquet` extends the six archived ECMWF grids through October 31. All 246 archived run requests succeeded. All September and October grid-hours have eligible weather. The 108 missing grid-hours are from June in the original handoff. `weather/weather_audit.json` distinguishes actual retrieval times from the assumed seven-hour model publication delay. [Weather preparation](../scripts/prepare_expansion_weather.py)
- `panel-april-october/` contains the 154,752 grid rows for the frozen cohort, with 126,695 eligible labeled rows from April 7–September 30 and 37,582 supported zero counts. The 126,168 weather-matched rows include 126,035 with eligible pre-issue inventory. October lacks a complete label receipt, so its counts remain unknown in the prepared panel. The four compact files are also in `/Volumes/workspace/citibike_3h/inputs/team6_next_hour/expansion-april-october-20261203`. [Panel builder](../scripts/build_expansion_panel.py)
- The September outer fit used June for tuning, with a minimum of 21 initial training days for this development window. Station inclusion separately required 30 eligible training days before the held-out month. The six-station benchmark retains its 30-day initial minimum. The local bundles, fold and station metrics, and matched predictions are in `model-september/`. The Databricks development run completed in 3 minutes 37 seconds and exported both model families. All 20,819 held-out keys matched the local run and the four models' metrics agreed within 0.0001. [Databricks development run](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/695743957231296/run/40868919428508)

The September evaluation contains 20,819 matched station-hours from 31 stations. This is a historical holdout under archived weather and verified trip-release timing.

| Model | Poisson log loss | Weighted log loss | MAE | RMSE |
|---|---:|---:|---:|---:|
| Historical station, weekday and hour average | 2.219 | 1.717 | 2.139 | 3.393 |
| LightGBM with calendar | 2.467 | 2.015 | 2.501 | 3.694 |
| Regularized Poisson with calendar and weather | 2.474 | 1.844 | 2.321 | 3.924 |
| LightGBM with calendar and weather | 2.161 | 1.669 | 2.111 | 3.395 |

The paired inventory comparison uses 20,789 of those hours. Adding bikes, docks, and capacity changed RMSE from 3.369 to 3.305, MAE from 2.129 to 2.130, and weighted log loss from 1.690 to 1.707. The site uses the weather model and current Citi Bike status to check operating availability. The inventory evaluation and predictions are in `inventory-september/`. [Inventory comparison](../scripts/compare_inventory.py)

To resume without re-downloading sources, use the compact panel already staged in Unity Catalog. Run `train_release_aware.py` in `dev` mode with `prepared_panel_dir` set to that path, evaluation dates September 1–30, `fit_cutoff_utc=2026-12-03T00:00:00-05:00`, and `min_train_days=21`. The Databricks bundles and predictions are in `/Volumes/workspace/citibike_3h/exports/team6_next_hour/expansion-sept-20261203/models/20261203T123817094397Z`. The local staging directory holds the source, job request, and retrieved artifacts in `databricks-stage/`, `expanded-training-job.json`, and `databricks-readback/`.

To reproduce the comparison and inventory ablation locally from the staged panel:

```sh
python mvp/scripts/release_backtest.py "$AUDIT_ROOT/repro-model-september" \
  --prepared-panel "$AUDIT_ROOT/panel-april-october" --fit-cutoff 2026-12-03T00:00:00-05:00 \
  --evaluation-window 2026-09-01 2026-09-30 --min-train-days 21
python mvp/scripts/compare_inventory.py "$AUDIT_ROOT/panel-april-october" "$AUDIT_ROOT/repro-inventory-september" \
  --fit-cutoff 2026-12-03T00:00:00-05:00 --evaluation-window 2026-09-01 2026-09-30 --min-train-days 21
```

When the official November trip ZIP is available, verify its checksum and use it to close October's source window. Build a fresh panel directory, preserve the September evidence and freeze the cohort before evaluating the later month. For prospective accuracy, retain actual issue-time forecasts and inventory snapshots as new predictions are made.

## Replay and error diagnostics

In `monitor_station_demand.py`, set `predictions_table` and `latest_issue=true` to inspect the latest saved issue for each model and exact version. To replay a past view, set `replay_as_of_utc` to a timestamp with an offset. The lookback includes the next full target hour and defaults to 24 target hours. Use `model_version` to narrow the view. Spark filters both the target window and issue cutoff before collecting the latest batches and their matching outcomes. Replay reads saved forecast rows and uses the chosen time for label availability, with no live data refresh.

The monitor exports `forecast_freshness.parquet` with issue age, fresh weather receipts, observed calendar fallback, and scored coverage. `forecast_outcomes.parquet` retains the individual pending and scored states. `count_error_slices.parquet` reports paired counts by station, New York hour, and forecast precipitation. Its signed error is forecast minus actual, with a negative mean indicating underforecasting. A pending row contributes to freshness and coverage and enters accuracy metrics only after its count is verified and available at the selected time.

To render the station map, set `station_geometry_path` to the prepared cohort's `station_map.parquet`. The output includes map images and `station_map_rows.parquet`. The table identifies missing coordinates and missing forecasts independently. A separate `station_status_path` can supply `station_id`, `issued_at_utc`, and `station_state` (`operating`, `closed`, `stale`, or `unknown`). Each status record must be unique for that station and issue time. Without contemporaneous evidence the map shows unknown status.

The December 3 Databricks run saved 31 fresh weather forecasts for the 2 p.m. New York target and rendered all 31 locations. At the replay time the target hour was still pending, so the evaluated count was zero. This smoke test used the isolated table `workspace.citibike_3h.team6_pr82_research_20261203`. Use `replay_as_of_utc=2026-12-03T18:23:16.191310Z` to recover the same view. The saved artifacts are under `/Volumes/workspace/citibike_3h/exports/team6_next_hour/research-notebooks-20261203/monitoring/20261203T182316191310Z`. [Databricks scoring and replay run](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/462072130354742/run/674802601825896)

### September count diagnostics

Run the same slicing code on the saved holdout to create a CSV and an hourly chart of observed counts, predicted counts, and signed errors:

```sh
python mvp/scripts/count_diagnostics.py "$AUDIT_ROOT/databricks-readback/rolling_predictions.parquet" \
  "$AUDIT_ROOT/count-diagnostics-repro"
```

The diagnostic script uses Matplotlib for the chart. The weather LightGBM beat the historical mean MAE at 18 of 31 stations. On 3,008 hours with forecast precipitation above 0.005 inches, MAE was 1.839 versus 2.560. On 17,811 dry forecast hours, MAE was 2.156 versus 2.068. Across 3,356 target hours starting from 4 through 7 p.m. New York time, LightGBM underpredicted by 1.570 departures/hour on average. These slices describe the inspected September holdout.

### Matched inventory research

Use the existing raw archive to test bike and dock counts divided by physical capacity and their rates of change over the prior 5 and 30 minutes:

```sh
python mvp/scripts/build_operating_hours.py "$AUDIT_ROOT/operation/raw" \
  "$AUDIT_ROOT/operation/candidates.csv" "$AUDIT_ROOT/operation-research-repro" \
  --start 2026-04-07 --end 2026-11-01 --extended-inventory
python mvp/scripts/compare_inventory.py "$AUDIT_ROOT/panel-april-october" "$AUDIT_ROOT/inventory-research-repro" \
  --inventory-features "$AUDIT_ROOT/operation-research-repro/inventory_extended.parquet" \
  --fit-cutoff 2026-12-03T00:00:00-05:00 --evaluation-window 2026-09-01 2026-09-30 --min-train-days 21
```

The extended artifact uses only polls available by the forecast cutoff. Rates require fresh observations and uninterrupted supported operation between the endpoints. The artifact flags observations where total available stock exceeds reported capacity. The comparison requires the same fresh snapshot as the prepared panel and uses identical eligible rows for all four variants during fitting, tuning, and scoring. The experiment compared 20,736 September rows after refitting on 81,829 mature common rows.

| Inputs added to calendar and weather | MAE | RMSE | Weighted Poisson log loss |
|---|---:|---:|---:|
| None | 2.123 | 3.419 | 1.671 |
| Raw bike, dock, and capacity values | 2.131 | 3.325 | 1.704 |
| Capacity fractions | 2.130 | 3.315 | 1.704 |
| Capacity fractions and short pre-issue changes | 2.137 | 3.305 | 1.716 |

Inventory reduced RMSE and increased MAE and weighted loss on this common sample. The weather bundle continues to serve the app. The shared monthly fold evaluator reproduced all 20,819 original predictions and the legacy raw-inventory ablation exactly. Local research artifacts are in `count-diagnostics-research/`, `operation-research/`, and `inventory-research/` under `AUDIT_ROOT`.

## GitHub integration plan

| Work | Disposition |
|---|---|
| [#82](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/82), Databricks next-hour departures | Active submission and review. |
| [#72](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/72), Jonathan's six-station Colab MVP | Superseded by #82. Keep its original reviews and authorship as references. |
| [#64](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/64), foundation and source audit | Reference for data contracts, station IDs and source coverage. |
| [#65](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/65), Manhattan panel and feature preview | Input reference for station expansion and on-time feature joins. |
| [#66](https://github.com/cuny-sps-datascience/citibike-data-pipeline/pull/66), stockout onset and frozen confirmation | Separate historical experiment with a different target. |

Archived branch heads are identifiable by the `archive/team-6/` tags. New Team 6 implementation PRs target `team-6`.

## Reproduce the original volume-based demo

1. Open the feature branch in a Databricks Git folder. Open the archived [fixed-split trainer](../archive/train_station_demand.py) with Python serverless notebook compute. The notebook installs `requirements-databricks.txt`. The Git folder includes the compact, derived Parquet inputs that backed the Colab study. Alternatively, set `data_dir` to a Unity Catalog volume directory containing `trips_6stations_hourly.parquet`, `station_map.csv`, and `weather_6stations.parquet`.
2. Use the default `artifact_root` if you have write access to the Team 6 exports volume, or set it to another existing writable volume directory. Run the training notebook. It displays the weekday and weekend curves, overall scores, and scores by station and local hour. Keep the printed `MODEL_DIR`. The output includes versioned boosters, station curves, metrics and held-out predictions.
3. Open `mvp/databricks/score_station_demand.py` and set `model_dir` to that path. Set a trip station ID or leave it blank for all six. Select `both`, `calendar`, or `weather`. The notebook fetches and archives a weather snapshot for weather-enabled scoring when no snapshot is supplied. It displays the forecast, the model used, the corresponding historical rate, and how the prediction compares with that rate. It also writes the scored rows and input timestamps to the volume.
4. If compute cannot reach Open-Meteo, run `python mvp/scripts/live_weather.py /path/to/staging` from the Team 6 directory, upload the generated forecast Parquet to the volume, and provide that file as `weather_snapshot`. When timely weather is unavailable for a station, scoring uses the calendar model and records the fallback in `model_used`. [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)

The acceptance check is one Databricks training run and one next-hour score with weather. Also check the calendar fallback with a stale snapshot, and retain the resulting model directory, predictions and run links for the demo. Schedule hourly scoring after verifying egress, source freshness and workspace compute availability.

## Demand curves, weighting and loss

- The training-only curve gives typical departures by station, local weekday, and local hour. It uses known trip counts, including genuine zeros, and retains the number of observed hours supporting each cell.
- For comparisons across stations, the **demand index** is 100 at a station's overall hourly average. The **share of a typical day** compares each hour with the full curve for the same station and weekday. For a live prediction, **relative to typical** is expected departures divided by the historical rate for that station and hour. A zero historical denominator leaves the ratio undefined.
- The **weighted comparison** gives each prediction an evaluation weight proportional to `1 / max(typical_departures, 2)`. The floor prevents quiet hours from getting arbitrarily large weights. This gives low-volume hours and stations more influence than the unweighted score. Report both scores alongside expected departures in actual bikes per hour. The weights use the training curve and are applied during evaluation.
- **Poisson log loss** is the negative log probability of the observed count. The model provides the expected count and the Poisson distribution supplies the probability of that count. Rates have a 0.1 lower bound. MAE is secondary. Comparing calendar, weather, and both on identical rows isolates the information in each input set.
- In the original Colab convention, horizon 2 is the target one hour after the origin. We retain that horizon and the original date splits. The retrospective March–August test period was already used in earlier exploration. Freeze the model and weighting, then evaluate on fresh forward data with matched forecasts before making a live-performance claim.

## Validation

Databricks serverless trained all three model variants and saved the boosters, station curves and retrospective predictions in Unity Catalog. The live scoring run used a current ECMWF forecast for all six stations. [Databricks training run](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/107505380933494/run/617109931608033) · [Databricks live scoring run](https://dbc-d00cbd4c-c74c.cloud.databricks.com/?o=7474644096185196#job/813444845826644/run/719524888056)

On 23,358 matched next-hour test rows, calendar plus weather had the lowest scores. The two log-loss columns measure the same per-row loss with different weights.

| Model | Poisson log loss | Weighted Poisson log loss | MAE (departures/hour) |
|---|---:|---:|---:|
| Station, hour and weekday average | 3.225 | 2.179 | 4.28 |
| Calendar | 2.979 | 2.028 | 3.85 |
| Weather | 5.962 | 6.682 | 7.73 |
| Calendar and weather | 2.722 | 1.915 | 3.40 |

The curves show distinct weekday peaks. These are training-period averages across Monday through Friday, in New York time.

| Station | Peak hour begins | Typical departures |
|---|---:|---:|
| Little West St & 1 Pl | 8 a.m. | 14.4 |
| Liberty St & Broadway | 5 p.m. | 30.4 |
| Fulton St & William St | 5 p.m. | 14.7 |
| Broadway & E 14 St | 6 p.m. | 40.5 |
| W 21 St & 6 Ave | 6 p.m. | 57.1 |
| Amsterdam Ave & W 73 St | 8 a.m. | 23.9 |

At 1:09 p.m. New York time on Nov 23, 2026, Databricks scored all six stations for the 2 p.m. hour. Broadway & E 14 St was forecast at 28.3 departures compared with its usual 21.8 for that hour. The forecasts were retrieved before the scoring timestamp. A separate local stale-snapshot check selected the calendar fallback at all six stations.

## Source decisions

| Source | Use and coverage |
|---|---|
| Citi Bike trip files | Train departure counts and station profiles on completed trips. Monthly publication delays make these unsuitable for a live recent-departures feature. October 2026 was the latest published month as of Nov 23. A future September or October holdout needs a matching as-issued weather archive and a check that the outcomes were kept outside development. [Citi Bike trip data](https://citibikenyc.com/system-data) |
| Citi Bike GBFS | Use `station_status` for live inventory and operating flags and `station_information` for IDs, locations, and capacity. Verified all six pilot stations in both feeds. Preserve fetch, feed and per-station timestamps. Inventory changes combine rides, rebalancing, and equipment status changes. Evaluate GBFS predictors later on their own common window with matching trip labels. [Official feed discovery](https://gbfs.citibikenyc.com/gbfs/gbfs.json) · [Course station-status archive](https://cuny-sps-citibike-archive.s3.amazonaws.com/?list-type=2&prefix=exports/station_status/) |
| Open-Meteo ECMWF IFS | Use the existing Team 6 model archive for training and explicitly request ECMWF IFS at the same three grid locations for live scoring. Record receipt time and exact target timestamp. Use a forecast received within three hours of the issue time and by that issue time. Reconstructed archive runs used an assumed publication lag, so the original backtest remains retrospective. Open-Meteo stamps rain, precipitation, and snowfall with the hour ending at that timestamp. The port preserves the Colab join convention of using the values stamped at the start of the departure hour. [Forecast API](https://open-meteo.com/en/docs#hourly_parameter_definition) · [Historical single runs](https://open-meteo.com/en/docs/single-runs-api) |
| NWS and NOAA | Public alternative. NWS offers live hourly or gridded forecasts, and NCEI archives NDFD. Match the grid, issuance time, target interval, and weather fields before training and evaluating a separate model. [NWS API](https://www.weather.gov/documentation/services-web-api) · [NDFD archive](https://www.ncei.noaa.gov/products/weather-climate-models/national-digital-forecast-database) |
| AccuWeather | Keyed hourly forecasts. Public historical-current-conditions access covers observations. The enterprise product advertises as-issued historical forecasts since 2020 via Databricks Delta Sharing. Confirm access, hourly archive coverage and issue cadence before a comparison. [Hourly forecasts](https://developer.accuweather.com/core-weather/location-key-hourly) · [Enterprise archive](https://business.accuweather.com/solutions/retail/) |
| Visual Crossing | Commercial alternative with historical forecasts by issue run and target time from 2020. Its historical forecast API requires a subscription add-on. [Historical Forecast API](https://www.visualcrossing.com/resources/documentation/weather-api/historical-forecast-api/) |

For the first working model, the trips supply historical usage patterns and Open-Meteo supplies timely weather. For a later GBFS model, first verify archival coverage alongside the released trip labels. Use only station information retrieved before the issue cutoff, and keep stale or absent snapshots unknown.
