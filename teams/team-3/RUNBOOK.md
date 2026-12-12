# Runbook: running the Team 3 project from start to finish

This runbook explains how to rerun every step in Databricks, from the station data to the live feed. It assumes you have the class environment and data listed in section 1. Steps 02 to 05 were run this way in November 2026, and step 06 in December 2026. The step 02–05 notebooks are unchanged from those runs except for added comments.

Terms follow the README:
- **Poll:** one fetch of the public Citi Bike station feed (every 5 minutes in development). The live feed reads it once per 15-minute **interval**.
- **Risk Score:** the model's predicted probability.
- **True positives:** flagged observations with a confirmed shortage. Recall and Precision are computed from them.

## 1. What you need
| Need | Details |
|---|---|
| Databricks workspace | Serverless notebooks and jobs. The runs used serverless environment version 6 with **scikit-learn 1.7.2**. Use the same version: the model files were saved with it |
| Secret scope | Named `citibike-team3-secrets`, holding `aws_access_key_id` and `aws_secret_access_key` for a key that can read the class bucket `cuny-sps-citibike-archive` (region `us-west-2`). No key is stored in this repository |
| Station data in S3 | `exports/station_info.parquet` and `exports/station_status/nyc_date=YYYY-MM-DD/`, with exactly one parquet file per day from 2026-08-24 through 2026-10-11. The class pipeline at the repository root produces these (see "Before step 02" below) |
| Internet access | Step 02 reads the public Citi Bike trip archives and a public weather forecast archive. The live feed (step 06) reads the public Citi Bike station feed |
| Shared class catalog | Only for the class pipeline ("Before step 02" below), which reads and writes the shared pipeline tables |
| S3 write access | Only for the live feed: `contributions/team-3/pilot/v2/`. A test run writes to `contributions/team-3/pilot/v2_test/<run_label>/` instead |
| Python 3 with pytest, pandas, scikit-learn 1.7.2, joblib and pyarrow | For the local tests |

## 2. Import the notebooks
In Databricks, use Workspace > Import > File and choose each `.py` file. Two notebooks must have exact names in your home folder, because later steps find them by name. The names contain an em dash (—).

| Repository file | Import as | Why the name matters |
|---|---|---|
| `step_02_model_comparison/step_02_positive_count_model_comparison.py` | `/Users/<you>/Citi Bike — Positive-Count Model Comparison` | Step 03 cell 4 compares its ACS table with the copy embedded in this notebook (an optional check) |
| `step_03_acs_controls_audit/step_03_acs_controls_intervals_neighborhood_audit.py` | `/Users/<you>/Citi Bike — ACS Controls, Intervals and Neighborhood Audit 2026-11-10` | Step 04 runs this notebook's cells 2 to 4 after checking their exact text. The repository copy passes that check |
| Everything else (`step_01_setup/`, steps 04, 04b and 05) | Any name | |
| `step_06_live_feed/` | Import the folder as a whole, keeping `setup/`, `tasks/` and `inputs/` side by side | The task and setup notebooks find each other by relative path |

## 3. Run order
Each step writes to a new, uniquely named folder in your home folder (`/Workspace/Users/<you>/`). No step except the live feed (step 06) writes to S3.

**Fixed folder names.** Later steps read three folders by the run IDs of the original runs. After the step that makes each folder, run `step_01_setup/setup_link_run_folder` to copy your new folder to the fixed name. It never overwrites a folder. You can also rename the folder by hand in the workspace.

| Copy (`link` choice) | Made by | Fixed name |
|---|---|---|
| `experimental_models` | step 02 cell 11 | `citibike_experimental_models_c4e388f77d614002a3512d0478d40037` |
| `acs_table` | step 02 cell 28 | `Citi Bike - ACS and July Trip Development - e1eb6e26` |
| `approved_models` | step 03 cell 9 | `Citi Bike - ACS Controls and Neighborhood Audit - ea8df268` |

### Step 01: setup helpers
Import the two notebooks in `step_01_setup/`. You use them during the next steps: `setup_link_run_folder` after step 02 cells 11 and 28 and after step 03, and `setup_check_fingerprints` before step 04b. They change no data.

### Before step 02: class pipeline (usually skip)
Run this only if the S3 station exports in section 1 are missing. It runs in the shared class environment:
1. Run the root notebooks `0-` to `3-`. The README's "Before you start" table lists them in order.
2. Then run [`5-weekly-training-export`](../../5-weekly-training-export.ipynb) to write the S3 exports the modeling steps read.

### Step 02: model comparison
Run the cells one at a time, in order, in one session. Do not use Run all, because cell 14 needs a file this package does not include. If the session restarts, start again from cell 0.

| Cells | Notes |
|---|---|
| 0 to 13 | Data, labels, model comparison and calibration. After **cell 11**, run `setup_link_run_folder` with `experimental_models` |
| 14 | **Skip.** It replays one saved poll from an early prototype trial (`citibike_manual_trial_...`). That file is not part of this package, and the cell is a check only |
| 15 | Optional. One live poll of the public feed |
| 16 to 27 | ACS, trip and weather tests. Cell 22 downloads the July trip archive (several hundred MB). After **cell 28**, run `setup_link_run_folder` with `acs_table` |
| 28 to 55 | Saving, reload checks and the group audit. Cells 31 and 33 read the two folders you copied |

Expected:
- Cell 2 prints `MATCH_COUNTS` for bike and dock.
- Cell 3 prints one `MODEL_RESULT` row per method for the Sep 28 to Oct 4 week.

Step 03 then checks this step's population counts against the earlier report.

### Step 03: ACS controls and audit
Run all. Check two outputs:
- `POPULATION` shows `match: true`.
- `REPRODUCTION_MISMATCHES` is an empty list.

Then run `setup_link_run_folder` with `approved_models`.

### Step 04: validation replay
Run all. The final summary should show `overall_pass: true`. Under `checks`, `bike` and `dock` should each show `pass: true`, with 1,814 bike and 2,656 dock true positives (`caught_scorer_alerts`).

### Check the fingerprints
Run `step_01_setup/setup_check_fingerprints`.
- **`ALL_MATCH`:** your files are the approved files. Continue.
- **Anything else:** see section 4 before running step 04b.

### Step 04b: one-time test week
The test-week result is already saved and known (below). Inspect the saved result; do not score the test week again. Rerun this notebook only to reproduce that result in a new workspace: then run all, once. It refuses a second run in the same workspace, and it stops unless the fingerprints match.

Expected, matching `docs/Citi_Bike_Reserved_Test_Week_Result_2026-11-10.md`:

| Method | Bike true positives | Dock true positives |
|---|---|---|
| Histogram gradient boosting | 1,924 | 2,603 |
| Logistic regression | 1,640 | 2,234 |
| Low-count rule | 1,614 | 2,144 |

This week's result is already known, so a rerun reproduces it rather than testing anything new.

### Step 05: development sensitivity (M1)
Run the cells in order. Expected values:
- `PART1_FROZEN_MATCH` is true.
- Histogram gradient boosting has 1,814 bike and 2,656 dock true positives.
- Logistic regression has 1,612 and 2,296.
- The low-count rule has 1,575 and 2,179.

A few lasso (L1) rows in Part 3 may differ slightly between runs. This is likely because that solver runs without a fixed seed (not directly tested).

### Before step 06: inputs the live feed reads
Steps 06 and 07 read a few inputs that are not in Git. The team workspace already has them. In a new workspace, prepare them first:

| Input | Where the code looks | How to make it |
|---|---|---|
| Project folder | `/Workspace/Users/<you>/Citi Bike Team 3 - Refactor Development 2026-11-23/` | Create a folder with this exact name. The live task reads its cached models and logistic parameters from the folder's `inputs/` subfolder and logs its daily results to the MLflow experiment `citibike_team3_live` inside it. Import `step_06_live_feed/` and `step_07_final_results/` side by side, in any folder |
| Approved boosting model, version 1 | Unity Catalog models `workspace.citibike_team3_dev.bike_shortage_risk` and `dock_shortage_risk` (version 1, alias `champion`), and cached copies in `<project>/inputs/models/bike_v1/` and `dock_v1/` | Register the approved step 03 model files (fingerprints in the README) as version 1 of the two models, then download each version's MLflow model folder to its cached path. The task compares `model.pkl` with the SHA-256 in `model_cache` in `live_config_v2.json` and stops if it differs |
| Logistic regression parameters | `<project>/inputs/model_parameters.json` | Copy `teams/team-3/step_06_pilot/prototype/model_parameters.json` from commit `a869455` |
| Station cohort table | `workspace.citibike_team3_dev.cohort_v1`, column `station_id` | Write the 100 cohort station IDs from step 02 to this table. Their fingerprint must equal the cohort fingerprint in the README |
| ACS station table | S3, `contributions/team-3/acs/2020-2024/station_features_500m/v1/` | Already published under the team prefix; the task checks its SHA-256 |
| July trip profiles | `/Workspace/Users/<you>/Citi Bike - Neighborhood and Expanded Trip Audit - <id>/july_trip_profiles_nyc_and_jc.parquet` | Made by step 02 (expanded trip audit cells) |
| July-trip and nearby-station models | MLflow; IDs go in `live_config_v2.json` (step 06, item 2) | Nearby-station models: `step_06_live_feed/setup/train_nearby_candidate`. The July-trip models were trained in the team's development workspace, and their training notebook is not in this package. Without them, leave both variants' IDs empty and run four methods |

### Step 06: live feed
Full details are in `step_06_live_feed/README.md`.
1. Run the local tests:
   ```
   cd step_06_live_feed
   python3 -m pytest -q -p no:cacheprovider tests
   ```
   Expected: 29 passed (December 4, 2026).
2. In `inputs/live_config_v2.json`, replace the eight MLflow placeholders with your own model and run IDs, or set the two variants' model IDs to empty strings to run four methods only.
3. Run `setup/stage_live_job` with `stage_job = yes`. It creates the schema and seven tables, then creates the job with its trigger **paused** and reads every setting back.
   - **Test first:** `mode = test`, a `dev_` run label, a UTC cron and `stop_after_utc`. The job pauses itself after the stop time.
   - **Live:** `mode = live`, run label `live_v1`. Cron `0 0/15 6-20 * * ?` in America/New_York.
4. Review the paused job, then rerun with `resume_trigger = yes` to start it.
5. Results go to the run schema's Delta tables, to the dashboard files on S3 and, at each 6:00 a.m. start, to one MLflow run per method and outcome for the previous day.
6. After the comparison window has ended and settled, run `analysis/live_model_selection` (read-only) to apply the selection rules.

### Step 07: final results
1. Import `step_07_final_results/` next to `step_06_live_feed/`, keeping both folder names, because `01_Final_Results` runs `../step_06_live_feed/analysis/live_model_selection`.
2. Once the live job has run, run `setup/Register_Final_Models` (it registers each model once and checks its scores against the live model), then `setup/Build_Dashboard` (it prints `DASHBOARD`).
3. Open `00_README` for the links, and run `01_Final_Results` (read-only).

## 4. If the fingerprints differ
Different bytes mean your files are not the approved model, even if their predictions agree. Step 04b stops on purpose, and the live task checks its model hashes at start. You have two choices:
- **Use the approved files.** Copy the original approved model folder and ACS table from the team workspace into the two fixed folders, then check again.
- **Treat your files as a new model.** This makes it a new study, not a reproduction:
  1. Write a new freeze record.
  2. For the live feed, put the new model version, hashes and fingerprints in `step_06_live_feed/inputs/live_config_v2.json`, and stage a test run before any live run.

  Do not score October 5 to 11 again with a new model, because that week is no longer a clean test.

## 5. What was checked for this runbook
**December 7, 2026 (this version):**
- Step 06 is the code the live job runs; its setup and task files are byte-identical to the job's copies, and its 29 local tests pass.
- Steps 02 to 05 are unchanged from the November 17 version. The two `step_01_setup/` helpers changed only in wording: they no longer mention the removed pilot, and their logic is the same. None of these files uses the removed pilot or class-notebook copies: steps 04 and 04b carry their own embedded, hash-checked scorer files.
- The class root notebooks listed in the README's "Before you start" table had not changed since the November 17 check (checked December 4).
- The step 07 notebooks are the ones run in the team workspace on December 4 (registration, dashboard, final results). Their branch copies differ only in markdown and in the `%run` path of `01_Final_Results`. That relative path, with the final-results folder next to the live-feed folder, was run on December 4: all 7 cells succeeded.

**November 17, 2026 (steps 02–05):**
- The notebooks' code is unchanged from the runs that produced the saved results; only comments were added.
- Step 03 cells 2 to 4 pass step 04's text check.

**Not checked:**
- Nobody has run this sequence from scratch in a new workspace, including the "Before step 06" preparation.
- It is unknown whether a fresh run of step 03 writes byte-identical model files. That depends on matching library versions, and section 4 covers the case where it doesn't.
- The setup notebooks were written for this runbook and have not been run in Databricks.
- Public sources may change: the trip archives, the weather archive and the station feed.
