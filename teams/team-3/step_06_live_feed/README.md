# Step 6. Six-method live feed (production since December 4, 2026)

This step is the code the live Databricks job runs. One short job run starts every 15 minutes from 6:00 a.m. to 8:15 p.m. New York. Each run:
- reads the public station feed once and saves the readings, including those of stations within 500 m of the cohort;
- from 6:30 a.m. to 7:15 p.m., scores every eligible cohort station with six methods and picks five alerts per method and outcome ("no bikes left" and "no open docks left" one hour ahead);
- settles earlier predictions whose hour has passed, from saved readings only;
- writes the dashboard files to S3;
- at the 6:00 a.m. run, logs each method's results for the previous day to MLflow.

Starts at 8:30 and 8:45 p.m. (the cron's last two) end without reading data. This step replaces the November twice-daily pilot, whose trigger was paused on December 4, 2026. The pilot's code is in this branch's history at commit `a869455`.

## The six methods
| Method key | What it is | Inputs |
|---|---|---|
| `low_count_rule` | Five stations with the fewest bikes or open docks | Current count |
| `logistic_regression` | The submitted MVP logistic regression (stored pilot parameters) | 7 station and time inputs |
| `histogram_gradient_boosting` | Approved boosting model, registered version 1 (`champion`) | 7 station and time inputs + 6 ACS inputs |
| `birth_death` | Birth–death chain with July rental and return rates | Current count, effective capacity, July rates |
| `hgb_july_trips` | Boosting with July trip profiles (trained before September 28) | 13 inputs + 2 July rates |
| `hgb_nearby_stations` | Boosting with nearby-station readings (trained before September 28) | 13 inputs + 6 nearby inputs |

## Files, in the order they are used
| File | What it does |
|---|---|
| `setup/live_create_tables.sql` | Creates the run schema and its seven tables (readings, interval runs, scores, selections, outcomes, per-method scores, neighbor readings) |
| `setup/train_nearby_candidate.py` | Trains the nearby-station models on data before September 28 and logs them to MLflow |
| `setup/stage_live_job.py` | Creates the schema and tables once, creates the job with its trigger paused, reads every setting back, and unpauses the trigger only when `resume_trigger = yes` |
| `tasks/live_score_one_interval.py` | The scheduled task: start checks, daily usage guard, one feed read, six-method scoring, settlement, export and the daily MLflow log |
| `tasks/live_models.py` | The six ranking methods and the nearby-station inputs (functions only) |
| `tasks/live_export.py` | Writes the prediction, outcome and run-health files without overwriting, and the daily files |
| `tasks/live_shared_inputs.py` | Opens the class S3 bucket with keys from the secret scope and reads the pinned ACS file |
| `inputs/live_config_v2.json` | Cohort, ACS fingerprints, model versions and hashes, logistic parameters, July profile fingerprints, MLflow model IDs, daily window and budget |
| `analysis/live_model_selection.py` | Read-only: applies `docs/live_model_selection_rules.md` to choose the model for each outcome after December 11 |
| `docs/live_model_selection_rules.md` | The selection rules, approved before any live result existed |
| `tests/` | Local checks that run without Databricks or S3 (`tests/reference/` keeps the daily guard block of task version 3 for comparison) |

## Before importing: the MLflow model IDs
In this repository copy, the eight MLflow identifiers under `mlflow_models` in `inputs/live_config_v2.json` are placeholders. The workspace copy holds the real values. To run the feed:
- **All six methods:** put your own logged model IDs (`m-...`) and source run IDs in place of the placeholders.
- **Four methods only:** set the `bike` and `dock` model IDs of `hgb_july_trips` and `hgb_nearby_stations` to empty strings. The task then skips those two methods.

## Data sources
- **Station status:** the public Citi Bike feed (station information and status), read once at the start of each interval.
- **Neighborhood (ACS) inputs:** the team's published S3 file, checked against its SHA-256 and content fingerprint before use.
- **July trip profiles:** rental and return rates per station, weekday and hour, checked against the archive hashes in the configuration.
- **Models:** boosting version 1 and the logistic parameters from checked cached copies in the Databricks project's `inputs/` folder (not stored in Git); the July-trip and nearby-station models from MLflow.
- **Training history** ends before September 28 for the two candidate models. The reserved October 5 to 11 test week is never read.

## Run the local checks
```bash
python -m pytest -q tests
```

## Stage a development test or the live job in Databricks
1. Import this folder into the Databricks project, keeping `setup/`, `tasks/` and `inputs/` side by side. Set each notebook's environment to Standard v6.
2. Run `setup/stage_live_job` with `stage_job = yes`:
   - **Test:** `mode = test`, a `dev_` run label, a UTC cron and `stop_after_utc`. It writes to `workspace.citibike_team3_<run_label>` and `contributions/team-3/pilot/v2_test/<run_label>/`, and the job pauses itself after the stop time.
   - **Live:** `mode = live` and run label `live_v1`, with no cron or stop time. Cron `0 0/15 6-20 * * ?` in America/New_York. It writes to `workspace.citibike_team3_live` and `contributions/team-3/pilot/v2/`.
3. Leave `resume_trigger = no` to review the paused job first. `yes` unpauses the trigger after the settings read back correctly.

The task refuses to start unless it was started by the schedule and the job name, run limits (concurrency 1, no queue, no retries, auto-optimization off, timeout 600 s or less), mode and run label all match.

## Daily usage guard and stop rules
- **Daily guard:** before each run, the job's billed usage for the New York day plus a reserve for unbilled runs is projected. If the day would pass `daily_cap_dbu` (65 DBU), the interval is recorded as `missed` and skipped; the next day starts fresh.
- **Pause:** the task records `stopped` and pauses its own trigger when billing cannot be read, three runs in a row fail or start late, duplicate keys appear, or (test mode) the stop time passes.

## Dashboard files (`pilot/v2/`)
Files go under `runs/predictions|outcomes|run_health/YYYYMMDD/...` and `daily/...`, with `data_kind = LIVE`. Each prediction file adds two columns for each of four extra methods: `<method>_probability` and `<method>_selected` for `logistic_regression`, `birth_death`, `hgb_july_trips` and `hgb_nearby_stations`.
