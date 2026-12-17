# Team 3 runbook

How to set up, run, promote and roll back the Team 3 shortage model in the class workspace. The notebook defaults are the class
workspace names; the jobs are listed in `JOBS.md` (one YAML file per job in `jobs/`). In Free Edition, pass the Free Edition names
(see `README.md`, Job parameters).

## Before the first run
1. The jobs run the notebooks from the `team-3` branch (Git source). The notebooks read `config.json`, `inputs/` and
   `team3_features.py` from their own folder, so keep the folder together. Use serverless environment Standard v6 or later where the
   job lets you choose (an older MLflow 2 environment has not been tested end to end).
2. The schema `citibike_project.team_3` exists and the team can write to it (checked December 14). The MLflow experiment is
   `/Shared/citibike_team3_mlflow` unless the `experiment` parameter names another path.
3. Run the setup job once (`team3_setup`):
   - `0_load_acs_table` writes `citibike_project.team_3.acs_station_features_500m_v1` from `inputs/acs_station_features_500m_v1.csv`
     (checked against its fingerprint; 2,526 stations);
   - `0_build_july_profiles` downloads the two public July 2026 trip archives, checks them against the fingerprints in `config.json`
     and writes `citibike_project.team_3.team3_july_profiles_v2` (2,526 stations × 7 weekdays × 24 hours).
   Neither replaces an existing table: on a retry each reuses an existing table only if it holds exactly the same rows, and records
   that in its MLflow run.

## Order of the notebooks
| Step | Notebook (job) | When | Result |
|---|---|---|---|
| 0 | `0_load_acs_table`, `0_build_july_profiles` (`team3_setup`) | Once | Tables `acs_station_features_500m_v1`, `team3_july_profiles_v2`; one MLflow run each |
| 1 | `1_train_team3` (`team3_training`) | First run, then when retraining | New model versions for both outcomes, then alias `challenger` on both; one MLflow run per model |
| 2 | `3_predict_team3` with `run_mode = dev` (`team3_scoring_dev`) | After training, to try the challenger | Rows in `team3_station_predictions_dev` |
| 3 | `2_register_champion` (`team3_promote_champion`) | After training, by Team 3's decision | `champion` moved to both challengers, only if every check passes; if a move fails, the earlier champions are put back (any that could not be are named in the error) |
| 4 | `3_predict_team3`, then `4_publish_page`, with `run_mode = production` (`team3_scoring`) | Every 30 minutes (planned; not created yet) | Rows in `team3_station_predictions`; one MLflow scoring run each time; the public page updated |

## Jobs
- **Scoring:** `3_predict_team3` every 30 minutes (cron `0 2/30 * * * ?`, UTC), `run_mode=production`, `max_poll_age_minutes=60`.
  Maximum one concurrent run, no retries. A rerun for the same poll adds nothing.
- **Training:** `1_train_team3`, defaults (silver tables, `train_start=2026-08-24`, `train_end=2026-09-28`, `holdout_days=7`). It only
  registers `challenger`; it never changes `champion`. It sorts the examples by poll time, then station, so the same dates and tables
  always give the same model. A retrain is equivalent to the approved models, not identical (see `README.md`, Not done); the December 15 class retrain matched the earlier sorted retrain to three decimals on the development holdout.
- **Promotion:** `2_register_champion`, defaults. It moves `champion` only when both challengers pass the checks below.

## What stops a run (on purpose)
- The station-to-area file, the cohort file or the ACS file differs from its reviewed fingerprint.
- No readings in the window, or the newest poll is older than `max_poll_age_minutes`.
- A station has no ACS row (it would otherwise be scored with blank inputs).
- The July trip profiles table does not have exactly one row per station, weekday and hour, or a trip archive differs from its fingerprint.
- Training dates reach into the reserved October 5–11, 2026 test week.
- Training: either outcome has empty or one-class training or holdout data (checked before anything is fitted). Training uses whatever readings the status table has from August 24 to October 4 and records the first and last one.
- Promotion: a challenger did not come from a finished Team 3 training run, it gives other than one probability per reading of the
  last day, or the current champion cannot be read. Nothing moves.
- Setup: a target table exists with different rows, or the schema or table name is not a plain name.

## If a run fails partway
| Notebook | What may already exist | What to do |
|---|---|---|
| `0_load_acs_table`, `0_build_july_profiles` | A failed MLflow run with its parameters; possibly the table | Rerun: an identical existing table is reused and recorded |
| `1_train_team3` | MLflow runs tagged `registration: pending`; if registration failed for the second model, one new version without an alias | Rerun; `challenger` moves only when both outcomes are registered |
| `2_register_champion` | Runs tagged `promotion_check: failed` with the problems listed | Read the `problems` tag; `champion` did not move. If a move failed, the error says whether every earlier champion was put back and names any that was not; set those by hand before unpausing scoring |
| `3_predict_team3` | A failed scoring run; rows only if the `append` tag says so | The next run scores the next poll; a rerun for the same poll adds nothing |
| `4_publish_page` | The public page from the previous run (nothing is changed if the build or upload fails) | Check the `team-3-aws` secret scope and the error; the next run publishes again |

An empty alert list is not an error: in the first 30 minutes after readings start, no station is warmed up yet.

## Promote a new model to champion
Promotion is Team 3's decision (Robert).
1. Train (`team3_training`) and compare the challenger in dev mode (`team3_scoring_dev`).
2. Pause `team3_scoring` (if it runs), then run `team3_promote_champion`. It checks both challengers and moves `champion` to both, or to neither; if a move fails it puts the earlier champions back and names any it could not restore (set those by hand, then unpause scoring).
3. The next scoring run uses the new version; every prediction row records the version.

## Roll back
Move the alias `champion` back to the previous version in Catalog Explorer (or with `MlflowClient().set_registered_model_alias`). No
code change is needed. Prediction rows already written keep the version that made them.

## Checks after a change
- Local: `python -m pytest -q tests` (from this folder).
- In the workspace: one dev scoring run, then confirm in MLflow that the run shows the expected model versions and that at most five
  alerts per area and outcome were written.
