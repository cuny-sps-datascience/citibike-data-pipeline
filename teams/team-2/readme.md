# Team 2: G Train Monitor, Citi Bike demand around the G in Greenpoint

This folder is the production system of our DATA 622 project. Every hour it estimates how many Citi Bike trips each station near the G subway line should see if the G were running normally, records the bikes and docks on hand from the live Citi Bike feed, reads the G status from the MTA alerts feed, and publishes two linked pages: a monitor page with two maps, a status banner and a history chart, and a warnings page that flags stations about to run out of bikes or out of docks.

The analysis behind the model is in `notebooks/`. This folder holds what runs in production.

## Contents

1. [What is in this folder](#what-is-in-this-folder)
2. [How production runs](#how-production-runs)
3. [Where things live](#where-things-live)
4. [The model](#the-model)
5. [Evaluation on unseen months](#evaluation-on-unseen-months)
6. [Station groups](#station-groups)
7. [Reliability](#reliability)
8. [Running and testing locally](#running-and-testing-locally)
9. [Changing the code](#changing-the-code)
10. [Incident log](#incident-log)
11. [The notebooks folder](#the-notebooks-folder)

## What is in this folder

```text
1_train_live_model.ipynb      trains the live model once and saves it to models/
2_score_live.ipynb            hourly: G status, station availability, weather, expected trips, logs
3_monitor_page.ipynb          hourly: builds the monitor and warnings pages from the logs and publishes them to S3
4_edge_case_tests.ipynb       hourly, first: checks the feed logic on made up inputs
5_production_evaluation.ipynb one time: scores the live model on the October and November trip files
production_common.py          shared settings and helpers: paths, feeds, features, G status and alerts, weather, warnings forecast, bikes taken
run_hourly.py                 local runner: tests, scorer and page in one command
models/gbm_live_v1.txt        the LightGBM model in its own text format
models/gbm_live_v1.json       feature list, category lists, station list and model metadata
data/mta_g_train_stops.csv    G stops with coordinates (MTA station list)
evaluation/                   results of 5_production_evaluation: hourly predictions and three summary tables
notebooks/                    analysis, proposal and the original Databricks pipeline (see below)
```

`logs/` and `site/` are created by the runs and are not tracked in Git.

## How production runs

| Item | Setting |
|---|---|
| Platform | Databricks course workspace, serverless compute |
| Job | `team2-g-train-monitor` |
| Schedule | every hour at 5 minutes past, New York time (`0 5 * * * ?`) |
| Tasks | `edge_case_tests` (4_edge_case_tests), then `score_live` (2_score_live), then `build_page` (3_monitor_page) |
| Job parameter | `publish_page = true`; interactive runs leave it `false` and upload nothing |
| Run time | about 40 seconds for all three tasks |
| Alerts | failure email to the job owner |

If the tests fail, nothing is scored or published. The notebooks install `lightgbm` and `folium` themselves when the compute does not have them.

### The warnings page

`warnings.html` is a mock warning system for Citi Bike operations, built by the same run. For every station it forecasts the bikes and the open docks one and two hours ahead, averaging two signals: how fast the count changed over the last two hourly updates, and the median change at this hour on earlier days (weekdays and weekends apart once there are three of each).

| Map | Symbol | Meaning |
|---|---|---|
| Bikes (left) | black diamond | no bikes now |
| | red | depleted within 1 hour |
| | yellow | depleted within 2 hours |
| | green | enough bikes |
| Docks (right) | solid blue | full now: no dock to return a bike |
| | blue ring | full within 2 hours |
| | green | open docks |

Gray means the station is not operating. Under the maps, one list per warning names the stations, with a request for each: bikes to send and by when, or bikes to take away and the nearest station with open docks. The lists open and close by clicking their titles. On both pages, clicking an item in a map's key shows only those stations, a click anywhere on the map shows all of them again, and clicking a station (or a line in a list) shows its week in the chart. The forecast rules are in `production_common.py` and tested in `4_edge_case_tests`.

### The G on the pages

**Banner.** Green when the G runs normally in Greenpoint, amber for service changes there, red for a suspension, gray when the MTA feed did not answer. An alert that lists Greenpoint stops decides by its stops. An alert that names the G with no stops is read from its text (`alert_place`): a Greenpoint station named means Greenpoint; a station south of Bedford-Nostrand Avs, or another line such as the F named next to the G, means the south end, where riders keep the F, so it does not change the banner. "Court Sq-bound" is a direction, not a place.

**G service news.** A box on the warnings and news page (`warnings.html`, "Warnings and News" in the link bar), under the warning lists. It opens and closes with a click on its title, like the warnings block above it, and has three parts that open and close the same way ("Now" opens by itself when there is an alert):

| Part | Source | Notes |
|---|---|---|
| Now | MTA alerts feed, read when the page is built | every G alert running at that moment |
| Coming up | the same feed, the next 2 weeks (a rolling window, so the page keeps working with no date to update) | planned work, with the nights or days and times on one line |
| Past | `logs/g_status.csv` | runs of hours with a suspension or changes in Greenpoint since the monitor started; times rounded to the hour |

The feed drops an alert once it ends, which is why the past comes from our own log. Each alert says whether it is on the Greenpoint segment (the study) or the south end shared with the F, shows the lines as colored badges, and opens the full MTA text under Details. If the feed does not answer, the box says so and the page is still built.

**History chart.** Besides the expected trips of the two groups:

| Mark | Meaning |
|---|---|
| Red band | hours logged with the G suspended in Greenpoint (in the legend) |
| Blue dots along the top | hours with rain, from the precipitation the model used; bigger dots mean more rain, hover for the mm |
| Dotted lines, off until clicked in the legend | bikes taken at each group, seen in the hourly snapshots |

Bikes taken counts a station only when, from one hour to the next, its bikes go down and its open docks go up by the same number. That leaves out stations that drop out of the feed and bikes pulled for repair, when bikes and docks fall together. A bike taken and another returned in the same hour cancel, so the count is a floor, well below the real trips: read it for when riding rises or falls. Station charts show the red bands and rain dots too, except at shared F/G stations, where riders keep the F.

## Where things live

| What | Where |
|---|---|
| Code in production | Databricks workspace folder `Production` of the job owner (a copy of this folder) |
| Prediction log | `logs/predictions.parquet` in that workspace folder: one row per station per scored hour |
| G status log | `logs/g_status.csv` in that workspace folder: one row per run |
| Pages, public | `https://cuny-sps-citibike-archive.s3.amazonaws.com/contributions/team-2/public/index.html` (and `warnings.html` beside it): readable by anyone |
| Pages, team copy | `s3://cuny-sps-citibike-archive/contributions/team-2/monitor/index.html` and `warnings.html`: private, linked to each other with signed links |
| Public link | https://cuny-sps-citibike-archive.s3.us-west-2.amazonaws.com/contributions/team-2/monitor/index.html |
| AWS key | Databricks secret scope `team2-aws` (keys `aws-access-key-id`, `aws-secret-access-key`); never in a file |

The public link works once the `contributions/team-2/monitor/` folder is made publicly readable.

## The model

A LightGBM model with a Poisson objective, the same as stage 4 of the analysis, refit without the four week baseline (`log_baseline`), because that input needs monthly trip files and cannot be built live. Every input can be built for the current hour: station, hour of day, day of week, weekend, holiday, temperature, precipitation, capacity and location.

| Predictor | Test RMSE (Aug to Sep 2026) |
|---|---|
| Four week baseline | 2.863 |
| LightGBM, stage 4 | 2.668 |
| LightGBM, live | 2.626 |

Trained on normal service hours from January to September 2026, with closure hours left out. On average it predicts about 5% low, mostly at the busiest hours. Saved in LightGBM's text format so it loads on any Python version.

## Evaluation on unseen months

`5_production_evaluation.ipynb` scores the live model on every hour of October and November 2026, two months it never saw, and compares the predictions with the actual trips. November 16 to 30 is the course production window. It is not part of the hourly job: it runs once on a PC with the two trip files downloaded (commands at the top of the notebook), and its results are saved in `evaluation/`. December trips are published in early January, so the live log from December 8 on can be scored the same way then.

| Period, normal service hours | RMSE | Bias |
|---|---|---|
| October | 2.728 | 14.5% low |
| November 1 to 15 | 2.466 | 12.3% low |
| November 16 to 30 (production window) | 2.078 | 5.1% low |
| October and November | 2.534 | 12.4% low |
| August to September test | 2.632 | 5.6% low |

* Accuracy holds on new months, but the model runs low: October and early November drew more riders than the January to September data implies.
* The worst day is Thanksgiving (November 26), when riding came in at 28% of the expected level; the training data has no Thanksgiving.
* On the 8 Greenpoint closure nights (October 12 to 15 and November 2 to 5), trips near the G rose 14% relative to the comparison stations, and came out ahead on 7 of 8 nights (6 of 7 counting full nights only, since Columbus Day cuts October 12 short). That direction matches the analysis, at the edge of statistical significance.

## Station groups

| Group on the page | Stations | Definition | Role |
|---|---|---|---|
| Near the G | 46 | within a quarter mile of a G stop on the Greenpoint segment (Court Sq to Bedford-Nostrand Avs) | what the study is about |
| Comparison stations | 48 | along the G, up to 0.9 miles from a stop, not next to the segment | reference group |
| Far control stations | 59 | 3 to 9 miles away | shown for context; dropped from the analysis after a failed placebo check |
| Shared F/G stations | 51 | within a quarter mile of the G stops shared with the F or A/C, Hoyt-Schermerhorn Sts to Church Av | availability only, no estimate |

## Reliability

* Feeds are fetched with up to 3 attempts.
* MTA feed down or unreadable: the G status is `unknown`, the page shows a gray banner, and the run continues.
* Weather hour missing: the nearest hour within 3 hours is used and recorded in the log (`weather_note`).
* GBFS feeds down: the run fails, because there is nothing to show without stations.
* The page shows a yellow warning in the reader's browser when its last update is more than 2 hours old.
* MTA feed down when the page is built: the news box says so and the page is still published.
* `4_edge_case_tests` runs 87 cases before every run: 16 G status, 33 G alerts on the page (where an alert is, the alert schedule, alert text, past interruptions, bikes taken), 5 weather, 33 warnings forecast.

## Running and testing locally

Notebooks 2, 3 and 4 run on a PC with the project data. The paths at the top of `production_common.py` switch between the PC and Databricks automatically.

```text
python run_hourly.py
```

runs the tests, the scorer and the page in a Jupyter kernel named `gtm`, and writes `logs/runner.log`. Register the kernel once from the Python that has the project packages:

```text
python -m ipykernel install --user --name gtm
```

## Changing the code

1. Edit and test on the PC with `run_hourly.py`.
2. Import the changed files into the Databricks `Production` folder (the next hourly run uses them).
3. Commit the same files here.

To retrain the model, run `1_train_live_model.ipynb` on the PC and copy `models/` to Databricks and here.

## Incident log

| When | What happened | Fix |
|---|---|---|
| Dec 8, 05:05 to 08:05 | `score_live` failed with `KeyError: 'alert type'` when the MTA feed had no G alerts at all; the empty alerts table lost its column types | fixed column types; G status logic moved to `production_common.g_status` with edge case tests; hours 05:00 to 07:00 are missing from the log |
| Dec 8, 11, 12 and 16 | the banner showed "G service changes in Greenpoint" for F/G incidents in south Brooklyn (Bay Pkwy, Smith-9 Sts to Church Av, 15 St-Prospect Park, Carroll St): the alerts named the G with no stops, and every such alert counted as Greenpoint | `alert_place` reads the alert text; the page also corrects the hours already logged, so the past list and the chart hover read right |

## The notebooks folder

```text
notebooks/analysis/   data preparation and the demand analysis behind the model (with PDFs)
notebooks/proposal/   the project proposal
notebooks/sandbox/    the Databricks data pipeline (stages 0 to 4); its own readme explains it
```
