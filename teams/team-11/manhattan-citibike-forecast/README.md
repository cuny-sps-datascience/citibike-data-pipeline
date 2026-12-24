# Manhattan Citi Bike forecast

DATA 622 · Farhod Ibragimov

I wanted to predict how many rentals each Manhattan dock will get one, two, and three hours ahead. At first I thought most of the work would be picking a model. Then I started joining the data and had to ask two questions first. Which docks were actually open for rentals? And what weather forecast would I have had when I issued that prediction?

## What runs now

Every hour Databricks checks which Manhattan docks are installed, accepting rentals, and reporting recently. It saves a prediction for each eligible dock at one, two, and three hours ahead. The job also saves the weather forecast it used and adds nearby subway alerts as context. A forecast is expected departures. A dock can be open for rentals even when it currently has zero bikes.

I started with Poisson XGBoost. After comparing features and models, I switched the hourly job to Tweedie XGBoost with dock geography, demand clusters, and a weather-adjusted correction wich fades as the trip data gets older. The previous Poisson forecasts are still in the same table. I use `model_id` to see where the switch happened.

## What I can check when the trips come out

Citi Bike posts completed trips in monthly files with a delay. I can make a forecast every hour, but I have to wait for the trip file to know how close it was. There's a daily Databricks job that checks for new files. Once a file is ingested, the job compares the forecasts I already made with the actual departures. If there are enough matching hours to train and test, it also retrains Tweedie and evaluates the new candidate before I decide whether to switch.

The hourly job automatically saves the forecast temperature, precipitation, and the time I fetched them. When the rentals come in, I join the actual counts to that saved weather by dock and target hour. That lets me retrain on the weather forecast I actually had at the time.

## What I found

The Databricks Tweedie model with the correction lowered June MAE from **2.8934 to 2.6931 rentals per dock-hour**. On the October replay, the frozen local Tweedie candidate also beat the saved Poisson forecasts. There is still underprediction, especially in June. I kept that in the results because a good average error and getting the total number of trips right are two different things.

## Where I would start

- [Project report](PROJECT_REPORT.md) has the data, experiments, evaluation, rollout, and Databricks navigation.
- [Weather and subway data release](DATA_RELEASE.md) has the five-table archive, its checksum, and the source it came from.
- [Hourly forecast notebook](jobs/04_live_forecast_versioned.ipynb) has the current Poisson and Tweedie scoring paths.
- [Model experiments](training/compare_forecast_features.py) compares calendar, geography, clustering, and different model objectives.
- [Daily retraining](training/06_retrain_tweedie_on_release.py) starts once a newly ingested file has matching saved forecast rows. The first release-triggered fit is still pending.
- [Databricks dashboard source](manhattan-citibike-forecast.lvdash.json) shows the forecast charts and their data queries.

## Class submission documentation

- Final project write-up ([PDF](DATA622_final_project_writeup.pdf), [HTML download](DATA622_final_project_writeup.html), [Quarto source](DATA622_final_project_writeup.qmd))

- [Model card](MODEL_CARD.md)
- [Datasheet](DATASHEET.md)
- [Production runbook](RUNBOOK.md)
- [Technical write-up](PROJECT_REPORT.md)

The weather and subway archive is included as supporting data. The Manhattan forecast uses its own labeled training rows and live tables. [Original archive code](https://github.com/cuny-sps-datascience/citibike-data-pipeline/commit/e42f6e92928370264c67ac362bf6f0be6eb3592e)
