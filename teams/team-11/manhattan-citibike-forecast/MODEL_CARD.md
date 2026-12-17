# Model card for the Manhattan Citi Bike forecast

Farhod Ibragimov · DATA 622

## Model version and compute

The hourly job serves **Tweedie XGBoost with a decaying weather-adjusted correction**. The deployed bundle is `tweedie-databricks-benchmark-dec03`, first used for the December 5, 2026, 03:00 Eastern forecast origin. Its settings are XGBoost 3.2.0, 150 trees, maximum depth 6, learning rate 0.1, and Tweedie variance power 1.5.

| Stage | Where it ran |
|---|---|
| Original Poisson training | Databricks serverless GPU |
| Baseline reproduction and model experiments | Local NVIDIA RTX 4080 Laptop GPU |
| Fit of the currently deployed Tweedie bundle | Databricks serverless CPU |
| Hourly scoring | Databricks serverless CPU |
| Scheduled fits for new trip releases | Databricks serverless GPU, one A10 with XGBoost set to CUDA |

## What goes into a forecast?

The model uses dock code, New York local hour, weekday and month, forecast horizon, forecast temperature and precipitation, dock coordinates, subway distance, and a demand cluster. The subway distance is the shortest great-circle distance among stops linked within 100 meters. If there is no linked stop, the distance stays missing.

The cluster lookup groups docks by **when rentals happen**. Each actual dock-hour is counted once before averaging rentals by weekday and hour. Each dock’s weekly profile is divided by its sum, then Ward hierarchical clustering groups the profiles into eight clusters. The lookup comes from training rows only. New docks can be scored with a missing cluster, wich keeps them in the forecast when they pass the live dock checks.

After scoring, a dock- and horizon-specific correction adjusts the prediction based on how recent actual trips compared with what an earlier model expected for that month’s weather and calendar. The live bundle uses the May profile and halves its adjustment weight for every 30 days since that month ended. [Training code](training/04_retrain_tweedie_benchmark.py) · [Feature experiment](training/compare_forecast_features.py) · [Scoring code](training/tweedie_scoring.py)

## Intended use

The model forecasts expected departures from an eligible Manhattan Citi Bike dock at one, two, and three hours ahead. The dashboard is for looking at near-term rental activity and comparing forecast errors after trips come out. A value of 2.7 means about 2.7 expected rentals at that dock within the target hour. Bike availability, arrivals, and the effect of a subway disruption are separate questions.

## Training and evaluation data

Training used Manhattan dock-hour trip counts and archived forecasts available at each simulated origin. Training origins ran from August 10, 2024 through April 30, 2026 UTC. The October replay used the frozen local candidate, while the June figures below use the Databricks fit.

| Dataset | Distinct docks | Forecast rows |
|---|---:|---:|
| Training | 746 | 30,503,724 |
| May validation | 676 | 1,491,894 |
| June holdout | 680 | 1,429,231 |
| October replay with matched actuals | 676 | 1,470,467 |

The training count covers the full historical period. Live coverage changes hour to hour. The December 7, 2026, 6:00 p.m. Eastern batch covered **670 eligible docks**, with **2,010 forecasts** across three horizons. [Datasheet](DATASHEET.md)

## Metrics and results

MAE is used as the main selection measure. RMSE puts more weight on big misses. Signed bias is total predicted minus total actual, divided by total actual. A negative value means the forecast gave too few rentals in total.

| June horizon | Scored rows | Tweedie MAE | Tweedie RMSE | Tweedie bias |
|---|---:|---:|---:|---:|
| 1 hour | 476,425 | 2.6866 | 4.6900 | −6.14% |
| 2 hours | 476,411 | 2.6925 | 4.7051 | −6.07% |
| 3 hours | 476,395 | 2.7003 | 4.7203 | −5.94% |

The average across horizons was **2.6931 MAE**, compared with **2.8934** for the original Poisson model. Mean RMSE went from **5.1125 to 4.7051**. In October the frozen local Tweedie candidate with decay had **2.4682 MAE**, compared with **2.6556** for saved Databricks Poisson predictions. [June evaluation code](training/05_evaluate_tweedie_correction.py) · [October metrics](results/october-replay-comparison.csv)

## Limits and monitoring

These scores describe completed trips under the dock and weather coverage in the evaluation. June was still low in total, and accuracy on docks absent from training is less certain. The hourly weather forecast is taken from one point in Manhattan. Empty docks can limit observed departures, and the monthly file delay means live errors can only be measured after matching actuals arrive.

The daily release check evaluates previously issued forecasts by model ID as actuals arrive. When there are enough matching hours, the retraining task fits a candidate and compares it with production on held-out hours. A small GPU fit confirmed CUDA and access to the training view. On December 7, 2026, the forecast table still showed the December benchmark serving, and the release log had no completed training entries. Candidate promotion is a separate decision. [Runbook](RUNBOOK.md) · [Model Cards for Model Reporting](https://arxiv.org/abs/1810.03993)
