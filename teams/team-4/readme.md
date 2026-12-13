# Team 4: Will this Citi Bike station run out in the next 30 minutes?

DATA 622, Fall 2026.

Every few minutes Citi Bike reports how many bikes and open docks each of its 2,519 stations has. We use those reports to predict, for a station that has bikes and docks right now, the probability that it runs out of bikes, or runs out of open docks, within the next 30 minutes. We score predictions with log loss, because a dispatcher needs probabilities they can trust, not just a ranking of stations.

Our live map: [stockout predictions](https://cuny-sps-citibike-archive.s3.us-west-2.amazonaws.com/contributions/team-4/public/stockout-predictions.html)

## What runs now

The model is a gradient boosted tree classifier (scikit-learn's `HistGradientBoostingClassifier`), one for bikes and one for docks. It uses the class station features plus the station's location as two numbers, `cell_x` and `cell_y`, each a strip about 1 km wide.

In the class Databricks workspace, two jobs run from the `team-4` branch and write to `citibike_project.team_4`:

* `team-4-train-dev` builds our gold features and trains both models.
* `team-4-dev` scores every station, publishes the map, and redraws the log loss chart under it.

Production in the class workspace started on December 11. Before that, the same notebooks ran in our own Databricks Free Edition workspace, scoring every station every 30 minutes from December 2. The live results below come from that run.

## How well it works

On the same 10 time ordered folds (data from August 21 to November 29), compared with always predicting the base rate:

| Log loss (lower is better) | Bikes | Docks |
| --- | --- | --- |
| Base rate | 0.0931 | 0.1402 |
| Logistic regression | 0.0518 | 0.0740 |
| Our boosted trees | 0.0575 | 0.0746 |
| Boosted trees, live December 2 to 10 | 0.0649 | 0.0552 |
| Base rate, live December 2 to 10 | 0.1210 | 0.1172 |

Live, the trees cut log loss by 46% for bikes and 53% for docks compared with the base rate. That is better than in cross validation, even though the raw bike number is higher. Stockouts were more common in early December (2.6% of polls against 1.9% in training), which makes every model's log loss go up.

The trees did not beat logistic regression in cross validation. They ranked stations better in our earlier tests, but their probabilities were less calibrated, and the grid picked the smallest trees it was offered. We deployed them anyway so our own model runs end to end, and retuning with smaller trees is the first thing on our list.

Final numbers for the full production window (through December 14) will replace the live rows above.

## Weather

Our external dataset is hourly weather from Open Meteo for one point in Central Park. `0-weather-raw-download-team_4` saves the raw monthly files, and `1-weather-silver-team_4` builds `silver_weather_hourly` (2,760 hours, August 21 to December 13).

Weather is not a model feature. Adding it to an earlier gradient boosting model did not help, most likely because every poll in an hour shares the same weather, so there are only about 1,550 distinct weather hours to learn from. We used it instead to check the live predictions: about 8% of them fell in rainy hours, stockouts were less common then (about 1% against 2.5%), and the model already lowered its predictions in rain, though not enough, especially for docks.

## Files in this folder

* `station_features.py`: the class feature functions plus `cell_x` and `cell_y`.
* `3-gold-features-team_4.ipynb`: builds the gold predictors and targets.
* `4-train-treeboost-team_4.ipynb`: trains the boosted trees, compares them with logistic regression on the same folds, and registers both models.
* `5-predict-stations-team_4.ipynb`: scores live stations and publishes the map.
* `4-publish-log-loss-chart-team_4.ipynb`: joins predictions with what actually happened and charts log loss by hour.
* `0-weather-raw-download-team_4.ipynb` and `1-weather-silver-team_4.ipynb`: the weather archive.
* `model_experiments.ipynb`: our earlier experiments (held out week, gradient boosting, weather).

## Running it

The notebooks take `run_mode` (dev or production) and `schema` parameters. In dev nothing is overwritten.

Every notebook that trains or loads the models must use `scikit-learn==1.7.2`, `pandas==2.3.3`, and `skops==0.16.0`. A newer scikit-learn cannot read a model saved by 1.7.2, which stopped our predictions for a day in November.

To rebuild in a Free Edition workspace: load silver with `free_edition_models/1-download-silver-FE`, then run gold, train, and predict from this folder in production mode. For the weather table, run cells 0 to 6 of the raw weather notebook one at a time (the last cell needs the silver table), then the silver notebook.

## What we would do next

* Retune the trees with smaller trees and a lower learning rate.
* Try weather as a feature again, with forecasts instead of observed weather.
* Add the 15 and 60 minute horizons from our proposal.
* Measure performance per stockout event instead of per poll.

## Documentation

Model card, datasheet, runbook, and whitepaper: coming December 18.
