# Results

We asked whether rain and temperature improve hourly station forecasts of Citi Bike trip starts when we only use weather that is known at forecast time. They do, by a modest amount.

## Day-ahead

With the evening HRRR forecast (00 UTC cycle), adding rain and temperature lowers mean Poisson deviance by 6.2% (0.071 per station-hour, 95% interval 0.053 to 0.089). Hourly MAE falls 4.8% and station-day MAE 19%, about 2 trips per station per day. The numbers cover four test windows, 362 days and 650 stations, with the model trained on forecast weather.

With perfect (observed) weather the gain would be 8.5%, so the forecast keeps 73% of it (66% to 80%): 88% in winter and 30% in summer, when HRRR misses convective rain. Over 94 rolling weeks from January 2025 to October 2026 the share kept is 72% (67% to 77%).

These are averages over all hours, dry and wet. Split by the rain that actually fell in the target hour (day-ahead model, deviance against the no-weather model). Dry hours are 94% of all hours, light rain 5.2%, moderate 0.8% and heavy 0.2%. Dry hours improve 3.3%, light rain 31%, moderate 44% and heavy 24% (wide interval, 34 days).

![No weather against weather model by rain](figures/m0_vs_m3_by_rain.png)

Heavy rain gains less than moderate rain because the HRRR forecast often misses or underestimates intense rain; with observed weather the heavy-rain gain is 72%.

The wet hours are about 6% of all hours but supply about half of the total gain. We did not separate the dry-hour gain into temperature and recent rain. The wet-hour numbers are higher than what a forecast of rain alone would give, because they condition on rain that fell, and the forecast misses some of it.

A single city-wide weather multiplier on the no-weather model got 89% of the station-level gain with observed weather. We use the station-level model.

## Nowcast

We checked the hourly product (leads 1 to 6) on three weeks: 12 to 18 January, 13 to 19 July and 12 to 18 October 2026, every third issue hour, about 580 stations. It keeps 85% of the observed-weather gain, with a wide interval (60% to 155%), so we cannot say it does better than the day-ahead model. The pipeline runs end to end and uses nothing from after the issue hour. One issue hour for 580 stations and six leads takes about 0.5 s and 1.04 GB of memory. The check assumed each HRRR cycle is available at its nominal time, but NOAA publishes it 1 to 1.75 hours later.

## Other findings

- Precipitation type adds nothing once rain amount and temperature are in the model (difference -0.0002, interval -0.0023 to +0.0017).
- Five outage days are dropped from training and evaluation.
- The tuned LightGBM settings change the weather gain by less than 0.001 compared with the defaults.

## Live demand estimate

In production the demand lags cannot come from the monthly trip files, so they come from the 5-minute station-status feed, scaled to trip starts (see [data_pipeline/](../data_pipeline/README.md)). We checked how much this costs on 14 days, 18 to 31 October 2026 (571 stations, no rain on any of the days). The status counts came from the course's weekly status export, which starts on 21 August. The scale factors were fitted on 21 August to 30 September only, and the models were the same in both columns. Estimated starts were 1.007 times the true starts in total, and station-hour values correlate at 0.91.

| Mean Poisson deviance | True lags, no weather / weather | Estimated lags, no weather / weather | Cost for the weather model |
|---|---|---|---|
| Day-ahead | 1.237 / 1.182 | 1.301 / 1.247 | +5.5% |
| Nowcast | 1.231 / 1.173 | 1.322 / 1.244 | +6.1% |

The weather gain stays with estimated lags: 4.1% for the day-ahead model and 5.9% for the nowcast. The weekly training on true trips plus estimates for the newest weeks was not refit and scored. The scoring code for this check is not part of this package.

