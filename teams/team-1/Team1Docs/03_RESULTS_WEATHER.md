# Results: weather experiment (09_weather_experiment, Nov 18, 2026)

- Maxfield's forecast join (`add_weather()`, `08_prepare_weather_examples`, PR #80) is merged. Forecast history starts ~Nov 15, so it covers live days only; this experiment uses `nyc_weather_hourly` (Open-Meteo reanalysis) for the full Aug–Oct window.
- Design: the champion gradient-boosting model trained twice on identical rows (03's split, out-of-fold priors, same hyperparameters, validation-tuned threshold). Weather = last completed hour before t (temperature, wind, precipitation 1 h and 3 h, raining flag). Paired block bootstrap over station-days of the test week, 300 resamples.
- Sanity check: the no-weather run reproduced 03 exactly (empty test PR-AUC 0.881, Brier 0.0114, 82/493 onsets).

| Target | Variant | val PR-AUC | test PR-AUC | test Brier | Brier skill vs persistence | Onsets caught |
|---|---|---|---|---|---|---|
| empty | no weather | 0.864 | 0.881 | 0.0114 | 13.2% | 82 / 493 |
| empty | with weather | 0.867 | 0.882 | 0.0112 | 15.3% | 67 / 493 |
| full | no weather | 0.972 | 0.974 | 0.0312 | 15.2% | 24 / 1,318 |
| full | with weather | 0.972 | 0.974 | 0.0311 | 15.5% | 19 / 1,318 |

| Target | Δ PR-AUC (95% CI) | Δ Brier (95% CI) |
|---|---|---|
| empty | +0.0010 (CI includes 0, upper +0.0035) | −0.00026 (−0.00046 to −0.00009), **significant** |
| full | −0.00004 (≈ −0.0003 to +0.0004) | −0.00009 (−0.00020 to +0.00003) |

- **Conclusion:** weather does not improve ranking for either target. It gives a small, statistically reliable improvement in empty-station probability accuracy (Brier −2.3%; skill 13.2% → 15.3%) and nothing measurable for full. Onset warnings fell (82 → 67) because the tuned threshold moved.
- **Decision:** keep the models without weather in production. A weather model would need live forecasts (Maxfield's collector); revisit once forecast history covers a full train/test window.
- **Limitation:** reanalysis is not available in real time; this answers "is weather predictive at 15 minutes?", not live deployment.
