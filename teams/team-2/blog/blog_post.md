# Did Closing the G Train Push Riders onto Citi Bike?

### A counterfactual demand model, an hourly pipeline on Databricks, and eight closure nights in Greenpoint

## The Question

Greenpoint's two subway stations, Greenpoint Av and Nassau Av, are served only by the G. When the MTA suspends the G between Court Sq and Bedford-Nostrand Avs, overnight or for a weekend of signal work, riders get a shuttle bus. Our hunch was that some of them take a Citi Bike instead.

That matters to two groups. Citi Bike operations staff decide where to move bikes and when to clear full docks. Transit planners want to know how much a bike network picks up when a subway segment goes dark. The stations near the closed stops are also already constrained: between August 21 and October 1, 2026, Greenpoint stations reported zero open docks in 14.6% of weekday snapshots, against zero bikes in only 1.6%. Extra riders arriving there could find nowhere to return their bikes.

So the question was: **during a confirmed G suspension, do Citi Bike departures near the affected stops rise above what normal service would predict, relative to similar stations nearby?**

A before/after comparison doesn't answer that. Demand swings with season, weather, weekday and hour far more than a closure is likely to move it. We needed a credible estimate of what would have happened with the G running.

## Data & Pipeline

We combined five sources:

- **Citi Bike trip history:** about 63.5 million trips from 15 monthly files (May–September 2024 and January 2026 onward), counted into departures per station per hour.
- **Station status:** 29.6 million GBFS snapshots of bikes and docks available, August 21 to October 1, 2026.
- **Weather:** hourly temperature and precipitation from the Open-Meteo archive.
- **MTA data:** service alerts, hourly ridership at the G stations, and the live alerts feed.
- **MTA Weekender notices:** the planned-work announcements, read weekend by weekend.

The notices mattered most. The machine-readable alert archive we pulled ended on August 11, 2026, so it couldn't tell us when the G actually stopped. We read the notices by hand and found 13 confirmed 2026 weekends with no G through Greenpoint. MTA ridership backed them up: whenever ridership at Greenpoint Av and Nassau Av dropped to near zero, it was inside a notice window.

Everything runs on Databricks. The data work is a medallion pipeline of numbered notebooks:

1. **Bronze:** raw files loaded into Delta tables unchanged.
2. **Silver:** cleaned trips, hourly demand and station status, weather, G stops and closure windows.
3. **Gold:** a station-by-hour modeling panel with outcomes, weather, calendar features, closure flags and train/validation/test splits, about 1.49 million rows across 153 stations.

A separate production job fires at five past every hour. It starts with 54 edge-case tests on the feed-parsing logic; if any fail, nothing is published. It then reads the live G status, scores the model for the current hour, logs the predictions, and publishes two pages to S3:

- a **monitor page** showing expected demand and the G status;
- a mock **warnings page** that flags stations likely to run out of bikes or docks within two hours.

Between December 11 and 20 the job ran 238 times without a failure, at about three minutes a run.

## Methodology & Key Decisions

**Three station groups.** We grouped stations by distance to the affected segment:

| Group | Stations | Definition |
|---|---:|---|
| Near the G | 46 | within ¼ mile of an affected G stop |
| Comparison | 48 | along the G corridor, up to 0.9 mile away, not next to the segment |
| Far control | 59 | 3 to 9 miles away |

Stations near stops the G shares with the F or A/C are left out: riders there have other trains.

**A counterfactual model trained only on normal service.** The model predicts hourly departures at each station *as if the G were running*. Every closure hour was removed from training. If the model saw disrupted hours, it would learn the effect we were trying to measure. During a closure, the gap between actual and predicted departures is the signal.

**Why LightGBM with a Poisson objective.** Departures are counts, and badly overdispersed: the variance-to-mean ratio across station-hours was 7.6, and 28% of station-hours had zero departures. Our first Poisson regressions overpredicted July by about 10%, partly because a log-linear model extrapolates temperature effects past the January–June training range. Gradient-boosted trees don't extrapolate that way, since predictions stay flat outside the observed range, and they learn station × hour interactions directly. We used LightGBM with a Poisson objective, learning rate 0.05, 63 leaves, at least 50 rows per leaf and 80% row and column subsampling. We trained on January–June 2026, early-stopped on July, and tested on August–September.

**The feature we had to drop.** Our best analysis model (stage 4) included a four-week baseline: each station's average departures at the same hour over the previous four weeks. It's a strong feature, but it comes from monthly trip files published weeks late, so it can't be computed for the current hour. The live model drops it and keeps only inputs available at scoring time: station, hour, day of week, weekend and holiday flags, temperature, precipitation, dock capacity and location.

Dropping it didn't hurt accuracy on the August–September test set:

| Predictor | Test RMSE | Mean predicted (actual 3.255) |
|---|---:|---:|
| Four-week baseline | 2.863 | 3.198 |
| LightGBM, stage 4 (with baseline) | 2.668 | 3.249 |
| LightGBM, live (no baseline) | **2.626** | 3.078 |

The cost showed up as bias. The live model predicts about 5% low overall, and about 10% low in the busiest hours (8:00 and 17:00–19:00 on weekdays).

![Mean departures by hour of day, actual vs. live model, August–September 2026](figures/nb1_hourly_profile.png)

**A control group that failed its own test.** The far control stations were meant to be the reference. On weekends with no closure, near-the-G demand relative to them should come out near 1; it came out at 1.34. Those stations carry under one trip per hour, and the stage 4 model overpredicted them by about 21%. We dropped them from that analysis and used the comparison stations instead.

## Key Findings

**1. On weekends, the stage 4 analysis found a small shift.** Across four closure weekends in the August–September test months, departures near the G relative to comparison stations averaged 1.031, against 1.006 on eight placebo weekends: about 2.5%. All four closure weekends were above 1, but the shift was about the size of normal weekend-to-weekend variation (one-sided Welch's t p = 0.068; permutation p = 0.065). So we treated it as a hint.

**2. On months it never saw, the model held up on error but ran low.** We scored the live model on every hour of October and November 2026:

| Period (normal service hours) | RMSE | Bias |
|---|---:|---:|
| Aug–Sep test | 2.632 | 5.6% low |
| October | 2.738 | 15.0% low |
| November 1–15 | 2.472 | 12.9% low |
| November 16–30 (production window) | 2.083 | 5.8% low |
| October and November | 2.542 | 12.9% low |

RMSE flatters the later months, since smaller winter counts carry smaller errors. Bias is the more honest number: autumn riders came out in greater numbers than the January–September data implied. The worst day was Thanksgiving, when riding came in at 28% of the expected level. The training data has no Thanksgiving.

![Daily departures, actual vs. expected, October–November 2026](figures/fig1_daily_actual_vs_expected.png)

**3. The two groups we compare are biased in the same direction.** In the production window the model ran 3.5% low near the G and 8.3% low at the comparison stations. The gap isn't zero, but the closure effect below compares each group with its own normal nights, which cancels a steady per-group bias.

**4. Overnight closures showed a clearer effect.** October and November held two weeknight closures of the Greenpoint segment, October 12–15 and November 2–5, 22:00 to 04:00, for eight nights in total. For each group we compared actual vs. expected trips on closure nights with the same clock hours on the other Monday–Thursday nights:

| Group | Closure nights (actual / expected) | Other weeknights (actual / expected) |
|---|---:|---:|
| Near the G | 1.068 | 0.958 |
| Comparison | 0.961 | 0.984 |

Relative to the comparison stations, departures near the G rose **14.1%** on closure nights. They came out ahead on 7 of 8 nights (sign test p = 0.035), or 6 of 7 if we drop the Columbus Day night that was cut to four hours (p = 0.06).

We then ran two robustness checks:

- **Placebo:** we treated each of the 27 normal weeknights as if it were a closure. Near the G came out ahead on 48% of them, about a coin flip, as it should be. A permutation test drawing 10,000 random sets of eight normal nights gave p = 0.003.
- **Second control:** against the far control stations the effect was +24.4% (p < 0.001), though that control is much noisier night to night.

Both controls point the same way. There's a catch with those p-values, though: the four nights of each closure share weather and the same week, so they aren't independent draws. Read them as optimistic.

![Closure effect night by night: normal weeknights vs. closure nights, against both controls](figures/fig2_closure_nights_vs_placebo.png)

**5. The groups look alike, which is why a gap shows up.** Hour by hour, actual trips near the G correlate at 0.98 with the comparison stations, and still at 0.93 after removing each group's weekly day-and-hour profile. What remains correlates at −0.41 with hourly rain, so weather hits both groups in the same hours. Groups that move this closely on normal nights make a closure-night gap easy to see. One side effect: the model's *expected* curves correlate at 1.00, so the monitor makes the groups look more alike than they really are.

**6. The monitor is live, and it has already logged a closure.** The hourly job has logged predictions for 204 stations since December 8, 2026: 305 of 308 hours through December 20. The three missing hours came from a feed-parsing bug on the first morning, since fixed and covered by a test. The monitor read the G as suspended for 14 hours, all on two nights, December 14–15 and 15–16, 22:00 to 04:00, on the same Greenpoint segment. In a typical hour, about 10 stations had no bikes and about 20 had no open docks, with up to 37 full stations in one hour. Full docks are still a bigger problem than empty racks.

![The monitor's 7-day chart: expected trips per hour, with the December 14–16 closure nights shaded](figures/monitor_page.png)

## Limitations & Next Steps

- **Few events.** The overnight result rests on eight nights in two closures, and the weekend result on four weekends. Every closure the monitor logs adds evidence.
- **Two effects, two designs.** About +2.5% on closure weekends and about +14% on closure nights aren't directly comparable: they differ in hours, season and method. One plausible reading is that the effect is concentrated at night, when the shuttle bus is the only alternative, but we haven't tested that directly.
- **The model runs low on new months.** The fix is to retrain as trip files arrive, which we rehearsed with a champion/challenger check. A challenger retrained through October scored RMSE 2.205 on November with 4.6% low bias, against 2.296 and 9.9% for the live model. Under our rule (lower RMSE, and bias no further from zero), it would replace the live model. For the course results we kept the live model and saved the challenger separately.

![November 2026: actual trips vs. champion and challenger, with bias by station group](figures/fig5_champion_challenger.png)

- **Holidays.** Thanksgiving and Christmas aren't in the training data.
- **One weather cell.** Every station uses the same Open-Meteo grid cell, so a local shower is invisible to the model.
- **Arrivals and docks.** We modeled departures only. Given how often Greenpoint stations fill up, arrivals during closures are the obvious next target.
- **Scoring the live log.** December trips are published in early January. Scoring the monitor's own log against them will be the first real test of production predictions, and it adds the December 14–16 closure nights to the eight we have.

## Links & Credit

This project was built by **Team 2** for DATA 622 (Machine Learning in Production) at CUNY SPS, using the class Databricks workspace and the shared Citi Bike data pipeline.

- Live monitor: https://cuny-sps-citibike-archive.s3.amazonaws.com/contributions/team-2/public/index.html
- Code and notebooks: https://github.com/cuny-sps-datascience/citibike-data-pipeline/tree/main/teams/team-2
