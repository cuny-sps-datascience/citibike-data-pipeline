# Choosing the live model: rules fixed before the results (APPROVED by Robert, December 4, 2026)

**Approved by Robert** ("Approve all four", December 4, 2026, about 01:40 UTC, before any live result existed). These rules are fixed: the choice cannot follow noise.

## 1. What is compared
- **Methods (six):** low-count rule, submitted logistic regression, boosting version 1 (approved and registered as `champion`), birth–death, boosting with July trip profiles, boosting with nearby stations.
- **Bikes and open docks are compared separately.**
- **Same intervals, same stations:** every method scores the same eligible stations at the same 15-minute decision times and gives five alerts each, so the comparison is paired.

## 2. Measure
- **Primary:** true positives, meaning alerts whose station ran out within the hour. Because every method sends the same number of alerts, more true positives means both higher recall and higher precision.
- **Reported alongside:** recall (true positives ÷ known shortages), precision (true positives ÷ alerts with known outcomes) and unknown alerts in their own column. Unknown outcomes are never counted as hits or misses.

## 3. Data window
- **Included:** every scored interval from 6:30 a.m. to 7:15 p.m. New York with a settled outcome, from Friday, December 4 through the end date (decision A).
- **Excluded only by pre-set rule:** intervals the task itself marks `missed`, `stopped` or `budget_skip`. No other day or interval is dropped after the results are seen.
- **No changes during the window:** no retraining, re-weighting or threshold change on live data. The protected October 5–11 test rows are not used.
- **Interim reports are descriptive only.** Looking at them never ends the window early or changes these rules.

## 4. Decision rule
1. **The default is boosting version 1.** It is the approved, registered model, and a tie goes to it.
2. **Each other method is compared with boosting version 1** on the difference in true positives, outcome by outcome.
3. **Uncertainty** comes from resampling whole days (a day-level bootstrap with 10,000 resamples). Within a day, the same station often stays empty for several intervals, so single alerts are not independent. The daily MLflow results give the per-day counts needed.
4. **A method replaces boosting version 1 for an outcome only if** its 99% interval for the true-positive difference is entirely above zero for that outcome. The 99% level, rather than 95%, allows for five methods being compared with the default.
5. **If nothing passes,** boosting version 1 stays, and the write-up reports the differences and intervals as "no difference detected over N days".
6. **If the low-count rule beats boosting version 1** under rule 4, that is reported as a finding. The model choice then goes back to Robert rather than switching to the rule automatically.

## 5. Choices (approved by Robert: all four suggestions)
- **A. End date: Friday, December 11** (the last New York day included) (8 days, about 416 scored intervals per outcome). Both S3 prefixes are kept until mid-December.
- **B. One model per outcome.** They are already separate models, and in development the methods ranked differently for bikes and open docks.
- **C. Confidence level: 99%.**
- **D. Weekend days are included.**

## 6. How many days can separate the methods (rough estimate)
| Comparison | Gap in development (Sep 28–Oct 4) | Days needed (independent alerts) | Days needed (allowing for repeated shortages at the same station) |
|---|---|---|---|
| Boosting v1 vs low-count rule | bikes +239, open docks +477 (about 8 points of shortages) | about 2 | about 6 |
| Boosting v1 vs July trips or nearby stations | bikes +19 to +37, open docks +67 to +72 (about 1 point) | about 33 | about 100 |

Assumptions: about 100 shortages per outcome per live day; 30% (large gap) or 12% (small gap) of shortages caught by only one of the two methods; a three-fold variance increase in the clustered column. The shortage rate comes from development (1.5 bike and 2.7 open-dock shortages per poll over 2,004 polls) and the November 28 live window (2.9 and 1.2 per poll over 48 polls). December may well be quieter.

**What this means:**
- **Large gaps:** eight days should show whether the fitted models beat the low-count rule.
- **Small gaps:** eight days cannot separate boosting version 1 from its July-trip and nearby-station variants. Unless a variant does far better live than in development, rule 5 applies and boosting version 1 stays.
- **The November 28 window:** it showed the low-count rule slightly ahead for bikes, which is a reminder that short windows can reverse a development result.

## 7. Selection notebook
A read-only notebook (new file) would read the daily MLflow runs from the live experiment, apply sections 3 and 4, and print one table per outcome: true positives, recall, precision, unknown alerts, and each method's difference from boosting version 1 with its interval. It would run once after the end date. Its interim readout would follow section 3: descriptive only.
