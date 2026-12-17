# Cost update (Nov 1–28, 2026)

Sources: `system.billing.usage` and `run_timings`. Prices are AWS Premium list rates per DBU (Jobs Serverless $0.35, SQL Serverless $0.70, Interactive Serverless $0.75), per a November 2026 pricing guide. Free Edition is not billed; dollar figures are what this would cost on a paid workspace. Default storage is billed separately and excluded from dollars.

## Steady state (Nov 11–26, jobs running)
| Product | DBU/day | ≈ $/day |
|---|---|---|
| Scheduled jobs (collector every 5 min + score/monitor every 15 min) | 79.5 | 27.82 |
| SQL warehouse (DockCast app, queries) | 1.0 | 0.68 |
| Interactive notebooks | 0.5 | 0.40 |
| Predictive optimization (table maintenance) | 0.9 | 0.33 |
| **Total compute** | **~82** | **≈ $29/day ≈ $880/month** |

Month to date: 1,330 job DBUs; ≈ $500 total compute at list prices.

## Key findings
- **97% of compute is the always-on scheduled jobs**, not model training. About 384 runs/day → ~0.21 DBU (~$0.07) per run, mostly per-run serverless start-up.
- **Training is cheap.** A full-network retrain (02 + 03) is ~4.3 minutes of timed compute (02: 47 s for 2,526 stations; 03: 211 s, 4 models on 1.5M rows, scoring 3M rows; reproducible to 0.1 s). Nov 27 (02/03/06 full plus EDA work) used 3.9 interactive DBUs ≈ $3. Retraining every 3 days ≈ $1–3 per run.

## Levers
1. Merge collect + score into one job every 15 minutes, aligned to the grid: ~96 runs/day instead of ~384, roughly 4× lower job cost (needs a check that each time point still has a snapshot within the 10-minute window).
2. Batch the collector (one run pulls several snapshots) or use a continuous job.
3. Scaling live scoring to ~2,300 stations adds model work per run, but per-run overhead dominates; measure per job (`system.lakeflow.jobs`) before switching.
4. The Free Edition daily quota is the practical limit: the jobs alone use ~80 DBU/day.
