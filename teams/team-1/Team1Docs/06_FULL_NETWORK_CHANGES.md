# Full-network version: what changed (Nov 26, 2026)

Responds to the professor's feedback: cover all stations, train and evaluate at scale, measure runtime and cost. Builds on Maxfield's full-station commit (21dd8fd).

## Changes
- **Scope switch** at the top of 02, 03, 06 (and 10, 11, 12): `mvp` (default, unchanged, live schema `workspace.citibike`) or `full` (outputs and separate models in `workspace.citibike_full`). Jobs never set it, so 01/04/05 and DockCast are unaffected.
- **Full selection:** every station with ≥ 90% coverage in the training period that is in the live feed. Station groups = event-rate tertiles (low / mid / high).
- **Split fixed in 02** before station selection and saved; 03 reads it, so selection never sees the test weeks.
- **Priors counted in Spark** on all training rows (plus per 7-day fold for out-of-fold); the pandas sample is used only for model fitting.
- **Evaluation:** all validation/test rows up to 1.5M per split; above that, a deterministic sample of whole station-days.
- **06:** episode lengths computed in Spark; transition metrics use the test week only; charts adapt to the tiers.
- **Runtimes:** per-step seconds appended to `run_timings` (cost evidence).

## Fixes on top of the first full-station commit
1. Live-feed filter now reads the project's live table (with a fallback).
2. Station groups are event-rate tiers, so results by group stay meaningful.
3. Evaluation is complete or a deterministic station-day sample (instead of a 300k cut that changed between runs).
4. Priors are counted on all training rows, not thinned by sampling.
5. Tested end to end in both scopes.

## Verification (local Spark, synthetic 60 stations × 28 days)
- MVP scope reproduces the previous code exactly (model comparison max difference 2e-13; priors identical).
- Spark priors, out-of-fold priors and episode lengths match the pandas originals exactly.
- Full scope 02 → 03 → 06 runs end to end, including sampling paths and model registration.

## Run order in Databricks
02 (scope = full) → 03 (full) → 06 (full). Then `SELECT * FROM workspace.citibike_full.run_timings`.
