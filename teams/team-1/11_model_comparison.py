# Databricks notebook source
# MAGIC %md
# MAGIC # 11 · Feature and model experiments: challenger vs champion
# MAGIC Every experiment changes **one thing** relative to the champion recipe from `03` (gradient boosting on the
# MAGIC current features) and is judged on the **validation week** with a paired block bootstrap over station-days.
# MAGIC The test week is used **once**, at the end, for the single winning challenger.
# MAGIC
# MAGIC | Group | What changes | Question |
# MAGIC |---|---|---|
# MAGIC | **A · Features** | A1 remove redundant features (from `10_eda`) · A2 time-to-empty/full · A3 capacity-scaled momentum + acceleration · A4 neighbouring stations · A5 holidays · A6 station's recent 7-day history · A7 weather | Does the feature help, hurt, or do nothing? |
# MAGIC | **B · Models** | tuned gradient boosting · XGBoost (if installed) · random forest · dedicated onset model · isotonic-calibrated champion | On the best feature set, which learner wins? |
# MAGIC | **C · Decision** | scorecard + promotion rule, then one test-week check | Replace the champion or keep it? |
# MAGIC
# MAGIC **Scorecard (every candidate, both targets):** PR-AUC, Brier, Brier skill vs persistence, onset PR-AUC,
# MAGIC onset recall at the champion's onset precision, expected calibration error (ECE), fit time; and for each
# MAGIC challenger the paired-bootstrap 95% CI of ΔBrier and ΔPR-AUC versus the champion on the same rows.
# MAGIC
# MAGIC **Promotion rule:** a challenger is promoted for a target only if, on validation, ΔBrier < 0 with its CI below 0
# MAGIC **or** ΔPR-AUC > 0 with its CI above 0, and neither of the two gets significantly worse. Then the test week
# MAGIC must confirm the direction. Otherwise the champion stays.
# MAGIC
# MAGIC **Nothing here touches the live system.** New features go to `experiment_rows_v2`, results to
# MAGIC `experiment_results` / `experiment_decision`, models (if promoted) get the alias `challenger`, not `champion`.

# COMMAND ----------

dbutils.widgets.dropdown("scope", "full", ["mvp", "full"], "Station scope")
dbutils.widgets.dropdown("mode", "standard", ["quick", "standard"], "Run size")
import os, sys, json, time, datetime as dt, warnings
os.environ["CITIBIKE_SCOPE"] = dbutils.widgets.get("scope")
sys.path.insert(0, os.getcwd())
import importlib, config as C, citibike_lib as L
importlib.reload(C); importlib.reload(L)
L.init_spark(spark)
import numpy as np, pandas as pd
import mlflow
from pyspark.sql import functions as F, Window
from sklearn.metrics import average_precision_score, brier_score_loss, precision_recall_curve
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.isotonic import IsotonicRegression

MODE = dbutils.widgets.get("mode")
EXP_TRAIN_ROWS = 300_000 if MODE == "quick" else 1_000_000   # same training rows for every experiment
EXP_EVAL_ROWS = 300_000 if MODE == "quick" else 1_500_000    # per split (validation, test), whole station-days
N_BOOT = 200                                                 # paired bootstrap resamples (station-day blocks)
RF_ROWS = 300_000                                            # random forest is slow; fit on a subsample
K_NEIGHBORS = 5
HISTORY_DAYS = 7
HOLIDAYS = ["2026-07-03", "2026-07-04", "2026-09-07", "2026-10-12", "2026-11-03", "2026-11-11",
            "2026-11-26", "2026-11-27", "2026-12-24", "2026-12-25", "2026-12-31", "2027-01-01"]

mlflow.set_registry_uri("databricks-uc")
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/{C.EXPERIMENT_NAME}")
X_ = lambda name: C.fq_out(name)
timer = L.StepTimer("11_model_comparison")
rng = np.random.default_rng(C.RANDOM_STATE)
print(f"scope={C.SCOPE}, mode={MODE}: train rows {EXP_TRAIN_ROWS:,}, eval rows/split {EXP_EVAL_ROWS:,}, bootstrap {N_BOOT}")

# COMMAND ----------

# MAGIC %md ## 1 · Rows: one fixed training sample and fixed validation/test samples for every experiment

# COMMAND ----------

timer.start("select_rows")
split_row = spark.table(C.T["split_config"]).first().asDict()
vs, ts = split_row["val_start_utc"], split_row["test_start_utc"]
emb = dt.timedelta(minutes=split_row["embargo_min"])
fl_all = spark.table(C.T["features_labels"])                 # all grid rows (history features need them)
fl = fl_all.where("eligible = 1")
t = F.col("prediction_time_utc")
parts = {"train": fl.where(t < F.lit(vs - emb)),
         "val": fl.where((t >= F.lit(vs)) & (t < F.lit(ts - emb))),
         "test": fl.where(t >= F.lit(ts))}
n_train_all = parts["train"].count()
t0_prior = parts["train"].agg(F.min("prediction_time_utc")).first()[0]
prior_counts = L.prior_counts_spark(parts["train"], t0_prior, C.PRIOR_OOF_FOLD_DAYS)   # priors from ALL train rows
picked = []
for name, sdf in parts.items():
    cap = EXP_TRAIN_ROWS if name == "train" else EXP_EVAL_ROWS
    s, frac = L.sample_station_days(sdf, cap, C.RANDOM_STATE)
    picked.append(s.select("station_id", "prediction_time_utc").withColumn("split", F.lit(name)))
    print(f"{name}: kept {frac:.1%} of station-days")
keys = picked[0].unionByName(picked[1]).unionByName(picked[2])
timer.stop()

# COMMAND ----------

# MAGIC %md ## 2 · New features (Spark), computed only from data at or before t
# MAGIC | Exp | Feature | Definition (leak check) |
# MAGIC |---|---|---|
# MAGIC | A2 | `min_to_empty`, `min_to_full` | bikes ÷ recent outflow per minute (docks ÷ inflow), using the 60-min change; capped at 240; 240 when not draining |
# MAGIC | A3 | `d_bikes_15_cap`, `d_bikes_60_cap`, `accel_bikes` | changes ÷ capacity; accel = change in the last 15 min − change in the 15 min before |
# MAGIC | A4 | `nbr_fill_mean`, `nbr_d_bikes_15_mean`, `nbr_empty_share`, `nbr_full_share` | the K nearest stations' state **at the same t** |
# MAGIC | A5 | `is_holiday`, `is_offday` | US federal / NYC holidays on the local date; off-day = weekend or holiday |
# MAGIC | A6 | `hist7_empty`, `hist7_full` | the station's empty/full rate over the previous 7 days, using only labels **already observed by t** (label times ≤ t − 15 min) |
# MAGIC | A7 | weather | temperature, wind, rain last 1 h and 3 h, from the last completed hour before t (as in `09`) |

# COMMAND ----------

timer.start("build_features")
base = fl_all.select("station_id", "prediction_time_utc", "eligible", *L.FEATURE_COLS_SPARK, "empty_label", "full_label")

# A6: rolling history over ALL grid rows of the station; window ends 15 min before t (labels known by then).
ts_sec = F.col("prediction_time_utc").cast("long")
w_hist = (Window.partitionBy("station_id").orderBy(ts_sec)
          .rangeBetween(-HISTORY_DAYS * 86400, -C.HORIZON_MIN * 60))
hist = base.select("station_id", "prediction_time_utc",
                   F.avg(F.when(F.col("eligible") == 1, F.col("empty_label"))).over(w_hist).alias("hist7_empty"),
                   F.avg(F.when(F.col("eligible") == 1, F.col("full_label"))).over(w_hist).alias("hist7_full"))

# A4: K nearest stations among the modelled stations (haversine on station_info lat/lon).
st = (spark.table(C.T["std_info"]).join(spark.table(C.T["mvp_stations"]).select("station_id"), "station_id")
           .select("station_id", "lat", "lon").toPandas().dropna())
nbr_pairs = []
if len(st) > K_NEIGHBORS:
    lat, lon = np.radians(st.lat.to_numpy()), np.radians(st.lon.to_numpy())
    dlat, dlon = lat[:, None] - lat[None, :], lon[:, None] - lon[None, :]
    d_km = 2 * 6371 * np.arcsin(np.sqrt(np.sin(dlat / 2) ** 2 + np.cos(lat)[:, None] * np.cos(lat)[None, :] * np.sin(dlon / 2) ** 2))
    np.fill_diagonal(d_km, np.inf)
    nn = np.argsort(d_km, axis=1)[:, :K_NEIGHBORS]
    ids = st.station_id.to_numpy()
    nbr_pairs = [(ids[i], ids[j], float(d_km[i, j])) for i in range(len(ids)) for j in nn[i]]
nbr_map = spark.createDataFrame(nbr_pairs, schema="station_id string, nbr_id string, nbr_km double")
print(f"neighbour map: {len(nbr_pairs):,} pairs; median distance to neighbours "
      f"{np.median([p[2] for p in nbr_pairs]) if nbr_pairs else float('nan'):.2f} km")
nbr_state = base.where("eligible = 1").select(F.col("station_id").alias("nbr_id"), "prediction_time_utc",
                                              "fill_ratio", "d_bikes_15", "is_empty_now", "is_full_now")
nbr = (keys.select("station_id", "prediction_time_utc").join(F.broadcast(nbr_map), "station_id")
           .join(nbr_state, ["nbr_id", "prediction_time_utc"], "left")
           .groupBy("station_id", "prediction_time_utc")
           .agg(F.avg("fill_ratio").alias("nbr_fill_mean"), F.avg("d_bikes_15").alias("nbr_d_bikes_15_mean"),
                F.avg("is_empty_now").alias("nbr_empty_share"), F.avg("is_full_now").alias("nbr_full_share")))

local_date = F.to_date(F.from_utc_timestamp("prediction_time_utc", C.LOCAL_TZ))
out_rate = F.greatest(-F.col("d_bikes_60"), F.lit(0)) / 60.0
in_rate = F.greatest(-F.col("d_docks_60"), F.lit(0)) / 60.0
cap = F.when(F.col("capacity") > 0, F.col("capacity"))
v2 = (keys.join(base, ["station_id", "prediction_time_utc"])
          .join(hist, ["station_id", "prediction_time_utc"], "left")
          .join(nbr, ["station_id", "prediction_time_utc"], "left")
          .withColumn("min_to_empty", F.when(out_rate > 0, F.least(F.col("num_bikes_available") / out_rate, F.lit(240.0))).otherwise(240.0))
          .withColumn("min_to_full", F.when(in_rate > 0, F.least(F.col("num_docks_available") / in_rate, F.lit(240.0))).otherwise(240.0))
          .withColumn("d_bikes_15_cap", F.col("d_bikes_15") / cap)
          .withColumn("d_bikes_60_cap", F.col("d_bikes_60") / cap)
          .withColumn("accel_bikes", F.col("d_bikes_15") - (F.col("d_bikes_30") - F.col("d_bikes_15")))
          .withColumn("is_holiday", local_date.isin(*HOLIDAYS).cast("int"))
          .withColumn("is_offday", F.greatest(F.col("is_weekend"), F.col("is_holiday"))))
v2.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(X_("experiment_rows_v2"))
pdf = spark.table(X_("experiment_rows_v2")).toPandas()
pdf["prediction_time_utc"] = pd.to_datetime(pdf["prediction_time_utc"])

# A7 weather (optional): last completed hour before t.
WEATHER_TABLE = C.fq("nyc_weather_hourly")
WX = ["temperature_c", "wind_speed_kmh", "precipitation_mm", "precip_3h_mm", "is_raining"]
has_weather = spark.catalog.tableExists(WEATHER_TABLE)
if has_weather:
    wx = spark.table(WEATHER_TABLE).select("obs_hour_utc", "temperature_c", "wind_speed_kmh", "precipitation_mm").toPandas()
    wx["obs_hour_utc"] = pd.to_datetime(wx["obs_hour_utc"])
    wx = wx.set_index("obs_hour_utc").sort_index()
    wx = wx.reindex(pd.date_range(wx.index.min(), wx.index.max(), freq="h"))
    wx["precip_3h_mm"] = wx["precipitation_mm"].rolling(3, min_periods=1).sum()
    wx["is_raining"] = (wx["precipitation_mm"] >= 0.1).astype(float)
    wx = wx.rename_axis("obs_hour_utc").reset_index()
    pdf["obs_hour_utc"] = (pdf["prediction_time_utc"] - pd.Timedelta(hours=1)).dt.floor("h")
    pdf = pdf.merge(wx, on="obs_hour_utc", how="left", validate="many_to_one")
    assert (pdf["obs_hour_utc"] + pd.Timedelta(hours=1) <= pdf["prediction_time_utc"]).all()
    print("weather coverage:", round(pdf["temperature_c"].notna().mean(), 4))
else:
    print(f"{WEATHER_TABLE} not found: A7 (weather) is skipped")

# Priors exactly as in 03: all-train for val/test, out-of-fold for training rows.
priors = L.priors_from_counts(prior_counts, C.PRIOR_SMOOTHING_M)
pdf = L.join_priors(pdf, priors)
is_tr = (pdf["split"] == "train").to_numpy()
pe, pf = L.oof_priors_from_counts(pdf.loc[is_tr], prior_counts, C.PRIOR_SMOOTHING_M, t0_prior, C.PRIOR_OOF_FOLD_DAYS)
pdf.loc[is_tr, "prior_empty"], pdf.loc[is_tr, "prior_full"] = pe, pf
pdf["block"] = pd.factorize(pdf["station_id"].astype(str) + "|" + pdf["prediction_time_utc"].dt.strftime("%Y-%m-%d"))[0]
timer.stop(rows=len(pdf))
print(pdf.groupby("split").agg(rows=("station_id", "size"), stations=("station_id", "nunique"),
                               empty_rate=("empty_label", "mean"), full_rate=("full_label", "mean")))

# COMMAND ----------

# MAGIC %md ## 3 · Scorecard and paired bootstrap (helpers)

# COMMAND ----------

tr, va, te = (pdf[pdf["split"] == s].reset_index(drop=True) for s in ("train", "val", "test"))
NOW = {"empty": "is_empty_now", "full": "is_full_now"}

def weighted_ap(y_s, p_s, w, starts):
    """Average precision on pre-sorted (desc) scores with row weights; ties grouped like sklearn."""
    pos_w = np.add.reduceat(w * y_s, starts)
    all_w = np.add.reduceat(w, starts)
    tp, n = np.cumsum(pos_w), np.cumsum(all_w)
    total = tp[-1]
    if total <= 0:
        return np.nan
    prec = np.divide(tp, n, out=np.zeros_like(tp), where=n > 0)
    return float(np.sum(prec * pos_w) / total)

def paired_bootstrap(y, p_new, p_old, block, n_boot=N_BOOT, seed=C.RANDOM_STATE):
    """95% CIs for ΔBrier and ΔPR-AUC (new − old), resampling whole station-day blocks."""
    y = np.asarray(y, float); b = pd.factorize(block)[0]; nb = b.max() + 1
    r = np.random.default_rng(seed)
    counts = np.stack([np.bincount(r.integers(0, nb, nb), minlength=nb) for _ in range(n_boot)])
    se_d = np.bincount(b, (p_new - y) ** 2 - (p_old - y) ** 2, nb); n_b = np.bincount(b, minlength=nb)
    d_brier = (counts @ se_d) / (counts @ n_b)
    sorted_ = {}
    for k, p in (("new", p_new), ("old", p_old)):
        o = np.argsort(-p, kind="stable"); ps = p[o]
        starts = np.r_[0, np.flatnonzero(np.diff(ps)) + 1]
        sorted_[k] = (y[o], ps, b[o], starts)
    d_ap = np.empty(n_boot)
    for i in range(n_boot):
        aps = []
        for k in ("new", "old"):
            ys, ps, bs, starts = sorted_[k]
            aps.append(weighted_ap(ys, ps, counts[i][bs].astype(float), starts))
        d_ap[i] = aps[0] - aps[1]
    q = lambda v: (float(np.nanpercentile(v, 2.5)), float(np.nanpercentile(v, 97.5)))
    return {"d_brier": float(brier_score_loss(y, p_new) - brier_score_loss(y, p_old)), "d_brier_ci": q(d_brier),
            "d_pr_auc": float(average_precision_score(y, p_new) - average_precision_score(y, p_old)), "d_pr_auc_ci": q(d_ap)}

def ece(y, p, bins=10):
    q = np.quantile(p, np.linspace(0, 1, bins + 1)); idx = np.clip(np.searchsorted(q, p, side="right") - 1, 0, bins - 1)
    tot = 0.0
    for k in range(bins):
        m = idx == k
        if m.any():
            tot += m.mean() * abs(p[m].mean() - y[m].mean())
    return float(tot)

def recall_at_precision(y, p, min_precision):
    if y.sum() == 0 or not np.isfinite(min_precision):
        return np.nan
    prec, rec, _ = precision_recall_curve(y, p)
    ok = prec >= min_precision
    return float(rec[ok].max()) if ok.any() else 0.0

def persistence_probs(train_df, eval_df, target):
    rates = L.persistence_rates(train_df, target)
    return eval_df[NOW[target]].map(rates).to_numpy(float)

def scorecard(d, target, p, ref=None):
    """Metrics for one candidate on one split. ref = champion dict (p, onset precision) for matched-precision recall."""
    y = d[f"{target}_label"].to_numpy(float); onset = (d[NOW[target]] == 0).to_numpy()
    pp = persistence_probs(tr, d, target)
    out = {"pr_auc": float(average_precision_score(y, p)), "brier": float(brier_score_loss(y, p)),
           "brier_skill_vs_persistence": float(1 - brier_score_loss(y, p) / brier_score_loss(y, pp)),
           "onset_pr_auc": float(average_precision_score(y[onset], p[onset])) if y[onset].sum() else np.nan,
           "ece": ece(y, p), "prevalence": float(y.mean()), "onset_events": int(y[onset].sum())}
    if ref is not None:
        out["onset_recall_at_champion_precision"] = recall_at_precision(y[onset], p[onset], ref["onset_precision"])
    return out

def X(d, feats):
    return d[feats].apply(pd.to_numeric, errors="coerce").astype("float64")

def hgb(**kw):
    params = dict(learning_rate=0.06, max_iter=400, max_leaf_nodes=31, min_samples_leaf=200, l2_regularization=1.0,
                  early_stopping=True, validation_fraction=0.1, n_iter_no_change=25, random_state=C.RANDOM_STATE)
    params.update(kw)
    return HistGradientBoostingClassifier(**params)

# COMMAND ----------

# MAGIC %md ## 4 · Champion recipe on these rows (the baseline every challenger is compared with)

# COMMAND ----------

BASE = list(L.MODEL_FEATURES)
results, preds, champ = [], {}, {}
for target in C.TARGETS:
    timer.start(f"fit_champion_{target}")
    t_fit = time.time()
    m = hgb().fit(X(tr, BASE), tr[f"{target}_label"])
    fit_s = time.time() - t_fit
    p_va = m.predict_proba(X(va, BASE))[:, 1]
    timer.stop(rows=len(tr))
    y_va = va[f"{target}_label"].to_numpy(); onset = (va[NOW[target]] == 0).to_numpy()
    thr = L.best_f1_threshold(y_va, p_va)
    flag = p_va[onset] >= thr
    onset_prec = float(y_va[onset][flag].mean()) if flag.any() else np.nan
    champ[target] = {"model": m, "p_val": p_va, "threshold": thr, "onset_precision": onset_prec, "features": BASE}
    sc = scorecard(va, target, p_va, champ[target])
    results.append({"group": "baseline", "experiment": "champion_recipe", "target": target, "n_features": len(BASE),
                    "fit_seconds": fit_s, **sc})
    print(f"[{target}] champion recipe: val PR-AUC {sc['pr_auc']:.3f}, Brier {sc['brier']:.5f}, "
          f"onset precision at F1 threshold {onset_prec:.2f}")

# Sanity: compare with the registered champion's validation PR-AUC from 03 (different training sample, so close, not equal).
try:
    reg = spark.table(C.T["model_comparison"]).where("model = 'hgb'").select("target", "val_pr_auc").toPandas()
    print("03's hgb validation PR-AUC:", dict(zip(reg.target, reg.val_pr_auc.round(3))))
except Exception as e:
    print("model_comparison not readable:", e)

def run_candidate(group, name, target, feats=None, model_fn=None, fit_rows=None, predict=None):
    """Fit one challenger, score on validation, bootstrap vs champion. Returns val predictions."""
    feats = feats or BASE
    timer.start(f"{group}_{name}_{target}")
    t_fit = time.time()
    trn = tr if fit_rows is None else fit_rows
    if predict is None:
        m = (model_fn or hgb)().fit(X(trn, feats), trn[f"{target}_label"])
        fit_s = time.time() - t_fit
        p = m.predict_proba(X(va, feats))[:, 1]
    else:
        m, p = predict(target)
        fit_s = time.time() - t_fit
    timer.stop(rows=len(trn))
    y = va[f"{target}_label"].to_numpy(float)
    bs = paired_bootstrap(y, p, champ[target]["p_val"], va["block"].to_numpy())
    sc = scorecard(va, target, p, champ[target])
    results.append({"group": group, "experiment": name, "target": target, "n_features": len(feats), "fit_seconds": fit_s,
                    **sc, "d_brier": bs["d_brier"], "d_brier_lo": bs["d_brier_ci"][0], "d_brier_hi": bs["d_brier_ci"][1],
                    "d_pr_auc": bs["d_pr_auc"], "d_pr_auc_lo": bs["d_pr_auc_ci"][0], "d_pr_auc_hi": bs["d_pr_auc_ci"][1]})
    preds[(group, name, target)] = (m, p, feats)
    r = results[-1]
    print(f"[{target}] {group}/{name}: PR-AUC {sc['pr_auc']:.3f} (Δ {r['d_pr_auc']:+.4f} [{r['d_pr_auc_lo']:+.4f}, {r['d_pr_auc_hi']:+.4f}]), "
          f"Brier {sc['brier']:.5f} (Δ {r['d_brier']:+.6f} [{r['d_brier_lo']:+.6f}, {r['d_brier_hi']:+.6f}])")
    return p

def verdict(r):
    better = (r["d_brier_hi"] < 0) or (r["d_pr_auc_lo"] > 0)
    worse = (r["d_brier_lo"] > 0) or (r["d_pr_auc_hi"] < 0)
    if better and not worse:
        return "better"
    if worse and not better:
        return "worse"
    return "mixed" if (better and worse) else "no clear difference"

# COMMAND ----------

# MAGIC %md ## 5 · Group A: feature experiments (one change at a time)

# COMMAND ----------

REDUNDANT = [f for f in ["d_docks_15", "d_docks_30", "d_docks_60", "num_ebikes_available", "tod_sin", "tod_cos", "dow_sin", "dow_cos"] if f in BASE]
A_SETS = {
    "A1_remove_redundant": ([f for f in BASE if f not in REDUNDANT], "remove"),
    "A2_time_to_empty_full": (BASE + ["min_to_empty", "min_to_full"], "add"),
    "A3_scaled_momentum_accel": (BASE + ["d_bikes_15_cap", "d_bikes_60_cap", "accel_bikes"], "add"),
    "A4_neighbours": (BASE + ["nbr_fill_mean", "nbr_d_bikes_15_mean", "nbr_empty_share", "nbr_full_share"], "add"),
    "A5_holidays": (BASE + ["is_holiday", "is_offday"], "add"),
    "A6_recent_history": (BASE + ["hist7_empty", "hist7_full"], "add"),
}
if has_weather:
    A_SETS["A7_weather"] = (BASE + WX, "add")
if not nbr_pairs:
    A_SETS.pop("A4_neighbours")
print("removed in A1:", REDUNDANT)

for name, (feats, _) in A_SETS.items():
    for target in C.TARGETS:
        run_candidate("A", name, target, feats=feats)

res = pd.DataFrame(results)
res["verdict"] = [verdict(r) if r["group"] != "baseline" else "" for _, r in res.iterrows()]
display(res[res.group.isin(["baseline", "A"])][["experiment", "target", "n_features", "pr_auc", "d_pr_auc", "d_pr_auc_lo", "d_pr_auc_hi",
                                                  "brier", "d_brier", "d_brier_lo", "d_brier_hi", "onset_recall_at_champion_precision", "verdict"]].round(5))

# COMMAND ----------

# MAGIC %md ### Best feature set per target
# MAGIC Start from the champion features; apply A1 if it is not worse; add every A2–A7 group whose verdict is "better".
# MAGIC Then retrain once on the combined set and bootstrap it against the champion.

# COMMAND ----------

best_feats = {}
for target in C.TARGETS:
    ra = res[(res.group == "A") & (res.target == target)].set_index("experiment")
    feats = [f for f in BASE if f not in REDUNDANT] if ra.loc["A1_remove_redundant", "verdict"] != "worse" else list(BASE)
    for name, (fs, kind) in A_SETS.items():
        if kind == "add" and ra.loc[name, "verdict"] == "better":
            feats += [f for f in fs if f not in BASE and f not in feats]
    best_feats[target] = feats
    print(f"[{target}] combined feature set ({len(feats)}): added {[f for f in feats if f not in BASE]}, "
          f"removed {[f for f in BASE if f not in feats]}")
    if set(feats) != set(BASE):
        run_candidate("A", "A_combined", target, feats=feats)

# COMMAND ----------

# MAGIC %md ## 6 · Group B: models on the best feature set
# MAGIC * **B1 tuned gradient boosting:** 4 settings; each is reported (the best on validation is optimistic; the test check guards it).
# MAGIC * **B2 XGBoost** if the package is installed (`%pip install xgboost` to enable).
# MAGIC * **B3 random forest** on a 300k-row subsample.
# MAGIC * **B4 onset model:** trained only on rows that are not empty/full now; rows that are empty/full now use the champion's score.
# MAGIC * **B5 calibrated champion:** fit on training minus its last 7 days; isotonic calibration on those 7 days.

# COMMAND ----------

TUNE = {"B1_hgb_deeper": dict(max_leaf_nodes=63, min_samples_leaf=100),
        "B1_hgb_slower_longer": dict(learning_rate=0.03, max_iter=800),
        "B1_hgb_shallow_regularised": dict(max_leaf_nodes=15, min_samples_leaf=400, l2_regularization=3.0),
        "B1_hgb_no_early_stop": dict(early_stopping=False, max_iter=300)}
try:
    import xgboost as xgb
except ImportError:
    xgb = None
    print("xgboost not installed: B2 skipped (run `%pip install xgboost` in a cell above to include it)")

for target in C.TARGETS:
    feats = best_feats[target]
    ycol = f"{target}_label"
    for name, kw in TUNE.items():
        run_candidate("B", name, target, feats=feats, model_fn=lambda kw=kw: hgb(**kw))
    if xgb is not None:
        pos = tr[ycol].mean()
        run_candidate("B", "B2_xgboost", target, feats=feats, model_fn=lambda: xgb.XGBClassifier(
            n_estimators=600, learning_rate=0.05, max_depth=7, subsample=0.8, colsample_bytree=0.8, min_child_weight=5,
            tree_method="hist", eval_metric="aucpr", n_jobs=-1, random_state=C.RANDOM_STATE))
    rf_rows = tr.sample(n=min(RF_ROWS, len(tr)), random_state=C.RANDOM_STATE)
    rf_X = lambda d: X(d, feats).fillna(-1)          # RF has no native NaN handling
    def rf_predict(target, rf_rows=rf_rows, feats=feats, ycol=ycol):
        m = RandomForestClassifier(n_estimators=300, max_depth=14, min_samples_leaf=50, max_features="sqrt",
                                   n_jobs=-1, random_state=C.RANDOM_STATE).fit(rf_X(rf_rows), rf_rows[ycol])
        return m, m.predict_proba(rf_X(va))[:, 1]
    run_candidate("B", "B3_random_forest", target, feats=feats, fit_rows=rf_rows, predict=rf_predict)

    def onset_predict(target, feats=feats, ycol=ycol):
        now = NOW[target]
        sub = tr[tr[now] == 0]
        m = hgb().fit(X(sub, feats), sub[ycol])
        p = champ[target]["p_val"].copy()
        mask = (va[now] == 0).to_numpy()
        p[mask] = m.predict_proba(X(va[mask], feats))[:, 1]
        return m, p
    run_candidate("B", "B4_onset_model", target, feats=feats, predict=onset_predict)

    def calibrated_predict(target, ycol=ycol):
        cut = tr["prediction_time_utc"].max() - pd.Timedelta(days=7)
        fit_part, cal_part = tr[tr.prediction_time_utc < cut], tr[tr.prediction_time_utc >= cut]
        m = hgb().fit(X(fit_part, BASE), fit_part[ycol])
        iso = IsotonicRegression(out_of_bounds="clip").fit(m.predict_proba(X(cal_part, BASE))[:, 1], cal_part[ycol])
        return (m, iso), iso.predict(m.predict_proba(X(va, BASE))[:, 1])
    run_candidate("B", "B5_calibrated_champion", target, feats=BASE, predict=calibrated_predict)

res = pd.DataFrame(results)
res["verdict"] = [verdict(r) if r["group"] != "baseline" else "" for _, r in res.iterrows()]
res["scope"], res["mode"], res["run_ts"] = C.SCOPE, MODE, dt.datetime.utcnow()
spark.createDataFrame(res.astype({"onset_events": "int64"})).write.mode("overwrite").option("overwriteSchema", "true") \
     .saveAsTable(X_("experiment_results"))
display(res[["group", "experiment", "target", "pr_auc", "d_pr_auc", "brier", "d_brier", "brier_skill_vs_persistence",
             "onset_pr_auc", "onset_recall_at_champion_precision", "ece", "fit_seconds", "verdict"]].round(5))

# COMMAND ----------

# MAGIC %md ## 7 · Group C: decision and the one-time test-week check
# MAGIC Per target, the challenger with the lowest validation Brier among those with verdict "better" is the candidate.
# MAGIC It is then scored **once** on the test week against the champion recipe. Promote only if the test week agrees.

# COMMAND ----------

def predict_on(key, d):
    m, _, feats = preds[key]
    group, name, target = key
    if name == "B5_calibrated_champion":
        base_m, iso = m
        return iso.predict(base_m.predict_proba(X(d, BASE))[:, 1])
    if name == "B4_onset_model":
        p = champ[target]["model"].predict_proba(X(d, BASE))[:, 1]
        mask = (d[NOW[target]] == 0).to_numpy()
        p[mask] = m.predict_proba(X(d[mask], feats))[:, 1]
        return p
    if name == "B3_random_forest":
        return m.predict_proba(X(d, feats).fillna(-1))[:, 1]
    return m.predict_proba(X(d, feats))[:, 1]

decisions = []
for target in C.TARGETS:
    cands = res[(res.target == target) & (res.verdict == "better")].sort_values("brier")
    p_champ_te = champ[target]["model"].predict_proba(X(te, BASE))[:, 1]
    y_te = te[f"{target}_label"].to_numpy(float)
    if cands.empty:
        decisions.append({"target": target, "challenger": None, "decision": "keep champion",
                          "reason": "no challenger was significantly better on validation"})
        continue
    best = cands.iloc[0]
    key = (best.group, best.experiment, target)
    p_te = predict_on(key, te)
    bs = paired_bootstrap(y_te, p_te, p_champ_te, te["block"].to_numpy())
    test_ok = (bs["d_brier"] <= 0 and bs["d_pr_auc"] >= 0) and not (bs["d_brier_ci"][0] > 0 or bs["d_pr_auc_ci"][1] < 0)
    decisions.append({"target": target, "challenger": best.experiment, "group": best.group,
                      "val_d_brier": best.d_brier, "val_d_pr_auc": best.d_pr_auc,
                      "test_d_brier": bs["d_brier"], "test_d_brier_lo": bs["d_brier_ci"][0], "test_d_brier_hi": bs["d_brier_ci"][1],
                      "test_d_pr_auc": bs["d_pr_auc"], "test_d_pr_auc_lo": bs["d_pr_auc_ci"][0], "test_d_pr_auc_hi": bs["d_pr_auc_ci"][1],
                      "test_pr_auc_champion": float(average_precision_score(y_te, p_champ_te)),
                      "test_pr_auc_challenger": float(average_precision_score(y_te, p_te)),
                      "decision": "promote to challenger alias" if test_ok else "keep champion",
                      "reason": "better on validation and confirmed on test" if test_ok else "validation gain not confirmed on test"})
dec = pd.DataFrame(decisions)
dec["scope"], dec["run_ts"] = C.SCOPE, dt.datetime.utcnow()
spark.createDataFrame(dec.astype({c: "string" for c in ["challenger", "group"] if c in dec})).write.mode("overwrite") \
     .option("overwriteSchema", "true").saveAsTable(X_("experiment_decision"))
display(dec)

# COMMAND ----------

# MAGIC %md ## 8 · Log to MLflow; register promoted challengers under the alias `challenger`
# MAGIC The live jobs keep using `@champion`. Making a challenger the champion is a separate, deliberate step: if it uses
# MAGIC new features (A2–A7), `04_score_live` must compute them too before the switch.

# COMMAND ----------

from mlflow.tracking import MlflowClient
client = MlflowClient()
with mlflow.start_run(run_name=f"model_comparison_{C.SCOPE}_{MODE}"):
    mlflow.log_params({"scope": C.SCOPE, "mode": MODE, "train_rows": len(tr), "val_rows": len(va), "test_rows": len(te),
                       "n_boot": N_BOOT, "has_weather": has_weather, "n_neighbour_pairs": len(nbr_pairs)})
    mlflow.log_table(res, "experiment_results.json")
    mlflow.log_table(dec, "experiment_decision.json")
    for row in decisions:
        if row["decision"].startswith("promote"):
            key = (row["group"], row["challenger"], row["target"])
            m, _, feats = preds[key]
            if row["challenger"] in ("B3_random_forest", "B4_onset_model", "B5_calibrated_champion"):
                print(f"[{row['target']}] {row['challenger']} needs custom scoring code; logged as a table only, not registered.")
                continue
            name = C.MODEL_NAMES[row["target"]]
            kw = dict(input_example=X(tr, feats).head(5), registered_model_name=name)
            try:
                info = mlflow.sklearn.log_model(m, name=f"challenger_{row['target']}", **kw)
            except TypeError:
                info = mlflow.sklearn.log_model(m, artifact_path=f"challenger_{row['target']}", **kw)
            mv = getattr(info, "registered_model_version", None) or max(int(v.version) for v in client.search_model_versions(f"name='{name}'"))
            client.set_registered_model_alias(name, "challenger", mv)
            client.set_model_version_tag(name, mv, "features", json.dumps(feats))
            print(f"registered {name} v{mv} @challenger ({row['challenger']})")
display(timer.save(spark))
