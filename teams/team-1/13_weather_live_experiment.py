# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 13 · Does live forecast weather improve the 15-minute forecast?
# MAGIC Experiment copy of `12_retrain`. The **same model** (the champion recipe: gradient boosting, same features,
# MAGIC out-of-fold station × hour priors, same hyperparameters, threshold tuned on validation) is trained **twice on the
# MAGIC same rows**: once without weather, once with `citibike_lib.WEATHER_FEATURES` added. Both are scored on the most
# MAGIC recent `eval_days` (ending at `data_end`) and compared with a paired block bootstrap over station-days (95% CIs).
# MAGIC
# MAGIC * **Weather:** Maxfield's area-level Open-Meteo forecasts (`wf_01`), attached by `add_forecast_features()`
# MAGIC   using only forecasts retrieved at or before t. Collection began around Nov 15, so only live rows have weather.
# MAGIC * **Rows (`train_rows` widget):**
# MAGIC   * `all` (default): history + live, exactly what `12_retrain` trains on. Rows before forecasts existed have
# MAGIC     NULL weather (gradient boosting handles NULLs natively). This answers "would adding weather to production help?"
# MAGIC   * `forecast_period`: training rows only from when forecasts exist. Smaller, but every row has weather. Use as a check.
# MAGIC * **Weather wins** for a target if ΔBrier's CI is below 0 or ΔPR-AUC's CI is above 0, and the other is not
# MAGIC   significantly worse. **Overall:** wins on at least one target and is not worse on either (the same rule `12` uses to swap).
# MAGIC * **Adapts to collector gaps.** `data_end = auto` (default) finds stretches of consecutive days where at least 80% of
# MAGIC   rows have a forecast and ends at the latest stretch of at least 5 days (e.g. Nov 16–25, skipping the Nov 25 – Dec 6
# MAGIC   gap even after collection restarts). `eval_days` / `val_days = auto` size the windows to that stretch
# MAGIC   (about 40% evaluation, 30% validation). Any of these can be set by hand.
# MAGIC * **Always a dry run:** nothing is registered and live scoring is unchanged. Results go to
# MAGIC   `analysis_weather_live` (appended, one row per target per run) and an MLflow run.

# COMMAND ----------

dbutils.widgets.dropdown("scope", "mvp", ["mvp", "full"], "Station scope")
dbutils.widgets.text("data_end", "auto", "Data end (auto = end of latest well-covered stretch; latest; or YYYY-MM-DD HH:MM UTC)")
dbutils.widgets.text("eval_days", "auto", "Evaluation window (days or auto)")
dbutils.widgets.text("val_days", "auto", "Validation window (days or auto)")
dbutils.widgets.text("max_forecast_age_h", "6", "Max forecast age (hours)")
dbutils.widgets.dropdown("train_rows", "all", ["all", "forecast_period"], "Training rows")
dbutils.widgets.text("live_table", "", "Live status table (blank = project default)")
import os, sys, json, datetime as dt
os.environ["CITIBIKE_SCOPE"] = dbutils.widgets.get("scope")
sys.path.insert(0, os.getcwd())
import importlib, config as C, citibike_lib as L
importlib.reload(C); importlib.reload(L)
L.init_spark(spark)
import numpy as np, pandas as pd
import mlflow
from pyspark.sql import functions as F
from sklearn.metrics import average_precision_score, brier_score_loss

EVAL_DAYS_SET = dbutils.widgets.get("eval_days").strip().lower()
VAL_DAYS_SET = dbutils.widgets.get("val_days").strip().lower()
MIN_COVERED_DAY = 0.80        # a day counts as covered if this share of its rows has a forecast
MIN_STRETCH_DAYS = 5          # shortest run of covered days worth testing on
DATA_END = dbutils.widgets.get("data_end").strip().lower()
MAX_AGE_H = int(dbutils.widgets.get("max_forecast_age_h"))
TRAIN_ROWS = dbutils.widgets.get("train_rows")
LIVE_TABLE = dbutils.widgets.get("live_table").strip() or C.T["live_status"]
MIN_EVAL_EVENTS = 100
MIN_EVAL_WEATHER_COVERAGE = 0.80
N_BOOT = 300
RUN_TS = dt.datetime.utcnow()
FL_TABLE, OUT_TABLE = C.fq_out("features_labels_weather_live"), C.fq_out("analysis_weather_live")
WX = list(L.WEATHER_FEATURES)
BASE = list(L.MODEL_FEATURES)

user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/{C.EXPERIMENT_NAME}")
timer = L.StepTimer("13_weather_live_experiment")
print(f"scope={C.SCOPE}; live table {LIVE_TABLE}; train_rows={TRAIN_ROWS}; data_end={DATA_END}; eval {EVAL_DAYS_SET} d; val {VAL_DAYS_SET} d; max forecast age {MAX_AGE_H} h")

# COMMAND ----------

# MAGIC %md ## 1 · Historical + live snapshots → features, labels, weather

# COMMAND ----------

def live_as_std(table):
    """Live snapshots in the standard columns. Accepts the project collector's table, or the course poller's
    table (fetched_at / station_reported_at), as 08_prepare_weather_examples did."""
    df = spark.table(table)
    if "snapshot_ts" not in df.columns:
        df = df.withColumnRenamed("fetched_at", "snapshot_ts").withColumnRenamed("station_reported_at", "last_reported")
    for c in ("is_installed", "is_renting", "is_returning"):
        df = df.withColumn(c, F.col(c).cast("int"))
    return df.withColumn("station_id", F.col("station_id").cast("string")).select(*L.STD_STATUS_COLS)

timer.start("build_data")
stations = spark.table(C.T["mvp_stations"]).select("station_id")
hist = spark.table(C.T["std_status_hist"]).select(*L.STD_STATUS_COLS)
hist_end = hist.agg(F.max("snapshot_ts")).first()[0]
live = live_as_std(LIVE_TABLE).where(F.col("snapshot_ts") > F.lit(hist_end))
status = hist.unionByName(live).join(stations, "station_id").dropDuplicates(["station_id", "snapshot_ts"])

info = spark.table(C.T["std_info"]).select("station_id", "name", "capacity", "lat", "lon")
if spark.catalog.tableExists(C.T["live_info"]):
    li = spark.table(C.T["live_info"]).select("station_id", F.col("capacity").alias("cap_live"))
    info = info.join(li, "station_id", "left").withColumn("capacity", F.coalesce("cap_live", "capacity")).drop("cap_live")

fl = L.add_forecast_features(L.build_features_labels(status, info, C), max_age_h=MAX_AGE_H)
fl.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(FL_TABLE)
fl = spark.table(FL_TABLE).where("eligible = 1")
has_wx = F.col("wx_retrieved_at_utc").isNotNull()
bounds = fl.agg(F.min("prediction_time_utc").alias("t0"), F.max("prediction_time_utc").alias("t1"), F.count("*").alias("n"),
                F.min(F.when(has_wx, F.col("prediction_time_utc"))).alias("wx_first"),
                F.max(F.when(has_wx, F.col("prediction_time_utc"))).alias("wx_last")).first()
timer.stop(rows=bounds["n"])
cov = L.weather_coverage(fl)
print(f"eligible rows {bounds['n']:,}: {bounds['t0']} -> {bounds['t1']}; rows with weather {bounds['wx_first']} -> {bounds['wx_last']}")
print("weather coverage (all rows):", cov)
assert cov["forecast_after_t"] == 0, "look-ahead: a forecast retrieved after t was used"
if bounds["wx_first"] is None:
    raise ValueError(f"No forecast matched any row. Check that {C.WEATHER_FORECAST_TABLE} and {C.WEATHER_MAPPING_TABLE} "
                     "exist in THIS workspace and that wf_01 has been running.")

# COMMAND ----------

# MAGIC %md ## 2 · Rolling windows (as in `12`): train · validation (threshold) · evaluation, 60-min embargo

# COMMAND ----------

emb = dt.timedelta(minutes=C.EMBARGO_MIN)
# Daily weather coverage -> stretches of consecutive well-covered days.
daily = (fl.groupBy(F.to_date("prediction_time_utc").alias("day"))
           .agg(F.count("*").alias("rows"), F.avg(has_wx.cast("int")).alias("coverage"),
                F.max(F.when(has_wx, F.col("prediction_time_utc"))).alias("last_wx_t"))
           .orderBy("day").toPandas())
daily["day"] = pd.to_datetime(daily["day"])
good = daily[daily["coverage"] >= MIN_COVERED_DAY].reset_index(drop=True)
stretches = []
if len(good):
    run_id = (good["day"].diff() != pd.Timedelta(days=1)).cumsum()
    for _, g in good.groupby(run_id):
        stretches.append({"first_day": g["day"].min().date(), "last_day": g["day"].max().date(),
                          "days": len(g), "end_t": g["last_wx_t"].max()})
stretches = pd.DataFrame(stretches)
print("days with weather on at least", f"{MIN_COVERED_DAY:.0%}", "of rows, as consecutive stretches:")
display(stretches)
if stretches.empty:
    raise ValueError("No day has enough weather coverage. Is wf_01 running, and are its tables in this workspace?")
long_enough = stretches[stretches["days"] >= MIN_STRETCH_DAYS]
chosen = (long_enough.iloc[-1] if len(long_enough) else stretches.sort_values("days").iloc[-1])
if DATA_END == "auto":
    t1 = pd.Timestamp(chosen["end_t"]).to_pydatetime()      # end of the latest stretch long enough to test on
    print(f"auto: using the stretch {chosen['first_day']} -> {chosen['last_day']} ({chosen['days']} days)")
elif DATA_END in ("", "latest"):
    t1 = bounds["t1"]
else:
    t1 = pd.Timestamp(DATA_END).to_pydatetime()
fl = fl.where(F.col("prediction_time_utc") <= F.lit(t1))
print(f"data end: {t1} ({DATA_END})")

# Window sizes: fit the covered stretch (about 40% evaluation, 30% validation, the rest trains with weather).
covered_days = int(stretches[(pd.to_datetime(stretches["last_day"]) <= pd.Timestamp(t1))]["days"].iloc[-1]) \
    if (pd.to_datetime(stretches["last_day"]) <= pd.Timestamp(t1)).any() else int(chosen["days"])
EVAL_DAYS = int(EVAL_DAYS_SET) if EVAL_DAYS_SET != "auto" else max(2, round(covered_days * 0.4))
VAL_DAYS = int(VAL_DAYS_SET) if VAL_DAYS_SET != "auto" else max(1, round(covered_days * 0.3))
print(f"windows: evaluation {EVAL_DAYS} d, validation {VAL_DAYS} d (covered stretch {covered_days} d)")
eval_start = t1 - dt.timedelta(days=EVAL_DAYS) + dt.timedelta(minutes=C.GRID_MIN)
val_start = eval_start - emb - dt.timedelta(days=VAL_DAYS)
train_end = val_start - emb
train_start = bounds["wx_first"] if TRAIN_ROWS == "forecast_period" else bounds["t0"]
t = F.col("prediction_time_utc")
windows = {"train": fl.where((t >= F.lit(train_start)) & (t < F.lit(train_end))),
           "val": fl.where((t >= F.lit(val_start)) & (t < F.lit(eval_start - emb))),
           "eval": fl.where(t >= F.lit(eval_start))}
print(f"train {train_start} -> {train_end} | val {val_start} -> {eval_start - emb} | eval {eval_start} -> {t1}")

for name in ("val", "eval"):
    c = L.weather_coverage(windows[name])
    print(f"{name}: weather on {c['share_with_forecast']:.1%} of {c['rows']:,} rows")
    if c["share_with_forecast"] < MIN_EVAL_WEATHER_COVERAGE:
        raise ValueError(f"Only {c['share_with_forecast']:.0%} of {name} rows have a forecast (need "
                         f"{MIN_EVAL_WEATHER_COVERAGE:.0%}). The collector had gaps: raise max_forecast_age_h "
                         f"(e.g. 12), set data_end earlier, or shorten eval_days / val_days.")
ev_counts = windows["eval"].agg(F.sum("empty_label").alias("e"), F.sum("full_label").alias("f")).first()
if min(ev_counts["e"] or 0, ev_counts["f"] or 0) < MIN_EVAL_EVENTS:
    raise ValueError(f"Too few events in the evaluation window (empty {ev_counts['e']}, full {ev_counts['f']}).")

timer.start("pull_to_pandas")
n_train = windows["train"].count()
train_fit = windows["train"]
if n_train > C.TRAIN_MAX_ROWS:
    train_fit = train_fit.sample(fraction=C.TRAIN_MAX_ROWS / n_train, seed=C.RANDOM_STATE)
cols = ["station_id", "prediction_time_utc", *L.FEATURE_COLS_SPARK, *WX, "empty_label", "full_label"]
frames = {"train": train_fit}
for k in ("val", "eval"):
    frames[k], _ = L.sample_station_days(windows[k], C.EVAL_MAX_ROWS, C.RANDOM_STATE)
pdf = {k: v.select(*cols).toPandas() for k, v in frames.items()}
for d in pdf.values():
    d["prediction_time_utc"] = pd.to_datetime(d["prediction_time_utc"])
timer.stop(rows=sum(len(d) for d in pdf.values()))
print({k: len(v) for k, v in pdf.items()}, "| train rows with weather:", f"{pdf['train']['wx_forecast_age_min'].notna().mean():.1%}")

# COMMAND ----------

# MAGIC %md ## 3 · Priors (training window only, out-of-fold on training rows), shared by both variants

# COMMAND ----------

timer.start("priors")
train_days = (pdf["train"]["prediction_time_utc"].max() - pdf["train"]["prediction_time_utc"].min()).days
fold_days = C.PRIOR_OOF_FOLD_DAYS if train_days >= 2 * C.PRIOR_OOF_FOLD_DAYS else 2   # short window needs shorter folds
t0_prior = windows["train"].agg(F.min("prediction_time_utc")).first()[0]
counts = L.prior_counts_spark(windows["train"], t0_prior, fold_days)
priors = L.priors_from_counts(counts, C.PRIOR_SMOOTHING_M)
tr = L.join_priors(pdf["train"], priors)
tr["prior_empty"], tr["prior_full"] = L.oof_priors_from_counts(tr, counts, C.PRIOR_SMOOTHING_M, t0_prior, fold_days)
va, ev = L.join_priors(pdf["val"], priors), L.join_priors(pdf["eval"], priors)
timer.stop(rows=len(priors), fold_days=fold_days)

def X(d, with_weather):
    feats = BASE + (WX if with_weather else [])
    return d[feats].apply(pd.to_numeric, errors="coerce").astype("float64")

# COMMAND ----------

# MAGIC %md ## 4 · Train both variants, score validation and evaluation

# COMMAND ----------

def onset_stats(d, p, thr, target):
    now = "is_empty_now" if target == "empty" else "is_full_now"
    m = (d[now] == 0).to_numpy()
    y, q = d[f"{target}_label"].to_numpy()[m], p[m]
    flagged = q >= thr
    return {"onset_events": int(y.sum()), "onset_caught": int((flagged & (y == 1)).sum()),
            "onset_pr_auc": float(average_precision_score(y, q)) if 0 < y.sum() < len(y) else float("nan")}

block = (ev["station_id"].astype(str) + "|" + ev["prediction_time_utc"].dt.strftime("%Y-%m-%d")).to_numpy()
rain = (ev["wx_rain_now"] == 1).to_numpy()
rows, models = [], {}
for target in C.TARGETS:
    ycol = f"{target}_label"
    y = ev[ycol].to_numpy(float)
    now = "is_empty_now" if target == "empty" else "is_full_now"
    rates = tr.groupby(now)[ycol].mean()
    brier_pers = brier_score_loss(y, ev[now].map(rates).fillna(rates.mean()).to_numpy(float))
    p = {}
    for variant, ww in (("no_weather", False), ("weather", True)):
        timer.start(f"fit_{target}_{variant}")
        est = L.make_models(C.RANDOM_STATE)["hgb"].fit(X(tr, ww), tr[ycol])
        timer.stop(rows=len(tr))
        thr = L.best_f1_threshold(va[ycol].to_numpy(), est.predict_proba(X(va, ww))[:, 1])
        p[variant] = est.predict_proba(X(ev, ww))[:, 1]
        models[(target, variant)] = est
        m = L.classification_metrics(y, p[variant], thr)
        rows.append({"target": target, "variant": variant, "threshold": thr, "eval_pr_auc": m["pr_auc"],
                     "eval_brier": m["brier"], "eval_brier_skill_vs_persistence": 1 - m["brier"] / brier_pers,
                     "eval_precision": m["precision"], "eval_recall": m["recall"],
                     "eval_rain_rows": int(rain.sum()),
                     "eval_rain_brier": float(brier_score_loss(y[rain], p[variant][rain])) if rain.any() else float("nan"),
                     **{f"eval_{k}": v for k, v in onset_stats(ev, p[variant], thr, target).items()}})
    bs = L.paired_bootstrap(y, p["weather"], p["no_weather"], block, n_boot=N_BOOT, seed=C.RANDOM_STATE)
    verdict = L.bootstrap_verdict(bs)
    for r in rows[-2:]:
        r.update({"d_brier": bs["d_brier"], "d_brier_lo": bs["d_brier_ci"][0], "d_brier_hi": bs["d_brier_ci"][1],
                  "d_pr_auc": bs["d_pr_auc"], "d_pr_auc_lo": bs["d_pr_auc_ci"][0], "d_pr_auc_hi": bs["d_pr_auc_ci"][1],
                  "verdict": verdict})
    a, b = rows[-2], rows[-1]
    print(f"[{target}] PR-AUC {a['eval_pr_auc']:.3f} -> {b['eval_pr_auc']:.3f} "
          f"(Δ {bs['d_pr_auc']:+.4f}, CI [{bs['d_pr_auc_ci'][0]:+.4f}, {bs['d_pr_auc_ci'][1]:+.4f}]) | "
          f"Brier {a['eval_brier']:.5f} -> {b['eval_brier']:.5f} "
          f"(Δ {bs['d_brier']:+.6f}, CI [{bs['d_brier_ci'][0]:+.6f}, {bs['d_brier_ci'][1]:+.6f}]) | "
          f"onsets caught {a['eval_onset_caught']} -> {b['eval_onset_caught']} of {a['eval_onset_events']} -> {verdict.upper()}")

res = pd.DataFrame(rows)
display(res)

# COMMAND ----------

# MAGIC %md ## 5 · How much does the weather model use weather? (evaluation-window permutation importance)

# COMMAND ----------

rng = np.random.default_rng(C.RANDOM_STATE)
imp = []
for target in C.TARGETS:
    est, y = models[(target, "weather")], ev[f"{target}_label"].to_numpy()
    Xe = X(ev, True)
    base = average_precision_score(y, est.predict_proba(Xe)[:, 1])
    drops = []
    for _ in range(3):
        Xp = Xe.copy()
        Xp[WX] = Xp[WX].to_numpy()[rng.permutation(len(Xp))]
        drops.append(base - average_precision_score(y, est.predict_proba(Xp)[:, 1]))
    imp.append({"target": target, "pr_auc": base, "drop_when_weather_shuffled": float(np.mean(drops))})
display(pd.DataFrame(imp))

# COMMAND ----------

# MAGIC %md ## 6 · Decision, save, log (dry run: nothing is registered)

# COMMAND ----------

verdicts = {t: res[res.target == t]["verdict"].iloc[0] for t in C.TARGETS}
weather_wins = any(v == "better" for v in verdicts.values()) and not any(v in ("worse", "mixed") for v in verdicts.values())
decision = "weather wins: add to 04 and 12" if weather_wins else "weather does not win: keep models without weather"
res["overall_decision"], res["train_rows_mode"], res["scope"], res["run_ts"] = decision, TRAIN_ROWS, C.SCOPE, RUN_TS
for k, v in {"train_start_utc": train_start, "train_end_utc": train_end, "val_start_utc": val_start,
             "eval_start_utc": eval_start, "data_end_utc": t1}.items():
    res[k] = pd.Timestamp(v)
res["train_rows"], res["eval_rows"] = len(tr), len(ev)
res["data_end_setting"], res["max_forecast_age_h"] = DATA_END, MAX_AGE_H
res["train_rows_with_weather"] = float(tr["wx_forecast_age_min"].notna().mean())
res["eval_weather_coverage"] = float(ev["wx_forecast_age_min"].notna().mean())

spark.createDataFrame(res).write.mode("append").option("mergeSchema", "true").saveAsTable(OUT_TABLE)
with mlflow.start_run(run_name=f"weather_live_{C.SCOPE}_{TRAIN_ROWS}_{RUN_TS:%Y%m%d_%H%M}"):
    mlflow.log_params({"scope": C.SCOPE, "train_rows": TRAIN_ROWS, "eval_days": EVAL_DAYS, "n_boot": N_BOOT,
                       "weather_features": json.dumps(WX), "eval_start_utc": str(eval_start), "decision": decision,
                       "data_end": str(t1), "val_days": VAL_DAYS, "max_forecast_age_h": MAX_AGE_H})
    for r in rows:
        mlflow.log_metrics({f"{r['target']}_{r['variant']}_{k}": float(v) for k, v in r.items()
                            if k.startswith(("eval_", "d_")) and isinstance(v, (int, float)) and np.isfinite(v)})
display(timer.save(spark))
print(f"empty: {verdicts['empty']} · full: {verdicts['full']}  =>  {decision.upper()}")
print(f"Saved to {OUT_TABLE}. Production models, priors and live scoring are unchanged.")

# COMMAND ----------

display(spark.table(FL_TABLE).where("wx_retrieved_at_utc IS NOT NULL")
        .groupBy(F.to_date("prediction_time_utc").alias("day"))
        .agg(F.avg("wx_rain_now").alias("share_rainy"), F.max("wx_precip_now_mm").alias("max_mm"),
             F.avg("wx_temp_c").alias("temp_c"))
        .orderBy("day"))

# COMMAND ----------

display(spark.table(C.WEATHER_FORECAST_TABLE)
        .groupBy(F.to_date("valid_at_utc").alias("day"))
        .agg(F.max("precipitation").alias("max_precip_mm"), F.avg("precipitation").alias("avg_precip_mm"),
             F.count("*").alias("rows"))
        .orderBy("day"))

# COMMAND ----------

from pyspark.sql import functions as F
fc = spark.table(C.WEATHER_FORECAST_TABLE).where("model = 'gfs_seamless'")
rainy = fc.where("precipitation > 0 AND valid_at_utc >= '2026-11-22' AND valid_at_utc < '2026-11-24'")

# A) how far ahead were the rainy forecasts made?
display(rainy.withColumn("lead_h", F.round((F.unix_timestamp("valid_at_utc") - F.unix_timestamp("retrieved_at_utc")) / 3600))
             .groupBy("lead_h").agg(F.count("*").alias("rainy_rows"), F.max("precipitation").alias("max_mm"))
             .orderBy("lead_h"))

# B) when did the collector run around the rain?
display(fc.where("retrieved_at_utc >= '2026-11-21' AND retrieved_at_utc < '2026-11-24'")
          .groupBy(F.date_trunc("hour", "retrieved_at_utc").alias("retrieved_hour")).count().orderBy("retrieved_hour"))

# C) one rainy area: the snapshot the features would use vs what it says
loc = rainy.orderBy(F.desc("precipitation")).first()
print("example:", loc["forecast_location_id"], "valid", loc["valid_at_utc"], "retrieved", loc["retrieved_at_utc"], "precip", loc["precipitation"])
display(fc.where((F.col("forecast_location_id") == loc["forecast_location_id"])
                 & (F.col("valid_at_utc") == loc["valid_at_utc"]))
          .select("retrieved_at_utc", "valid_at_utc", "precipitation").orderBy("retrieved_at_utc"))

# COMMAND ----------

# MAGIC %md
# MAGIC # 13 · Does live forecast weather improve the 15-minute forecast?
# MAGIC Experiment copy of `12_retrain`. The **same model** (the champion recipe: gradient boosting, same features,
# MAGIC out-of-fold station × hour priors, same hyperparameters, threshold tuned on validation) is trained **twice on the
# MAGIC same rows**: once without weather, once with `citibike_lib.WEATHER_FEATURES` added. Both are scored on the most
# MAGIC recent `eval_days` (ending at `data_end`) and compared with a paired block bootstrap over station-days (95% CIs).
# MAGIC
# MAGIC * **Weather:** Maxfield's area-level Open-Meteo forecasts (`wf_01`), attached by `add_forecast_features()`
# MAGIC   using only forecasts retrieved at or before t. Collection began around Nov 15, so only live rows have weather.
# MAGIC * **Rows (`train_rows` widget):**
# MAGIC   * `all` (default): history + live, exactly what `12_retrain` trains on. Rows before forecasts existed have
# MAGIC     NULL weather (gradient boosting handles NULLs natively). This answers "would adding weather to production help?"
# MAGIC   * `forecast_period`: training rows only from when forecasts exist. Smaller, but every row has weather. Use as a check.
# MAGIC * **Weather wins** for a target if ΔBrier's CI is below 0 or ΔPR-AUC's CI is above 0, and the other is not
# MAGIC   significantly worse. **Overall:** wins on at least one target and is not worse on either (the same rule `12` uses to swap).
# MAGIC * **Adapts to collector gaps.** `data_end = auto` (default) finds stretches of consecutive days where at least 80% of
# MAGIC   rows have a forecast and ends at the latest stretch of at least 5 days (e.g. Nov 16–25, skipping the Nov 25 – Dec 6
# MAGIC   gap even after collection restarts). `eval_days` / `val_days = auto` size the windows to that stretch
# MAGIC   (about 40% evaluation, 30% validation). Any of these can be set by hand.
# MAGIC * **Always a dry run:** nothing is registered and live scoring is unchanged. Results go to
# MAGIC   `analysis_weather_live` (appended, one row per target per run) and an MLflow run.

# COMMAND ----------

dbutils.widgets.dropdown("scope", "mvp", ["mvp", "full"], "Station scope")
dbutils.widgets.text("data_end", "auto", "Data end (auto = end of latest well-covered stretch; latest; or YYYY-MM-DD HH:MM UTC)")
dbutils.widgets.text("eval_days", "auto", "Evaluation window (days or auto)")
dbutils.widgets.text("val_days", "auto", "Validation window (days or auto)")
dbutils.widgets.text("max_forecast_age_h", "6", "Max forecast age (hours)")
dbutils.widgets.dropdown("train_rows", "all", ["all", "forecast_period"], "Training rows")
dbutils.widgets.text("live_table", "", "Live status table (blank = project default)")
import os, sys, json, datetime as dt
os.environ["CITIBIKE_SCOPE"] = dbutils.widgets.get("scope")
sys.path.insert(0, os.getcwd())
import importlib, config as C, citibike_lib as L
importlib.reload(C); importlib.reload(L)
L.init_spark(spark)
import numpy as np, pandas as pd
import mlflow
from pyspark.sql import functions as F
from sklearn.metrics import average_precision_score, brier_score_loss

EVAL_DAYS_SET = dbutils.widgets.get("eval_days").strip().lower()
VAL_DAYS_SET = dbutils.widgets.get("val_days").strip().lower()
MIN_COVERED_DAY = 0.80        # a day counts as covered if this share of its rows has a forecast
MIN_STRETCH_DAYS = 5          # shortest run of covered days worth testing on
DATA_END = dbutils.widgets.get("data_end").strip().lower()
MAX_AGE_H = int(dbutils.widgets.get("max_forecast_age_h"))
TRAIN_ROWS = dbutils.widgets.get("train_rows")
LIVE_TABLE = dbutils.widgets.get("live_table").strip() or C.T["live_status"]
MIN_EVAL_EVENTS = 100
MIN_EVAL_WEATHER_COVERAGE = 0.80
N_BOOT = 300
RUN_TS = dt.datetime.utcnow()
FL_TABLE, OUT_TABLE = C.fq_out("features_labels_weather_live"), C.fq_out("analysis_weather_live")
WX = list(L.WEATHER_FEATURES)
BASE = list(L.MODEL_FEATURES)

user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/{C.EXPERIMENT_NAME}")
timer = L.StepTimer("13_weather_live_experiment")
print(f"scope={C.SCOPE}; live table {LIVE_TABLE}; train_rows={TRAIN_ROWS}; data_end={DATA_END}; eval {EVAL_DAYS_SET} d; val {VAL_DAYS_SET} d; max forecast age {MAX_AGE_H} h")

# COMMAND ----------

# MAGIC %md ## 1 · Historical + live snapshots → features, labels, weather

# COMMAND ----------

def live_as_std(table):
    """Live snapshots in the standard columns. Accepts the project collector's table, or the course poller's
    table (fetched_at / station_reported_at), as 08_prepare_weather_examples did."""
    df = spark.table(table)
    if "snapshot_ts" not in df.columns:
        df = df.withColumnRenamed("fetched_at", "snapshot_ts").withColumnRenamed("station_reported_at", "last_reported")
    for c in ("is_installed", "is_renting", "is_returning"):
        df = df.withColumn(c, F.col(c).cast("int"))
    return df.withColumn("station_id", F.col("station_id").cast("string")).select(*L.STD_STATUS_COLS)

timer.start("build_data")
stations = spark.table(C.T["mvp_stations"]).select("station_id")
hist = spark.table(C.T["std_status_hist"]).select(*L.STD_STATUS_COLS)
hist_end = hist.agg(F.max("snapshot_ts")).first()[0]
live = live_as_std(LIVE_TABLE).where(F.col("snapshot_ts") > F.lit(hist_end))
status = hist.unionByName(live).join(stations, "station_id").dropDuplicates(["station_id", "snapshot_ts"])

info = spark.table(C.T["std_info"]).select("station_id", "name", "capacity", "lat", "lon")
if spark.catalog.tableExists(C.T["live_info"]):
    li = spark.table(C.T["live_info"]).select("station_id", F.col("capacity").alias("cap_live"))
    info = info.join(li, "station_id", "left").withColumn("capacity", F.coalesce("cap_live", "capacity")).drop("cap_live")

fl = L.add_forecast_features(L.build_features_labels(status, info, C), max_age_h=MAX_AGE_H)
fl.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(FL_TABLE)
fl = spark.table(FL_TABLE).where("eligible = 1")
has_wx = F.col("wx_retrieved_at_utc").isNotNull()
bounds = fl.agg(F.min("prediction_time_utc").alias("t0"), F.max("prediction_time_utc").alias("t1"), F.count("*").alias("n"),
                F.min(F.when(has_wx, F.col("prediction_time_utc"))).alias("wx_first"),
                F.max(F.when(has_wx, F.col("prediction_time_utc"))).alias("wx_last")).first()
timer.stop(rows=bounds["n"])
cov = L.weather_coverage(fl)
print(f"eligible rows {bounds['n']:,}: {bounds['t0']} -> {bounds['t1']}; rows with weather {bounds['wx_first']} -> {bounds['wx_last']}")
print("weather coverage (all rows):", cov)
assert cov["forecast_after_t"] == 0, "look-ahead: a forecast retrieved after t was used"
if bounds["wx_first"] is None:
    raise ValueError(f"No forecast matched any row. Check that {C.WEATHER_FORECAST_TABLE} and {C.WEATHER_MAPPING_TABLE} "
                     "exist in THIS workspace and that wf_01 has been running.")

# COMMAND ----------

# MAGIC %md ## 2 · Rolling windows (as in `12`): train · validation (threshold) · evaluation, 60-min embargo

# COMMAND ----------

emb = dt.timedelta(minutes=C.EMBARGO_MIN)
# Daily weather coverage -> stretches of consecutive well-covered days.
daily = (fl.groupBy(F.to_date("prediction_time_utc").alias("day"))
           .agg(F.count("*").alias("rows"), F.avg(has_wx.cast("int")).alias("coverage"),
                F.max(F.when(has_wx, F.col("prediction_time_utc"))).alias("last_wx_t"))
           .orderBy("day").toPandas())
daily["day"] = pd.to_datetime(daily["day"])
good = daily[daily["coverage"] >= MIN_COVERED_DAY].reset_index(drop=True)
stretches = []
if len(good):
    run_id = (good["day"].diff() != pd.Timedelta(days=1)).cumsum()
    for _, g in good.groupby(run_id):
        stretches.append({"first_day": g["day"].min().date(), "last_day": g["day"].max().date(),
                          "days": len(g), "end_t": g["last_wx_t"].max()})
stretches = pd.DataFrame(stretches)
print("days with weather on at least", f"{MIN_COVERED_DAY:.0%}", "of rows, as consecutive stretches:")
display(stretches)
if stretches.empty:
    raise ValueError("No day has enough weather coverage. Is wf_01 running, and are its tables in this workspace?")
long_enough = stretches[stretches["days"] >= MIN_STRETCH_DAYS]
chosen = (long_enough.iloc[-1] if len(long_enough) else stretches.sort_values("days").iloc[-1])
if DATA_END == "auto":
    t1 = pd.Timestamp(chosen["end_t"]).to_pydatetime()      # end of the latest stretch long enough to test on
    print(f"auto: using the stretch {chosen['first_day']} -> {chosen['last_day']} ({chosen['days']} days)")
elif DATA_END in ("", "latest"):
    t1 = bounds["t1"]
else:
    t1 = pd.Timestamp(DATA_END).to_pydatetime()
fl = fl.where(F.col("prediction_time_utc") <= F.lit(t1))
print(f"data end: {t1} ({DATA_END})")

# Window sizes: fit the covered stretch (about 40% evaluation, 30% validation, the rest trains with weather).
covered_days = int(stretches[(pd.to_datetime(stretches["last_day"]) <= pd.Timestamp(t1))]["days"].iloc[-1]) \
    if (pd.to_datetime(stretches["last_day"]) <= pd.Timestamp(t1)).any() else int(chosen["days"])
EVAL_DAYS = int(EVAL_DAYS_SET) if EVAL_DAYS_SET != "auto" else max(2, round(covered_days * 0.4))
VAL_DAYS = int(VAL_DAYS_SET) if VAL_DAYS_SET != "auto" else max(1, round(covered_days * 0.3))
print(f"windows: evaluation {EVAL_DAYS} d, validation {VAL_DAYS} d (covered stretch {covered_days} d)")
eval_start = t1 - dt.timedelta(days=EVAL_DAYS) + dt.timedelta(minutes=C.GRID_MIN)
val_start = eval_start - emb - dt.timedelta(days=VAL_DAYS)
train_end = val_start - emb
train_start = bounds["wx_first"] if TRAIN_ROWS == "forecast_period" else bounds["t0"]
t = F.col("prediction_time_utc")
windows = {"train": fl.where((t >= F.lit(train_start)) & (t < F.lit(train_end))),
           "val": fl.where((t >= F.lit(val_start)) & (t < F.lit(eval_start - emb))),
           "eval": fl.where(t >= F.lit(eval_start))}
print(f"train {train_start} -> {train_end} | val {val_start} -> {eval_start - emb} | eval {eval_start} -> {t1}")

for name in ("val", "eval"):
    c = L.weather_coverage(windows[name])
    print(f"{name}: weather on {c['share_with_forecast']:.1%} of {c['rows']:,} rows")
    if c["share_with_forecast"] < MIN_EVAL_WEATHER_COVERAGE:
        raise ValueError(f"Only {c['share_with_forecast']:.0%} of {name} rows have a forecast (need "
                         f"{MIN_EVAL_WEATHER_COVERAGE:.0%}). The collector had gaps: raise max_forecast_age_h "
                         f"(e.g. 12), set data_end earlier, or shorten eval_days / val_days.")
ev_counts = windows["eval"].agg(F.sum("empty_label").alias("e"), F.sum("full_label").alias("f")).first()
if min(ev_counts["e"] or 0, ev_counts["f"] or 0) < MIN_EVAL_EVENTS:
    raise ValueError(f"Too few events in the evaluation window (empty {ev_counts['e']}, full {ev_counts['f']}).")

timer.start("pull_to_pandas")
n_train = windows["train"].count()
train_fit = windows["train"]
if n_train > C.TRAIN_MAX_ROWS:
    train_fit = train_fit.sample(fraction=C.TRAIN_MAX_ROWS / n_train, seed=C.RANDOM_STATE)
cols = ["station_id", "prediction_time_utc", *L.FEATURE_COLS_SPARK, *WX, "empty_label", "full_label"]
frames = {"train": train_fit}
for k in ("val", "eval"):
    frames[k], _ = L.sample_station_days(windows[k], C.EVAL_MAX_ROWS, C.RANDOM_STATE)
pdf = {k: v.select(*cols).toPandas() for k, v in frames.items()}
for d in pdf.values():
    d["prediction_time_utc"] = pd.to_datetime(d["prediction_time_utc"])
timer.stop(rows=sum(len(d) for d in pdf.values()))
print({k: len(v) for k, v in pdf.items()}, "| train rows with weather:", f"{pdf['train']['wx_forecast_age_min'].notna().mean():.1%}")

# COMMAND ----------

# MAGIC %md ## 3 · Priors (training window only, out-of-fold on training rows), shared by both variants

# COMMAND ----------

timer.start("priors")
train_days = (pdf["train"]["prediction_time_utc"].max() - pdf["train"]["prediction_time_utc"].min()).days
fold_days = C.PRIOR_OOF_FOLD_DAYS if train_days >= 2 * C.PRIOR_OOF_FOLD_DAYS else 2   # short window needs shorter folds
t0_prior = windows["train"].agg(F.min("prediction_time_utc")).first()[0]
counts = L.prior_counts_spark(windows["train"], t0_prior, fold_days)
priors = L.priors_from_counts(counts, C.PRIOR_SMOOTHING_M)
tr = L.join_priors(pdf["train"], priors)
tr["prior_empty"], tr["prior_full"] = L.oof_priors_from_counts(tr, counts, C.PRIOR_SMOOTHING_M, t0_prior, fold_days)
va, ev = L.join_priors(pdf["val"], priors), L.join_priors(pdf["eval"], priors)
timer.stop(rows=len(priors), fold_days=fold_days)

def X(d, with_weather):
    feats = BASE + (WX if with_weather else [])
    return d[feats].apply(pd.to_numeric, errors="coerce").astype("float64")

# COMMAND ----------

# MAGIC %md ## 4 · Train both variants, score validation and evaluation

# COMMAND ----------

def onset_stats(d, p, thr, target):
    now = "is_empty_now" if target == "empty" else "is_full_now"
    m = (d[now] == 0).to_numpy()
    y, q = d[f"{target}_label"].to_numpy()[m], p[m]
    flagged = q >= thr
    return {"onset_events": int(y.sum()), "onset_caught": int((flagged & (y == 1)).sum()),
            "onset_pr_auc": float(average_precision_score(y, q)) if 0 < y.sum() < len(y) else float("nan")}

block = (ev["station_id"].astype(str) + "|" + ev["prediction_time_utc"].dt.strftime("%Y-%m-%d")).to_numpy()
rain = (ev["wx_rain_now"] == 1).to_numpy()
rows, models = [], {}
for target in C.TARGETS:
    ycol = f"{target}_label"
    y = ev[ycol].to_numpy(float)
    now = "is_empty_now" if target == "empty" else "is_full_now"
    rates = tr.groupby(now)[ycol].mean()
    brier_pers = brier_score_loss(y, ev[now].map(rates).fillna(rates.mean()).to_numpy(float))
    p = {}
    for variant, ww in (("no_weather", False), ("weather", True)):
        timer.start(f"fit_{target}_{variant}")
        est = L.make_models(C.RANDOM_STATE)["hgb"].fit(X(tr, ww), tr[ycol])
        timer.stop(rows=len(tr))
        thr = L.best_f1_threshold(va[ycol].to_numpy(), est.predict_proba(X(va, ww))[:, 1])
        p[variant] = est.predict_proba(X(ev, ww))[:, 1]
        models[(target, variant)] = est
        m = L.classification_metrics(y, p[variant], thr)
        rows.append({"target": target, "variant": variant, "threshold": thr, "eval_pr_auc": m["pr_auc"],
                     "eval_brier": m["brier"], "eval_brier_skill_vs_persistence": 1 - m["brier"] / brier_pers,
                     "eval_precision": m["precision"], "eval_recall": m["recall"],
                     "eval_rain_rows": int(rain.sum()),
                     "eval_rain_brier": float(brier_score_loss(y[rain], p[variant][rain])) if rain.any() else float("nan"),
                     **{f"eval_{k}": v for k, v in onset_stats(ev, p[variant], thr, target).items()}})
    bs = L.paired_bootstrap(y, p["weather"], p["no_weather"], block, n_boot=N_BOOT, seed=C.RANDOM_STATE)
    verdict = L.bootstrap_verdict(bs)
    for r in rows[-2:]:
        r.update({"d_brier": bs["d_brier"], "d_brier_lo": bs["d_brier_ci"][0], "d_brier_hi": bs["d_brier_ci"][1],
                  "d_pr_auc": bs["d_pr_auc"], "d_pr_auc_lo": bs["d_pr_auc_ci"][0], "d_pr_auc_hi": bs["d_pr_auc_ci"][1],
                  "verdict": verdict})
    a, b = rows[-2], rows[-1]
    print(f"[{target}] PR-AUC {a['eval_pr_auc']:.3f} -> {b['eval_pr_auc']:.3f} "
          f"(Δ {bs['d_pr_auc']:+.4f}, CI [{bs['d_pr_auc_ci'][0]:+.4f}, {bs['d_pr_auc_ci'][1]:+.4f}]) | "
          f"Brier {a['eval_brier']:.5f} -> {b['eval_brier']:.5f} "
          f"(Δ {bs['d_brier']:+.6f}, CI [{bs['d_brier_ci'][0]:+.6f}, {bs['d_brier_ci'][1]:+.6f}]) | "
          f"onsets caught {a['eval_onset_caught']} -> {b['eval_onset_caught']} of {a['eval_onset_events']} -> {verdict.upper()}")

res = pd.DataFrame(rows)
display(res)

# COMMAND ----------

# MAGIC %md ## 5 · How much does the weather model use weather? (evaluation-window permutation importance)

# COMMAND ----------

rng = np.random.default_rng(C.RANDOM_STATE)
imp = []
for target in C.TARGETS:
    est, y = models[(target, "weather")], ev[f"{target}_label"].to_numpy()
    Xe = X(ev, True)
    base = average_precision_score(y, est.predict_proba(Xe)[:, 1])
    drops = []
    for _ in range(3):
        Xp = Xe.copy()
        Xp[WX] = Xp[WX].to_numpy()[rng.permutation(len(Xp))]
        drops.append(base - average_precision_score(y, est.predict_proba(Xp)[:, 1]))
    imp.append({"target": target, "pr_auc": base, "drop_when_weather_shuffled": float(np.mean(drops))})
display(pd.DataFrame(imp))

# COMMAND ----------

# MAGIC %md ## 6 · Decision, save, log (dry run: nothing is registered)

# COMMAND ----------

verdicts = {t: res[res.target == t]["verdict"].iloc[0] for t in C.TARGETS}
weather_wins = any(v == "better" for v in verdicts.values()) and not any(v in ("worse", "mixed") for v in verdicts.values())
decision = "weather wins: add to 04 and 12" if weather_wins else "weather does not win: keep models without weather"
res["overall_decision"], res["train_rows_mode"], res["scope"], res["run_ts"] = decision, TRAIN_ROWS, C.SCOPE, RUN_TS
for k, v in {"train_start_utc": train_start, "train_end_utc": train_end, "val_start_utc": val_start,
             "eval_start_utc": eval_start, "data_end_utc": t1}.items():
    res[k] = pd.Timestamp(v)
res["train_rows"], res["eval_rows"] = len(tr), len(ev)
res["data_end_setting"], res["max_forecast_age_h"] = DATA_END, MAX_AGE_H
res["train_rows_with_weather"] = float(tr["wx_forecast_age_min"].notna().mean())
res["eval_weather_coverage"] = float(ev["wx_forecast_age_min"].notna().mean())

spark.createDataFrame(res).write.mode("append").option("mergeSchema", "true").saveAsTable(OUT_TABLE)
with mlflow.start_run(run_name=f"weather_live_{C.SCOPE}_{TRAIN_ROWS}_{RUN_TS:%Y%m%d_%H%M}"):
    mlflow.log_params({"scope": C.SCOPE, "train_rows": TRAIN_ROWS, "eval_days": EVAL_DAYS, "n_boot": N_BOOT,
                       "weather_features": json.dumps(WX), "eval_start_utc": str(eval_start), "decision": decision,
                       "data_end": str(t1), "val_days": VAL_DAYS, "max_forecast_age_h": MAX_AGE_H})
    for r in rows:
        mlflow.log_metrics({f"{r['target']}_{r['variant']}_{k}": float(v) for k, v in r.items()
                            if k.startswith(("eval_", "d_")) and isinstance(v, (int, float)) and np.isfinite(v)})
display(timer.save(spark))
print(f"empty: {verdicts['empty']} · full: {verdicts['full']}  =>  {decision.upper()}")
print(f"Saved to {OUT_TABLE}. Production models, priors and live scoring are unchanged.")