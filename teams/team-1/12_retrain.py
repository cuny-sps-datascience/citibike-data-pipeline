# Databricks notebook source
# MAGIC %md
# MAGIC # 12 · Scheduled retraining: challenger vs champion, swap only if better
# MAGIC Runs as a job (every 3 days). Each run:
# MAGIC
# MAGIC 1. **Data:** historical snapshots (`std_station_status_hist`) **plus every live snapshot collected since**
# MAGIC    (`live_station_status`), for the scope's stations. Features and labels are rebuilt the same way as `02`.
# MAGIC 2. **Rolling windows** ending at the newest labelled time: **evaluation** = last `eval_days` (default 7),
# MAGIC    **validation** = the 7 days before it (threshold), **training** = everything earlier; 60-min embargo between each.
# MAGIC 3. **Challenger:** the champion recipe (gradient boosting, same features, out-of-fold station × hour priors)
# MAGIC    retrained on the newer training window.
# MAGIC 4. **Comparison** on the evaluation window, which neither model has seen: the champion as it runs in production
# MAGIC    (its model, threshold and current `station_priors`) vs the challenger (new model, new priors).
# MAGIC    Paired block bootstrap over station-days, 95% CIs.
# MAGIC 5. **Swap rule:** the challenger pair (empty + full models and their priors, which go together) replaces the
# MAGIC    champion pair only if at least one target is **significantly better** (ΔBrier CI below 0 or ΔPR-AUC CI above 0)
# MAGIC    and **neither** target is significantly worse. Otherwise the champion stays.
# MAGIC 6. **Swap = relabel:** the new versions get the alias `champion` (the next `04_score_live` run uses them);
# MAGIC    the old ones keep the alias `previous_champion` and the old priors are kept in `station_priors_previous`
# MAGIC    for one-step rollback (see the last cell).
# MAGIC 7. **Log:** one row per target in `retrain_log`; step runtimes in `run_timings`.
# MAGIC
# MAGIC Widgets: `scope` (mvp = the live system; full = the full-network models), `eval_days`, `dry_run`
# MAGIC (true = compare and log, never swap). Run once by hand with `dry_run = true` before scheduling.

# COMMAND ----------

dbutils.widgets.dropdown("scope", "full", ["mvp", "full"], "Station scope")
dbutils.widgets.text("eval_days", "7", "Evaluation window (days)")
dbutils.widgets.dropdown("dry_run", "false", ["true", "false"], "Dry run (never swap)")
import os, sys, json, time, datetime as dt
os.environ["CITIBIKE_SCOPE"] = dbutils.widgets.get("scope")
sys.path.insert(0, os.getcwd())
import importlib, config as C, citibike_lib as L
importlib.reload(C); importlib.reload(L)
L.init_spark(spark)
import numpy as np, pandas as pd
import mlflow
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from sklearn.metrics import average_precision_score, brier_score_loss

EVAL_DAYS = int(dbutils.widgets.get("eval_days"))
VAL_DAYS = 7
DRY_RUN = dbutils.widgets.get("dry_run") == "true"
MIN_EVAL_DAYS_COVERED = 5          # skip if the collector was off for most of the window
MIN_EVAL_EVENTS = 100              # per target; too few events -> no reliable comparison
N_BOOT = 200
PREV_ALIAS = "previous_champion"
RUN_TS = dt.datetime.utcnow()

mlflow.set_registry_uri("databricks-uc")
client = MlflowClient()
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/{C.EXPERIMENT_NAME}")
LOG_TABLE, FL_TABLE = C.fq_out("retrain_log"), C.fq_out("features_labels_retrain")
PRIORS_PREV = C.fq_out("station_priors_previous")
timer = L.StepTimer("12_retrain")
print(f"scope={C.SCOPE} (models {C.MODEL_NAMES}); eval {EVAL_DAYS} d, val {VAL_DAYS} d; dry_run={DRY_RUN}")

def log_rows(rows):
    df = pd.DataFrame(rows)
    df["run_ts"], df["scope"], df["dry_run"] = RUN_TS, C.SCOPE, DRY_RUN
    for c in df.columns:
        if df[c].dtype == object:
            df[c] = df[c].astype(str)
    sdf = spark.createDataFrame(df)
    if spark.catalog.tableExists(LOG_TABLE):                 # line up with the existing log's columns
        existing = spark.table(LOG_TABLE).schema
        for f in existing:
            if f.name not in sdf.columns:
                sdf = sdf.withColumn(f.name, F.lit(None).cast(f.dataType))
            else:
                sdf = sdf.withColumn(f.name, F.col(f.name).cast(f.dataType))
        sdf = sdf.select(*[f.name for f in existing], *[c for c in sdf.columns if c not in existing.fieldNames()])
    sdf.write.mode("append").option("mergeSchema", "true").saveAsTable(LOG_TABLE)
    return df

def stop(reason):
    print("SKIPPED:", reason)
    log_rows([{"target": t, "decision": "skipped", "reason": reason} for t in C.TARGETS])
    dbutils.notebook.exit(f"skipped: {reason}")

# COMMAND ----------

# MAGIC %md ## 1 · Historical + live snapshots → features and labels

# COMMAND ----------

timer.start("build_data")
stations = spark.table(C.T["mvp_stations"]).select("station_id")
hist = spark.table(C.T["std_status_hist"]).select(*L.STD_STATUS_COLS)
if spark.catalog.tableExists(C.T["live_status"]):
    live = spark.table(C.T["live_status"]).select(*L.STD_STATUS_COLS)
    hist_end = hist.agg(F.max("snapshot_ts")).first()[0]
    live = live.where(F.col("snapshot_ts") > F.lit(hist_end))        # live only extends history, never overlaps it
    status = hist.unionByName(live)
else:
    status = hist
status = status.join(stations, "station_id").dropDuplicates(["station_id", "snapshot_ts"])

info = spark.table(C.T["std_info"]).select("station_id", "name", "capacity", "lat", "lon")
if spark.catalog.tableExists(C.T["live_info"]):                       # newest capacity wins (docks get added/removed)
    li = spark.table(C.T["live_info"]).select("station_id", F.col("capacity").alias("cap_live"))
    info = info.join(li, "station_id", "left").withColumn("capacity", F.coalesce("cap_live", "capacity")).drop("cap_live")

fl = L.build_features_labels(status, info, C)
fl.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(FL_TABLE)
fl = spark.table(FL_TABLE).where("eligible = 1")
bounds = fl.agg(F.min("prediction_time_utc").alias("t0"), F.max("prediction_time_utc").alias("t1"), F.count("*").alias("n")).first()
timer.stop(rows=bounds["n"])
print(f"eligible rows {bounds['n']:,}: {bounds['t0']} -> {bounds['t1']}")

# Nothing new since the last successful comparison -> skip (e.g. collector paused).
if spark.catalog.tableExists(LOG_TABLE):
    last = (spark.table(LOG_TABLE).where("decision IN ('swap', 'keep champion')")
                 .where(F.col("scope") == C.SCOPE).agg(F.max("data_end_utc")).first()[0])
    if last is not None and str(bounds["t1"]) <= str(last):
        stop(f"no new labelled data since the last retrain (data ends {bounds['t1']})")

# COMMAND ----------

# MAGIC %md ## 2 · Rolling windows

# COMMAND ----------

emb = dt.timedelta(minutes=C.EMBARGO_MIN)
t1 = bounds["t1"]
eval_start = t1 - dt.timedelta(days=EVAL_DAYS) + dt.timedelta(minutes=C.GRID_MIN)
val_start = eval_start - emb - dt.timedelta(days=VAL_DAYS)
train_end = val_start - emb
t = F.col("prediction_time_utc")
windows = {"train": fl.where(t < F.lit(train_end)),
           "val": fl.where((t >= F.lit(val_start)) & (t < F.lit(eval_start - emb))),
           "eval": fl.where(t >= F.lit(eval_start))}
print(f"train < {train_end} | val {val_start} -> {eval_start - emb} | eval {eval_start} -> {t1}")

ev_cov = windows["eval"].agg(F.countDistinct(F.to_date("prediction_time_utc")).alias("days"),
                             F.sum("empty_label").alias("e"), F.sum("full_label").alias("f")).first()
if ev_cov["days"] < MIN_EVAL_DAYS_COVERED:
    stop(f"evaluation window covers only {ev_cov['days']} days with data (need {MIN_EVAL_DAYS_COVERED})")
if min(ev_cov["e"] or 0, ev_cov["f"] or 0) < MIN_EVAL_EVENTS:
    stop(f"too few events in the evaluation window (empty {ev_cov['e']}, full {ev_cov['f']})")

timer.start("pull_to_pandas")
n_train = windows["train"].count()
train_fit = windows["train"]
if n_train > C.TRAIN_MAX_ROWS:
    train_fit = windows["train"].sample(fraction=C.TRAIN_MAX_ROWS / n_train, seed=C.RANDOM_STATE)
cols = ["station_id", "prediction_time_utc", *L.FEATURE_COLS_SPARK, "empty_label", "full_label"]
frames = {"train": train_fit}
for k in ("val", "eval"):
    frames[k], _ = L.sample_station_days(windows[k], C.EVAL_MAX_ROWS, C.RANDOM_STATE)
pdf = {k: v.select(*cols).toPandas() for k, v in frames.items()}
for d in pdf.values():
    d["prediction_time_utc"] = pd.to_datetime(d["prediction_time_utc"])
timer.stop(rows=sum(len(d) for d in pdf.values()))
print({k: len(v) for k, v in pdf.items()})

# COMMAND ----------

# MAGIC %md ## 3 · Challenger: champion recipe on the newer training window

# COMMAND ----------

timer.start("priors")
t0_prior = windows["train"].agg(F.min("prediction_time_utc")).first()[0]
counts = L.prior_counts_spark(windows["train"], t0_prior, C.PRIOR_OOF_FOLD_DAYS)
new_priors = L.priors_from_counts(counts, C.PRIOR_SMOOTHING_M)
tr = L.join_priors(pdf["train"], new_priors)
pe, pf = L.oof_priors_from_counts(tr, counts, C.PRIOR_SMOOTHING_M, t0_prior, C.PRIOR_OOF_FOLD_DAYS)
tr["prior_empty"], tr["prior_full"] = pe, pf
va_new, ev_new = L.join_priors(pdf["val"], new_priors), L.join_priors(pdf["eval"], new_priors)
timer.stop(rows=len(new_priors))

challenger = {}
for target in C.TARGETS:
    timer.start(f"fit_{target}")
    est = L.make_models(C.RANDOM_STATE)["hgb"].fit(L.to_pandas_features(tr), tr[f"{target}_label"])
    timer.stop(rows=len(tr))
    p_val = est.predict_proba(L.to_pandas_features(va_new))[:, 1]
    challenger[target] = {"model": est, "threshold": L.best_f1_threshold(va_new[f"{target}_label"], p_val),
                          "p_eval": est.predict_proba(L.to_pandas_features(ev_new))[:, 1]}

# COMMAND ----------

# MAGIC %md ## 4 · Champion as it runs in production, on the same evaluation rows

# COMMAND ----------

cur_priors = spark.table(C.T["station_priors"]).toPandas()
ev_cur = L.join_priors(pdf["eval"], cur_priors)
champion = {}
for target in C.TARGETS:
    name = C.MODEL_NAMES[target]
    mv = client.get_model_version_by_alias(name, C.MODEL_ALIAS)
    model = mlflow.sklearn.load_model(f"models:/{name}@{C.MODEL_ALIAS}")
    champion[target] = {"version": mv.version, "threshold": float(mv.tags.get("threshold", 0.5)),
                        "p_eval": model.predict_proba(L.to_pandas_features(ev_cur))[:, 1]}

# COMMAND ----------

# MAGIC %md ## 5 · Compare and decide

# COMMAND ----------

ev = pdf["eval"]
block = (ev["station_id"].astype(str) + "|" + ev["prediction_time_utc"].dt.strftime("%Y-%m-%d")).to_numpy()
rows, verdicts = [], {}
for target in C.TARGETS:
    y = ev[f"{target}_label"].to_numpy(float)
    pc, pn = champion[target]["p_eval"], challenger[target]["p_eval"]
    bs = L.paired_bootstrap(y, pn, pc, block, n_boot=N_BOOT, seed=C.RANDOM_STATE)
    verdicts[target] = L.bootstrap_verdict(bs)
    now_col = "is_empty_now" if target == "empty" else "is_full_now"
    rates = tr.groupby(now_col)[f"{target}_label"].mean()
    pers = ev[now_col].map(rates).fillna(rates.mean()).to_numpy(float)
    rows.append({"target": target, "data_start_utc": bounds["t0"], "data_end_utc": t1,
                 "train_end_utc": train_end, "val_start_utc": val_start, "eval_start_utc": eval_start,
                 "train_rows": n_train, "eval_rows": len(ev), "eval_events": int(y.sum()),
                 "champion_version": str(champion[target]["version"]),
                 "champion_pr_auc": float(average_precision_score(y, pc)), "champion_brier": float(brier_score_loss(y, pc)),
                 "challenger_pr_auc": float(average_precision_score(y, pn)), "challenger_brier": float(brier_score_loss(y, pn)),
                 "persistence_brier": float(brier_score_loss(y, pers)),
                 "d_brier": bs["d_brier"], "d_brier_lo": bs["d_brier_ci"][0], "d_brier_hi": bs["d_brier_ci"][1],
                 "d_pr_auc": bs["d_pr_auc"], "d_pr_auc_lo": bs["d_pr_auc_ci"][0], "d_pr_auc_hi": bs["d_pr_auc_ci"][1],
                 "verdict": verdicts[target], "challenger_threshold": challenger[target]["threshold"]})
    print(f"[{target}] champion v{champion[target]['version']}: PR-AUC {rows[-1]['champion_pr_auc']:.3f}, "
          f"Brier {rows[-1]['champion_brier']:.5f} | challenger: PR-AUC {rows[-1]['challenger_pr_auc']:.3f}, "
          f"Brier {rows[-1]['challenger_brier']:.5f} | ΔBrier CI [{bs['d_brier_ci'][0]:+.6f}, {bs['d_brier_ci'][1]:+.6f}], "
          f"ΔPR-AUC CI [{bs['d_pr_auc_ci'][0]:+.4f}, {bs['d_pr_auc_ci'][1]:+.4f}] -> {verdicts[target]}")

swap = any(v == "better" for v in verdicts.values()) and not any(v in ("worse", "mixed") for v in verdicts.values())
decision = "swap" if swap and not DRY_RUN else ("would swap (dry run)" if swap else "keep champion")
reason = ("challenger significantly better on at least one target and not worse on the other" if swap
          else "challenger not significantly better without being worse elsewhere")
print(f"DECISION: {decision} ({reason})")

# COMMAND ----------

# MAGIC %md ## 6 · Swap (relabel) and log

# COMMAND ----------

new_versions = {}
with mlflow.start_run(run_name=f"retrain_{C.SCOPE}_{RUN_TS:%Y%m%d_%H%M}"):
    mlflow.log_params({"scope": C.SCOPE, "eval_days": EVAL_DAYS, "val_days": VAL_DAYS, "dry_run": DRY_RUN,
                       "train_end_utc": str(train_end), "data_end_utc": str(t1), "decision": decision})
    for r in rows:
        mlflow.log_metrics({f"{r['target']}_{k}": r[k] for k in ("champion_brier", "challenger_brier", "champion_pr_auc",
                                                               "challenger_pr_auc", "d_brier", "d_pr_auc")})
    if decision == "swap":
        timer.start("swap")
        # 1) keep the old priors for rollback, then install the challenger's priors
        spark.table(C.T["station_priors"]).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(PRIORS_PREV)
        spark.createDataFrame(new_priors).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(C.T["station_priors"])
        # 2) register both challengers; move aliases
        Xs = L.to_pandas_features(tr.head(500))
        for target in C.TARGETS:
            name, ch = C.MODEL_NAMES[target], challenger[target]
            kw = dict(signature=infer_signature(Xs, ch["model"].predict_proba(Xs)[:, 1]),
                      input_example=Xs.head(5), registered_model_name=name)
            try:
                info_ = mlflow.sklearn.log_model(ch["model"], name=f"model_{target}", **kw)
            except TypeError:
                info_ = mlflow.sklearn.log_model(ch["model"], artifact_path=f"model_{target}", **kw)
            mv = getattr(info_, "registered_model_version", None) or max(
                int(v.version) for v in client.search_model_versions(f"name='{name}'"))
            client.set_model_version_tag(name, mv, "threshold", str(ch["threshold"]))
            client.set_model_version_tag(name, mv, "trained_through_utc", str(train_end))
            client.set_registered_model_alias(name, PREV_ALIAS, champion[target]["version"])
            client.set_registered_model_alias(name, C.MODEL_ALIAS, mv)
            new_versions[target] = str(mv)
            print(f"{name}: champion v{champion[target]['version']} -> v{mv} (previous kept as @{PREV_ALIAS})")
        timer.stop()

for r in rows:
    r.update({"decision": decision, "reason": reason, "new_champion_version": new_versions.get(r["target"])})
display(log_rows(rows))
display(timer.save(spark))

# COMMAND ----------

# MAGIC %md ## Rollback (run by hand only if a swap needs undoing)
# MAGIC Set `ROLLBACK = True` and run this cell: the `previous_champion` versions and priors become champion again.

# COMMAND ----------

ROLLBACK = False   # set to True and run this cell to undo the last swap
if ROLLBACK:
    for target in C.TARGETS:
        name = C.MODEL_NAMES[target]
        prev = client.get_model_version_by_alias(name, PREV_ALIAS).version
        client.set_registered_model_alias(name, C.MODEL_ALIAS, prev)
        print(f"{name}: @champion -> v{prev}")
    spark.table(PRIORS_PREV).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(C.T["station_priors"])
    log_rows([{"target": t, "decision": "rollback", "reason": "manual rollback"} for t in C.TARGETS])
