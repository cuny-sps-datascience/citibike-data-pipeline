# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 14 · Model cards (skops)
# MAGIC Builds one **model card** (`README.md`) per champion model (empty, full) with
# MAGIC [skops](https://skops.readthedocs.io). **You write the prose in cell 2**; the code fills in everything that comes
# MAGIC from the pipeline, so the numbers can't drift from the tables:
# MAGIC
# MAGIC | Filled in by code | Source |
# MAGIC |---|---|
# MAGIC | registry name, version, alias, threshold, training dates | Unity Catalog model registry (`@champion`), `split_config` |
# MAGIC | features and hyperparameters | `citibike_lib.MODEL_FEATURES`, the loaded model |
# MAGIC | test-week metrics, comparison with baselines | `model_comparison` (03) |
# MAGIC | reliability plot | `calibration_bins` (03) |
# MAGIC | onsets, station groups, feature importance (if run) | `analysis_*` tables (06) |
# MAGIC | latest retraining check, live accuracy, weather experiment (if run) | `retrain_log` (12), `live_outcomes` (05), `analysis_weather_live` (13) |
# MAGIC
# MAGIC **Output:** `model_cards/<scope>/<target>/README.md` + plots **next to this notebook in the Git folder** (commit them),
# MAGIC and the model itself as a `.skops` file in the volume (`/Volumes/.../raw/model_cards/`), which is too big for Git.
# MAGIC Re-run any time; the card is rebuilt from scratch.

# COMMAND ----------

# MAGIC %pip install -q skops==0.16.0 tabulate

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md ## 1 · Settings

# COMMAND ----------

dbutils.widgets.dropdown("scope", "mvp", ["mvp", "full"], "Station scope")
dbutils.widgets.dropdown("target", "both", ["both", "empty", "full"], "Which model(s)")
import os, sys, json, datetime as dt
os.environ["CITIBIKE_SCOPE"] = dbutils.widgets.get("scope")
sys.path.insert(0, os.getcwd())
import importlib, config as C, citibike_lib as L
importlib.reload(C); importlib.reload(L)
L.init_spark(spark)
import numpy as np, pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import mlflow
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
import skops, skops.io as sio
from skops import card

TARGETS = C.TARGETS if dbutils.widgets.get("target") == "both" else [dbutils.widgets.get("target")]
REPO_DIR = os.getcwd()                                         # Git folder: cards go here so you can commit them
CARD_ROOT = os.path.join(REPO_DIR, "model_cards", C.SCOPE)
MODEL_ROOT = f"{C.VOLUME_PATH}/model_cards/{C.SCOPE}"          # .skops model files (not committed)
mlflow.set_registry_uri("databricks-uc")
client = MlflowClient()
print(f"skops {skops.__version__}; scope={C.SCOPE}; targets={TARGETS}\ncards -> {CARD_ROOT}\nmodels -> {MODEL_ROOT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · ✍️ Your writing
# MAGIC Replace each `TODO` with your own text (Markdown works: **bold**, lists, links). Placeholders, filled in per card:
# MAGIC `{target}` → *empty* / *full*; `{state}` → "no bikes available" / "no open docks"; `{stations}` → number of stations
# MAGIC in this run (e.g. 100 or ~2,300); `{scope}` → "100-station MVP (the live system)" / "full network (…)".
# MAGIC Don't type numbers the code fills in (metrics, dates, counts, threshold): they come from the tables of whoever runs this.
# MAGIC Anything still starting with `TODO` is shown in the card as a visible placeholder, so you can build and look at a
# MAGIC draft at any point. The code adds tables and plots **after** your text in each section.

# COMMAND ----------

TEXT = {
    # One short paragraph: what the model predicts, for whom, what kind of model, who built it.
    "Model description": """This model predicts the probability that a New York City based Citi Bike station will be {target} ({state}) 15 minutes from now. The model is a tool to aid Citi Bike riders. This is a machine learning pipeline that uses several machine learning models to determine the one that performs the best.""",

    # Who should use it and for what; what it should NOT be used for.
    "Model description/Intended uses & limitations": """The intended uses for this model are to be probabilistic indicators as to which stations are likely to have an open dock or available bicycle 15 minutes from now. A secondary use may be by Citi Bike themselves to aid in determining what area or stations may spend a significant percentage of time at or near a target state, either full or empty. Out of scope uses would include longer than 15 minute horizons, bike type specificity, and deterministic status of stations as the model primarily provides probabilities of being in the target state 15 minutes from now.""",

    # Where the data comes from, period, how rows/labels are built. Facts table is added below by code.
    "Model description/Training data": """The training data comes from Citi Bike. Citi Bike station status is provided by Citi Bike at an approximately 5 minute frequency through the live General Bikeshare Feed Specification (GBFS). The model is trained on an archive of Citi Bike snapshots. The live GBFS feed is used for scoring and retraining. The data is time-series based. Each row contains a station at one 15 minute time point. Features are the current state (bikes, docks, fill ratio), change over 15/30/60 minutes, time of day and week, the station's usual {target} rate for that hour, capacity, and how fresh the report is.""",

    # How it was trained: split, priors, model choice, threshold. Hyperparameters table is added below by code.
    "Model description/Training Procedure": """Data is split chronologically in time series to avoid leakage. The final model is selected based on validation. Models tested include logistic regression and gradient boosting. Validation selected the gradient boosting classifier as the one utilized by the model.""",

    # How to read the numbers that follow. Metrics, comparison table and plots are added below by code.
    "Model description/Evaluation Results": """Model performance is evaluated using Area Under the Precision-Recall Curve (PR-AUC) and Brier score. The models are evaluated on their ability to outperform persistence, which is predicting that a station's state 15 minutes from now is equal to its state now. Overall, the goal is for the model to outperform a prediction of persistence, with a secondary goal of minimizing the Brier score.""",

    # Known weaknesses and risks: data drift, onsets, stations outside the sample, weather result, feed outages.
    "Model description/Limitations and risks": """Known limitations and weaknesses include evaluating on an older or stale feed snapshot. The model requires one within ten minutes. Weather was tested in the model and was not adopted. The major limitation is onsets; the model catches a minority of stations that are about to become empty or full. A user should be aware of this limitation.""",

    "Model Card Authors": """Candace Grant, Sean Amato, Keith Rafferty, Maxfield Raynolds.""",
    "Model Card Contact": """CUNY-SPS Data Science, Data 622, Fall 2026, Professor George Hagstrom. https://github.com/cuny-sps-datascience/citibike-data-pipeline/tree/main/teams/team-1""",
    "Citation": """Not applicable. Data: Citi Bike / Lyft GBFS; course archive.""",
}
STATE = {"empty": "no bikes available", "full": "no open docks"}

# COMMAND ----------

# MAGIC %md ## 3 · Gather facts, metrics and plots from the pipeline

# COMMAND ----------

def table(name):
    """A project table as pandas, or None if it doesn't exist (optional sections are skipped)."""
    full = C.fq_out(name) if not name.startswith("workspace.") else name
    return spark.table(full).toPandas() if spark.catalog.tableExists(full) else None

def md(df, floatfmt=".4f"):
    """DataFrame -> Markdown table (rendered inside the card)."""
    return df.to_markdown(index=False, floatfmt=floatfmt)

SCOPE_DESC = {"mvp": "100-station MVP (the live system)", "full": "full network (every station with enough history)"}

def write(text, target):
    n_st = f"{len(stations):,}" if stations is not None else "?"
    text = (text.replace("{target}", target).replace("{state}", STATE[target])
                .replace("{stations}", n_st).replace("{scope}", SCOPE_DESC[C.SCOPE])).strip()
    return f"*[{text}]*" if text.startswith("TODO") else text

split = table("split_config")
cmp_all = table("model_comparison")
calib = table("calibration_bins")
stations = table("mvp_stations")
by_stratum, transitions, importance = table("analysis_by_stratum"), table("analysis_transition_metrics"), table("analysis_permutation_importance")
retrain = table("retrain_log")
weather = table("analysis_weather_live")
live = spark.table(C.T["live_outcomes"]).toPandas() if C.SCOPE == "mvp" and spark.catalog.tableExists(C.T["live_outcomes"]) else None
if cmp_all is None or split is None:
    raise ValueError("model_comparison / split_config not found for this scope: run 03_train_evaluate first.")
sp = split.iloc[0]
print("optional sections found:", {k: v is not None for k, v in
      {"by_stratum": by_stratum, "transitions": transitions, "importance": importance,
       "retrain_log": retrain, "weather": weather, "live_outcomes": live}.items()})

# COMMAND ----------

# MAGIC %md ## 4 · Build and save one card per target

# COMMAND ----------

def build_card(target):
    name = C.MODEL_NAMES[target]
    mv = client.get_model_version_by_alias(name, C.MODEL_ALIAS)
    model = mlflow.sklearn.load_model(f"models:/{name}@{C.MODEL_ALIAS}")
    out_dir = os.path.join(CARD_ROOT, target)
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(MODEL_ROOT, exist_ok=True)

    # The model in skops format (safe to load: no arbitrary code, unlike pickle)
    model_file = f"{MODEL_ROOT}/citibike_{target}_15m_v{mv.version}.skops"
    sio.dump(model, model_file)
    untrusted = sio.get_untrusted_types(file=model_file)

    cmp_t = cmp_all[cmp_all.target == target].copy()
    champ_name = type(model).__name__
    champ_row = cmp_t[cmp_t.model == ("hgb" if "HistGradient" in champ_name else "logreg")].iloc[0]
    pers_row = cmp_t[cmp_t.model == "persistence_calibrated"].iloc[0]
    trained_through = mv.tags.get("trained_through_utc")

    c = card.Card(model, template=None, model_diagram=False)
    cwd = os.getcwd()
    os.chdir(out_dir)                         # plots are written and referenced by file name inside the card's folder
    try:
        _fill(c, target, name, mv, model, model_file, untrusted, cmp_t, champ_name, champ_row, pers_row, trained_through, out_dir)
        c.save("README.md")
    finally:
        os.chdir(cwd)
    todo = [k for k, v in TEXT.items() if v.strip().startswith("TODO")]
    print(f"[{target}] card -> {out_dir}/README.md | model v{mv.version} -> {model_file} "
          f"({len(untrusted)} types to trust when loading) | sections still TODO: {todo or 'none'}")
    return c


def _fill(c, target, name, mv, model, model_file, untrusted, cmp_t, champ_name, champ_row, pers_row, trained_through, out_dir):

    # --- Model description -------------------------------------------------------------------------------
    c.add(**{"Model description": write(TEXT["Model description"], target)})
    facts = pd.DataFrame([
        ("Predicts", f"P(station is {target}: {STATE[target]}) {C.HORIZON_MIN} minutes after time t"),
        ("Model", f"scikit-learn {champ_name}"),
        ("Registry name", f"`{name}`, version {mv.version} (alias `@{C.MODEL_ALIAS}`)"),
        ("Decision threshold", f"{float(mv.tags.get('threshold', 'nan')):.3f} (max F1 on validation)"),
        ("Scope", f"{C.SCOPE}: {len(stations) if stations is not None else '?'} stations"),
        ("Trained on data through", trained_through or f"{sp.val_start_utc} minus {int(sp.embargo_min)}-min embargo"),
        ("Card generated", f"{dt.datetime.utcnow():%Y-%m-%d %H:%M} UTC with skops {skops.__version__}"),
    ], columns=["Item", "Value"])
    c.add(**{"Model description/Model details": md(facts)})

    # --- Intended uses ------------------------------------------------------------------------------------
    c.add(**{"Model description/Intended uses & limitations": write(TEXT["Model description/Intended uses & limitations"], target)})

    # --- Training data ------------------------------------------------------------------------------------
    data_facts = pd.DataFrame([
        ("Grid", f"one row per station every {C.GRID_MIN} min (UTC)"),
        ("State at t", f"latest snapshot in (t − {C.ASOF_TOLERANCE_MIN} min, t]"),
        ("Label", f"{target}_label = 1 if {STATE[target]} at t + {C.HORIZON_MIN} min"),
        ("Data window", f"{sp.data_start_utc} → {sp.data_end_utc}"),
        ("Training", f"before {sp.val_start_utc} (minus {int(sp.embargo_min)}-min embargo)"),
        ("Validation", f"{sp.val_start_utc} → {sp.test_start_utc}"),
        ("Test", f"{sp.test_start_utc} → {sp.data_end_utc}"),
        ("Test rows / events", f"{int(champ_row.test_n):,} rows, {int(champ_row.test_positives):,} {target} "
                               f"({champ_row.test_prevalence:.1%})"),
    ], columns=["Item", "Value"])
    c.add(**{"Model description/Training data": write(TEXT["Model description/Training data"], target)
             + "\n\n" + md(data_facts)})
    feats = pd.DataFrame({"feature": L.MODEL_FEATURES})
    c.add(folded=True, **{"Model description/Training data/Features": md(feats)})

    # --- Training procedure + hyperparameters -------------------------------------------------------------
    c.add(**{"Model description/Training Procedure": write(TEXT["Model description/Training Procedure"], target)})
    c.add_hyperparams(section="Model description/Training Procedure/Hyperparameters",
                      description="Hyperparameters of the registered model (read from the model itself).")

    # --- Evaluation results ---------------------------------------------------------------------------------
    c.add(**{"Model description/Evaluation Results": write(TEXT["Model description/Evaluation Results"], target)})
    c.add_metrics(section="Model description/Evaluation Results/Test week",
                  description=f"Champion on the held-out test week ({sp.test_start_utc:%b %d} – {sp.data_end_utc:%b %d}), "
                              "threshold chosen on validation; the test week was scored once."
                              + (" These are the metrics of the model selected in `03`; the current champion version was "
                                 "retrained later by `12_retrain` (see Recent retraining checks)." if trained_through else ""),
                  **{"PR-AUC": round(champ_row.test_pr_auc, 4), "ROC-AUC": round(champ_row.test_roc_auc, 4),
                     "Brier score": round(champ_row.test_brier, 5),
                     "Brier skill vs calibrated persistence": f"{1 - champ_row.test_brier / pers_row.test_brier:.1%}",
                     "Precision": round(champ_row.test_precision, 3), "Recall": round(champ_row.test_recall, 3),
                     "F1": round(champ_row.test_f1, 3), "Event rate": f"{champ_row.test_prevalence:.2%}"})
    comp = (cmp_t[["model", "val_pr_auc", "test_pr_auc", "test_roc_auc", "test_brier", "test_precision", "test_recall"]]
            .sort_values("test_pr_auc", ascending=False))
    c.add(**{"Model description/Evaluation Results/Comparison with baselines":
             "Every candidate on the same rows; persistence = \"the station stays as it is now\".\n\n" + md(comp)})

    # reliability plot
    cb = calib[(calib.target == target) & (calib.n >= 30)] if calib is not None else None
    if cb is not None and len(cb):
        fig, ax = plt.subplots(figsize=(4.6, 4.2))
        ax.plot([0, 1], [0, 1], ls="--", color="#8a8985", lw=1, label="perfect calibration")
        for m_, col in (("persistence_calibrated", "#eb6834"), (champ_row.model, "#2a78d6")):
            d = cb[cb.model == m_].sort_values("mean_pred")
            ax.plot(d.mean_pred, d.obs_rate, marker="o", color=col, label=m_)
        ax.set_xlabel("mean predicted probability"); ax.set_ylabel("observed rate"); ax.legend(frameon=False)
        ax.set_title(f"Reliability · {target} at t+{C.HORIZON_MIN} (test week)")
        fig.tight_layout(); fig.savefig(os.path.join(out_dir, "reliability.png"), dpi=150); plt.close(fig)
        c.add_plot(description="Bins with at least 30 rows. Points on the dashed line = probabilities can be taken at face value.",
                   alt_text=f"Reliability diagram for the {target} model",
                   **{"Model description/Evaluation Results/Calibration": "reliability.png"})

    if transitions is not None:
        tr = transitions[transitions.target == target][["subset", "rows", "events", "event_rate", "pr_auc_model",
                                                        "pr_auc_no_skill", "precision_model", "recall_model"]]
        c.add(**{"Model description/Evaluation Results/Onsets and recoveries":
                 f"Rows where the state changes within {C.HORIZON_MIN} minutes; persistence catches none of these by definition.\n\n" + md(tr)})
    if by_stratum is not None:
        bs = by_stratum[by_stratum.target == target][["stratum", "rows", "event_rate", "pr_auc_persistence",
                                                      "pr_auc_model", "brier_skill_vs_persistence"]]
        c.add(**{"Model description/Evaluation Results/By station group": md(bs)})
    if importance is not None:
        imp = importance[importance.target == target].sort_values("drop_mean", ascending=True)
        fig, ax = plt.subplots(figsize=(5, 2.8))
        ax.barh(imp.group.str.replace("_", " "), imp.drop_mean, xerr=imp.drop_std, color="#2a78d6")
        ax.set_xlabel("drop in validation PR-AUC when shuffled"); ax.set_title(f"Feature-group importance · {target}")
        fig.tight_layout(); fig.savefig(os.path.join(out_dir, "importance.png"), dpi=150); plt.close(fig)
        c.add_plot(description="Each feature group shuffled together on the validation week (06_analysis).",
                   alt_text=f"Feature-group permutation importance for the {target} model",
                   **{"Model description/Evaluation Results/Feature importance": "importance.png"})

    if retrain is not None and "decision" in retrain:
        r = retrain[(retrain.target == target) & (retrain.decision != "skipped")]
        if len(r):
            r = r.sort_values("run_ts").tail(3)[["run_ts", "eval_start_utc", "data_end_utc", "champion_brier",
                                                 "challenger_brier", "verdict", "decision"]]
            c.add(**{"Model description/Evaluation Results/Recent retraining checks":
                     "Every 3 days `12_retrain` compares a retrained challenger with the champion on the newest 7 days.\n\n" + md(r, ".5f")})
    if live is not None and len(live):
        y, p = live[f"{target}_label"], live[f"p_{target}"]
        lv = pd.DataFrame([("Forecasts with known outcome", f"{len(live):,}"),
                           ("Period", f"{live.prediction_time_utc.min():%Y-%m-%d %H:%M} → {live.prediction_time_utc.max():%Y-%m-%d %H:%M} UTC"),
                           ("Brier score", f"{((p - y) ** 2).mean():.5f}"),
                           ("Mean predicted vs observed rate", f"{p.mean():.4f} vs {y.mean():.4f}")], columns=["Item", "Value"])
        c.add(**{"Model description/Evaluation Results/Live accuracy": md(lv)})
    if weather is not None and len(weather):
        w = weather[weather.target == target].sort_values("run_ts").tail(2)[
            ["variant", "eval_start_utc", "data_end_utc", "eval_pr_auc", "eval_brier", "verdict"]]
        c.add(**{"Model description/Evaluation Results/Weather experiment":
                 "Same model with and without forecast weather on identical rows (`13_weather_live_experiment`).\n\n" + md(w)})

    # --- Limitations ------------------------------------------------------------------------------------------
    c.add(**{"Model description/Limitations and risks": write(TEXT["Model description/Limitations and risks"], target)})

    # --- How to get started -----------------------------------------------------------------------------------
    c.add(**{"How to Get Started with the Model": f"""From Databricks (Unity Catalog registry), using the project's feature code:

```python
import mlflow, config as C, citibike_lib as L
mlflow.set_registry_uri("databricks-uc")
model = mlflow.sklearn.load_model("models:/{name}@{C.MODEL_ALIAS}")
feats = L.build_features_labels(live_status, station_info, C, with_labels=False)    # Spark
pdf = L.join_priors(feats.where("eligible = 1").toPandas(), station_priors_pdf)       # priors from `station_priors`
p_{target} = model.predict_proba(L.to_pandas_features(pdf))[:, 1]                     # flag if >= threshold tag
```

From the `.skops` file (no Databricks needed; skops refuses unknown types instead of running arbitrary code):

```python
import skops.io as sio
untrusted = sio.get_untrusted_types(file="{os.path.basename(model_file)}")   # inspect, then:
model = sio.load("{os.path.basename(model_file)}", trusted=untrusted)
```"""})

    # --- Authors, contact, citation ---------------------------------------------------------------------------
    for sec in ("Model Card Authors", "Model Card Contact", "Citation"):
        c.add(**{sec: write(TEXT[sec], target)})

cards = {t: build_card(t) for t in TARGETS}

# COMMAND ----------

# MAGIC %md ## 5 · Preview
# MAGIC Shows the card for the first target as rendered Markdown. Open the `README.md` in the Git folder to see the file itself.

# COMMAND ----------

first = TARGETS[0]
print(cards[first].get_toc())
readme = open(os.path.join(CARD_ROOT, first, "README.md")).read()
try:
    import markdown
    displayHTML(markdown.markdown(readme, extensions=["tables", "fenced_code"]))
except ImportError:
    print(readme)