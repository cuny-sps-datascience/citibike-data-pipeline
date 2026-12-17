# Databricks notebook source
# MAGIC %md
# MAGIC # 15 · Publish the public results page
# MAGIC Builds one self-contained HTML page from the pipeline's tables and uploads it to the class bucket at
# MAGIC `s3://cuny-sps-citibike-archive/contributions/team-1/public/index.html`, so the class dashboard can link to it.
# MAGIC
# MAGIC * **What the page shows:** the newest 15-minute-ahead forecast for every station (map + highest-risk table),
# MAGIC   live accuracy over the last 24 hours against persistence, and the offline test-week results.
# MAGIC * **Also uploads** `latest_predictions.csv` (one row per station) beside the page, for anyone who wants the numbers.
# MAGIC * **Credentials:** read at run time from the secret scope `team-1-aws` (keys `aws-access-key-id`,
# MAGIC   `aws-secret-access-key`). Nothing secret is stored in code. If the scope is not available (e.g. Free Edition),
# MAGIC   the page is still written to the team volume and the upload is skipped.
# MAGIC * **Schedule:** last task of the 15-minute job (01 → 04 → 05 → 15). Read-only on every table.

# COMMAND ----------

dbutils.widgets.dropdown("publish", "true", ["true", "false"], "Upload to the class bucket")
import os, sys, io, json, html, datetime as dt
sys.path.insert(0, os.getcwd())
import importlib, config as C
importlib.reload(C)
import pandas as pd
from pyspark.sql import functions as F

PUBLISH = dbutils.widgets.get("publish") == "true"
now_utc = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
SITE_DIR = f"{C.VOLUME_PATH}/site"
os.makedirs(SITE_DIR, exist_ok=True)

def table_or_none(name):
    return spark.table(name) if spark.catalog.tableExists(name) else None

def to_local(ts):
    """UTC naive timestamp -> New York time string."""
    if ts is None or pd.isna(ts):
        return "—"
    return pd.Timestamp(ts).tz_localize("UTC").tz_convert(C.LOCAL_TZ).strftime("%a %b %-d, %-I:%M %p")

# COMMAND ----------

# MAGIC %md ## 1 · Newest forecast for every station

# COMMAND ----------

preds_t = table_or_none(C.T["predictions"])
if preds_t is None:
    dbutils.notebook.exit("No predictions table yet: run 04_score_live first.")

latest_t = preds_t.agg(F.max("prediction_time_utc")).first()[0]
info = (spark.table(C.T["live_info"]).select("station_id", "name", "lat", "lon", "capacity")
        if spark.catalog.tableExists(C.T["live_info"]) else None)
latest = preds_t.where(F.col("prediction_time_utc") == F.lit(latest_t))
if info is not None:
    latest = latest.join(info, "station_id", "left")
latest = latest.toPandas()
for col in ("name", "lat", "lon", "capacity"):
    if col not in latest:
        latest[col] = None
latest["name"] = latest["name"].fillna(latest["station_id"])
latest["max_risk"] = latest[["p_empty", "p_full"]].max(axis=1)
latest = latest.sort_values("max_risk", ascending=False)

snapshot_last = spark.table(C.T["live_status"]).agg(F.max("snapshot_ts")).first()[0]
kpi = {
    "forecast_for": to_local(latest["target_time_utc"].iloc[0]) if len(latest) else "—",
    "made_at": to_local(latest_t),
    "stations": int(len(latest)),
    "flag_empty": int(latest["pred_empty"].sum()) if len(latest) else 0,
    "flag_full": int(latest["pred_full"].sum()) if len(latest) else 0,
    "data_age_min": round((now_utc - snapshot_last).total_seconds() / 60, 1) if snapshot_last else None,
    "model_empty": str(latest["model_version_empty"].iloc[0]) if len(latest) else "—",
    "model_full": str(latest["model_version_full"].iloc[0]) if len(latest) else "—",
}
print(kpi)

# COMMAND ----------

# MAGIC %md ## 2 · Live accuracy, last 24 hours (model vs persistence)

# COMMAND ----------

live_rows = []
outcomes_t = table_or_none(C.T["live_outcomes"])
if outcomes_t is not None:
    o = (outcomes_t.where(F.col("prediction_time_utc") >= F.lit(now_utc - dt.timedelta(hours=24)))
         .select("p_empty", "p_full", "pred_empty", "pred_full", "empty_label", "full_label",
                 "num_bikes_available", "num_docks_available").toPandas())
    if len(o):
        from sklearn.metrics import average_precision_score
        persistence = {"empty": (o["num_bikes_available"] == 0).astype(float),
                       "full": (o["num_docks_available"] == 0).astype(float)}
        for t in C.TARGETS:
            y, p, yhat = o[f"{t}_label"].astype(int), o[f"p_{t}"], o[f"pred_{t}"].astype(int)
            both = y.nunique() == 2
            tp, fp, fn = int(((yhat == 1) & (y == 1)).sum()), int(((yhat == 1) & (y == 0)).sum()), int(((yhat == 0) & (y == 1)).sum())
            live_rows.append({
                "target": t, "n": int(len(y)), "rate": float(y.mean()),
                "brier_model": float(((p - y) ** 2).mean()),
                "brier_persistence": float(((persistence[t] - y) ** 2).mean()),
                "pr_auc_model": float(average_precision_score(y, p)) if both else None,
                "precision": tp / (tp + fp) if tp + fp else None,
                "recall": tp / (tp + fn) if tp + fn else None,
            })
for r in live_rows:
    r["brier_skill"] = (1 - r["brier_model"] / r["brier_persistence"]) if r["brier_persistence"] else None
print(live_rows)

# COMMAND ----------

# MAGIC %md ## 3 · Offline test-week results

# COMMAND ----------

test_rows = []
cmp_t = table_or_none(C.T["model_comparison"])
if cmp_t is not None:
    names = {"persistence_calibrated": "Persistence (baseline)", "logreg": "Logistic regression", "hgb": "Gradient boosting"}
    cmp = cmp_t.where(F.col("model").isin(list(names))).toPandas()
    for _, r in cmp.sort_values(["target", "test_pr_auc"], ascending=[True, False]).iterrows():
        test_rows.append({"target": r["target"], "model": names[r["model"]],
                          "pr_auc": float(r["test_pr_auc"]), "brier": float(r["test_brier"]),
                          "precision": float(r["test_precision"]), "recall": float(r["test_recall"])})

# COMMAND ----------

# MAGIC %md ## 4 · Build the page

# COMMAND ----------

def fmt(x, d=3, pct=False):
    if x is None or (isinstance(x, float) and pd.isna(x)):
        return "—"
    return f"{x:.0%}" if pct else f"{x:.{d}f}"

stations_json = json.dumps([
    {"n": str(r.name), "lat": float(r.lat), "lon": float(r.lon), "b": int(r.num_bikes_available),
     "d": int(r.num_docks_available), "pe": round(float(r.p_empty), 3), "pf": round(float(r.p_full), 3)}
    for r in latest.dropna(subset=["lat", "lon"]).itertuples()
], separators=(",", ":")).replace("</", "<\\/")    # safe inside <script>

top_rows = "".join(
    f"<tr><td>{html.escape(str(r.name))}</td><td class=num>{int(r.num_bikes_available)}</td>"
    f"<td class=num>{int(r.num_docks_available)}</td><td class=num>{fmt(r.p_empty, pct=True)}</td>"
    f"<td class=num>{fmt(r.p_full, pct=True)}</td></tr>"
    for r in latest.head(20).itertuples())

live_html = "".join(
    f"<tr><td>{r['target'].title()}</td><td class=num>{r['n']:,}</td><td class=num>{fmt(r['rate'], pct=True)}</td>"
    f"<td class=num>{fmt(r['pr_auc_model'])}</td><td class=num>{fmt(r['brier_model'], 4)}</td>"
    f"<td class=num>{fmt(r['brier_persistence'], 4)}</td><td class=num>{fmt(r['brier_skill'], pct=True)}</td>"
    f"<td class=num>{fmt(r['precision'], pct=True)}</td><td class=num>{fmt(r['recall'], pct=True)}</td></tr>"
    for r in live_rows) or "<tr><td colspan=9 class=muted>Live outcomes appear about 15 minutes after the first forecasts.</td></tr>"

test_html = "".join(
    f"<tr><td>{r['target'].title()}</td><td>{html.escape(r['model'])}</td><td class=num>{fmt(r['pr_auc'])}</td>"
    f"<td class=num>{fmt(r['brier'], 4)}</td><td class=num>{fmt(r['precision'], pct=True)}</td>"
    f"<td class=num>{fmt(r['recall'], pct=True)}</td></tr>"
    for r in test_rows) or "<tr><td colspan=6 class=muted>Run 03_train_evaluate to fill this table.</td></tr>"

age_txt = f"{kpi['data_age_min']:.0f} min" if kpi["data_age_min"] is not None else "—"
updated = to_local(now_utc)

PAGE = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Team 1 · Citi Bike empty/full forecast</title>
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/leaflet/1.9.4/leaflet.min.css">
<script src="https://cdnjs.cloudflare.com/ajax/libs/leaflet/1.9.4/leaflet.min.js"></script>
<style>
 :root{{--ink:#0b0b0b;--ink2:#52514e;--muted:#8a8985;--line:#e4e3df;--bg:#fcfcfb;--empty:#2a78d6;--full:#eb6834}}
 *{{box-sizing:border-box}} body{{margin:0;font:15px/1.5 system-ui,-apple-system,Segoe UI,sans-serif;color:var(--ink);background:var(--bg)}}
 main{{max-width:1100px;margin:0 auto;padding:28px 20px 48px}} h1{{font-size:26px;margin:0 0 4px}} h2{{font-size:18px;margin:34px 0 8px}}
 .sub{{color:var(--ink2);margin:0 0 20px}} .muted{{color:var(--muted)}}
 .kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px}}
 .kpi{{border:1px solid var(--line);border-radius:10px;padding:12px 14px;background:#fff}}
 .kpi b{{display:block;font-size:24px;font-variant-numeric:tabular-nums}} .kpi span{{color:var(--ink2);font-size:13px}}
 #map{{height:480px;border:1px solid var(--line);border-radius:10px}}
 .legend{{display:flex;gap:18px;font-size:13px;color:var(--ink2);margin:8px 0 0}} .dot{{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:6px;vertical-align:middle}}
 table{{width:100%;border-collapse:collapse;background:#fff;border:1px solid var(--line);border-radius:10px;overflow:hidden}}
 th,td{{padding:8px 10px;border-bottom:1px solid var(--line);text-align:left}} th{{font-size:13px;color:var(--ink2);font-weight:600;background:#f6f5f2}}
 td.num,th.num{{text-align:right;font-variant-numeric:tabular-nums}} tr:last-child td{{border-bottom:0}}
 .note{{font-size:13px;color:var(--ink2);margin-top:6px}} footer{{margin-top:36px;font-size:13px;color:var(--muted)}}
</style></head><body><main>
<h1>Will there be a bike, or a dock, in 15 minutes?</h1>
<p class="sub">DATA 622 · Team 1 · Forecast for <b>{html.escape(kpi['forecast_for'])}</b> (New York time) · updated {html.escape(updated)}</p>

<div class="kpis">
 <div class="kpi"><b>{kpi['stations']:,}</b><span>stations forecast</span></div>
 <div class="kpi"><b style="color:var(--empty)">{kpi['flag_empty']:,}</b><span>likely empty (no bikes)</span></div>
 <div class="kpi"><b style="color:var(--full)">{kpi['flag_full']:,}</b><span>likely full (no docks)</span></div>
 <div class="kpi"><b>{age_txt}</b><span>age of newest snapshot</span></div>
</div>

<h2>Map of the newest forecast</h2>
<div id="map"></div>
<div class="legend"><span><i class="dot" style="background:var(--empty)"></i>Higher chance of empty</span>
<span><i class="dot" style="background:var(--full)"></i>Higher chance of full</span><span>Larger dot = higher probability</span></div>

<h2>Highest-risk stations right now</h2>
<table><thead><tr><th>Station</th><th class=num>Bikes now</th><th class=num>Docks now</th><th class=num>P(empty in 15 min)</th><th class=num>P(full in 15 min)</th></tr></thead>
<tbody>{top_rows}</tbody></table>

<h2>Live accuracy, last 24 hours</h2>
<table><thead><tr><th>Target</th><th class=num>Forecasts</th><th class=num>Event rate</th><th class=num>PR-AUC</th>
<th class=num>Brier (model)</th><th class=num>Brier (persistence)</th><th class=num>Brier skill</th><th class=num>Precision</th><th class=num>Recall</th></tr></thead>
<tbody>{live_html}</tbody></table>
<p class="note">Persistence assumes each station stays as it is now. Brier skill is the share of persistence's error the model removes (higher is better).</p>

<h2>Offline test week</h2>
<table><thead><tr><th>Target</th><th>Model</th><th class=num>PR-AUC</th><th class=num>Brier</th><th class=num>Precision</th><th class=num>Recall</th></tr></thead>
<tbody>{test_html}</tbody></table>
<p class="note">Held-out week scored once after all choices were made on the validation week. Live models: empty v{html.escape(kpi['model_empty'])}, full v{html.escape(kpi['model_full'])}.</p>

<footer>Data: Citi Bike GBFS snapshots from the class archive. Models: trained on station state, momentum, time of day and station × hour habits.
Numbers: <a href="latest_predictions.csv">latest_predictions.csv</a>.</footer>
</main>
<script>
const S = {stations_json};
const map = L.map('map', {{scrollWheelZoom:false}}).setView([40.73, -73.97], 12);
L.tileLayer('https://{{s}}.tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png', {{maxZoom:18, attribution:'&copy; OpenStreetMap contributors'}}).addTo(map);
const esc = s => s.replace(/[&<>"]/g, c => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}}[c]));
for (const s of S) {{
  const empty = s.pe >= s.pf, p = Math.max(s.pe, s.pf);
  L.circleMarker([s.lat, s.lon], {{radius: 3 + 9 * p, weight: 0, fillOpacity: 0.25 + 0.65 * p,
    fillColor: empty ? '#2a78d6' : '#eb6834'}})
   .bindTooltip(`<b>${{esc(s.n)}}</b><br>${{s.b}} bikes · ${{s.d}} docks<br>P(empty) ${{Math.round(s.pe*100)}}% · P(full) ${{Math.round(s.pf*100)}}%`)
   .addTo(map);
}}
</script></body></html>"""

csv_cols = ["station_id", "name", "lat", "lon", "capacity", "num_bikes_available", "num_docks_available",
            "p_empty", "pred_empty", "p_full", "pred_full", "prediction_time_utc", "target_time_utc"]
CSV = latest[csv_cols].to_csv(index=False)

with open(f"{SITE_DIR}/index.html", "w") as f:
    f.write(PAGE)
with open(f"{SITE_DIR}/latest_predictions.csv", "w") as f:
    f.write(CSV)
print(f"wrote {SITE_DIR}/index.html ({len(PAGE)/1024:.0f} KB) and latest_predictions.csv ({len(latest)} rows)")

# COMMAND ----------

# MAGIC %md ## 5 · Upload to the class bucket

# COMMAND ----------

def aws_keys():
    try:
        return (dbutils.secrets.get(C.AWS_SECRET_SCOPE, "aws-access-key-id"),
                dbutils.secrets.get(C.AWS_SECRET_SCOPE, "aws-secret-access-key"))
    except Exception as e:
        print(f"secret scope {C.AWS_SECRET_SCOPE!r} not available here ({type(e).__name__}); upload skipped")
        return None

keys = aws_keys() if PUBLISH else None
if keys:
    import boto3
    s3 = boto3.client("s3", aws_access_key_id=keys[0], aws_secret_access_key=keys[1], region_name=C.S3_REGION)
    for name, body, ctype in [("index.html", PAGE, "text/html; charset=utf-8"),
                              ("latest_predictions.csv", CSV, "text/csv; charset=utf-8")]:
        key = f"{C.S3_PUBLIC_PREFIX}/{name}"
        s3.put_object(Bucket=C.S3_BUCKET, Key=key, Body=body.encode("utf-8"), ContentType=ctype, CacheControl="max-age=60")
        print(f"published https://{C.S3_BUCKET}.s3.{C.S3_REGION}.amazonaws.com/{key}")
elif not PUBLISH:
    print("publish=false: page written to the volume only")
