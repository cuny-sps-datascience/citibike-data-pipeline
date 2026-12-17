"""Builds the tables and figures for final_report.qmd.

Inputs (read only):
  ../evaluation/                  results saved by 5_production_evaluation.ipynb
  ../models/gbm_live_v1.json      model metadata, including the step 1 test scores
  ../1_train_live_model.ipynb     embedded figure (base64 PNG)
  ../5_production_evaluation.ipynb embedded figure (base64 PNG)
  data/live/                      live logs and job history pulled by pull_databricks.py
Outputs:
  data/*.csv                      copies and derived summary tables
  figures/*.png                   extracted notebook figures and new figures
"""

from __future__ import annotations

import base64
import json
import math
import shutil
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from pandas.tseries.holiday import USFederalHolidayCalendar

HERE = Path(__file__).resolve().parent
TEAM = HERE.parent
DATA, FIG, LIVE = HERE / "data", HERE / "figures", HERE / "data" / "live"
DATA.mkdir(exist_ok=True)
FIG.mkdir(exist_ok=True)

# Colors: two categorical slots that pass the color-vision checks, gray for actuals and context
BLUE, ORANGE = "#257de0", "#f47230"
GRAY, INK, INK2 = "#8c8c8c", "#191919", "#666666"
plt.rcParams.update({
    "figure.facecolor": "white", "axes.facecolor": "white", "axes.grid": True, "grid.color": "#ececec",
    "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False,
    "axes.edgecolor": "#bbbbbb", "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "axes.titlesize": 12, "axes.titleweight": "bold", "axes.titlelocation": "left",
    "font.family": "sans-serif", "font.size": 10, "legend.frameon": False, "savefig.dpi": 200,
})


# ── 1. Figures embedded in the notebooks ─────────────────────────────────────
def extract_images(notebook: str, prefix: str) -> list[str]:
    nb = json.loads((TEAM / notebook).read_text(encoding="utf-8"))
    saved = []
    for i, cell in enumerate(nb["cells"]):
        for output in cell.get("outputs", []):
            png = output.get("data", {}).get("image/png")
            if png:
                name = f"{prefix}_cell{i:02d}.png"
                (FIG / name).write_bytes(base64.b64decode("".join(png) if isinstance(png, list) else png))
                saved.append(name)
    return saved


print("notebook figures:", extract_images("1_train_live_model.ipynb", "nb1_hourly_profile"),
      extract_images("5_production_evaluation.ipynb", "nb5_daily_departures"))

# ── 2. Evaluation tables (copies) and step 1 test scores ─────────────────────
for f in (TEAM / "evaluation").glob("*.csv"):
    shutil.copy(f, DATA / f.name)
meta = json.loads((TEAM / "models" / "gbm_live_v1.json").read_text())["meta"]
test_scores = pd.DataFrame(meta["test_scores"]).T.rename_axis("predictor")
test_scores.to_csv(DATA / "test_scores_aug_sep.csv")
pd.Series({k: meta[k] for k in ["model_version", "trained_from", "trained_through", "training_rows",
                                "n_estimators", "stations"]}, name="value").to_csv(DATA / "model_card.csv")

# ── 3. Closure nights, one at a time (recomputed from evaluation_hourly) ─────
ev = pd.read_parquet(TEAM / "evaluation" / "evaluation_hourly.parquet")
holidays = USFederalHolidayCalendar().holidays("2026-01-01", "2026-12-31")
ev["hour_of_day"] = ev["hour"].dt.hour
ev["is_holiday"] = ev["hour"].dt.normalize().isin(holidays)
scored = ev[ev["active"] & ev["hour"].ne(pd.Timestamp("2026-11-01 01:00")) & ev["temperature_2m"].notna()]
night_start = scored["hour"].dt.normalize() - pd.to_timedelta((scored["hour_of_day"] < 12).astype(int), unit="D")
pool = scored.loc[scored["hour_of_day"].isin([22, 23, 0, 1, 2, 3]) & (night_start.dt.dayofweek <= 3)
              & ~scored["uncertain"] & ~scored["is_holiday"]].assign(night=night_start)
pool = pool[pool["group"].isin(["Near the G", "Comparison stations"])]
usual = (pool[~pool["closure"]].groupby("group")[["departures", "expected"]].sum()
         .pipe(lambda d: d["departures"] / d["expected"]))
rows = []
for night, g in pool[pool["closure"]].groupby("night"):
    lift = {grp: (n["departures"].sum() / n["expected"].sum()) / usual[grp] for grp, n in g.groupby("group")}
    rows.append({"night": night.date(), "hours counted": g.loc[g["group"].eq("Near the G"), "hour"].nunique(),
                 "near trips": int(g.loc[g["group"].eq("Near the G"), "departures"].sum()),
                 "comparison trips": int(g.loc[g["group"].eq("Comparison stations"), "departures"].sum()),
                 "near above comparison %": 100 * (lift["Near the G"] / lift["Comparison stations"] - 1)})
per_night = pd.DataFrame(rows)
per_night.to_csv(DATA / "closure_per_night.csv", index=False)


def sign_test(effects):
    up, n = int((effects > 0).sum()), len(effects)
    return up, n, sum(math.comb(n, k) for k in range(up, n + 1)) / 2 ** n


full = per_night[per_night["hours counted"] == 6]
signs = pd.DataFrame([("all nights", *sign_test(per_night["near above comparison %"])),
                      ("full nights only", *sign_test(full["near above comparison %"]))],
                     columns=["nights", "near ahead", "nights counted", "one-sided p"])
signs.to_csv(DATA / "closure_sign_test.csv", index=False)
print(per_night.round(1).to_string(index=False)); print(signs.round(3).to_string(index=False))

# ── 4. Live record from the class workspace ──────────────────────────────────
pred = pd.read_parquet(LIVE / "logs_predictions.parquet")
status = pd.read_csv(LIVE / "logs_g_status.csv")
status["hour"] = pd.to_datetime(status["hour"], format="mixed")
runs = pd.read_csv(LIVE / "job_runs.csv")

hours_span = pd.date_range(pred["hour"].min(), pred["hour"].max(), freq="h")
status_hourly = status.drop_duplicates("hour", keep="last")
ops = pred[pred["state"] == "operating"]
per_hour = ops.groupby("hour").agg(operating=("station_id", "size"),
                                   no_bikes=("num_bikes_available", lambda s: int((s == 0).sum())),
                                   no_docks=("num_docks_available", lambda s: int((s == 0).sum())))
live_summary = pd.Series({
    "first logged hour": f"{pred['hour'].min():%Y-%m-%d %H:00}",
    "last logged hour": f"{pred['hour'].max():%Y-%m-%d %H:00}",
    "hours in span": len(hours_span),
    "hours logged": pred["hour"].nunique(),
    "hours missing": len(hours_span.difference(pred["hour"].unique())),
    "prediction rows": len(pred),
    "stations logged": pred["station_id"].nunique(),
    "model stations": pred.loc[pred["group"] != "shared F/G", "station_id"].nunique(),
    "shared F/G stations": pred.loc[pred["group"] == "shared F/G", "station_id"].nunique(),
    "rows with weather note 'exact hour'": int((pred["weather_note"] == "exact hour").sum()),
    "rows with another weather note": int(pred["weather_note"].notna().sum() - (pred["weather_note"] == "exact hour").sum()),
    "rows with no weather note": int(pred["weather_note"].isna().sum()),
    "G status rows": len(status),
    "G status hours": status["hour"].nunique(),
    "hours normal": int((status_hourly["g_level"] == "normal").sum()),
    "hours changes": int((status_hourly["g_level"] == "changes").sum()),
    "hours suspended": int((status_hourly["g_level"] == "suspended").sum()),
    "hours unknown": int((status_hourly["g_level"] == "unknown").sum()),
    "mean operating stations per hour": round(per_hour["operating"].mean(), 1),
    "mean stations with no bikes per hour": round(per_hour["no_bikes"].mean(), 1),
    "max stations with no bikes in an hour": int(per_hour["no_bikes"].max()),
    "mean stations with no docks per hour": round(per_hour["no_docks"].mean(), 1),
    "max stations with no docks in an hour": int(per_hour["no_docks"].max()),
}, name="value")
live_summary.to_csv(DATA / "live_log_summary.csv")
status_hourly.loc[status_hourly["g_level"] != "normal", ["hour", "g_level", "g_text"]] \
    .to_csv(DATA / "g_status_disruptions.csv", index=False)

job_summary = runs.groupby("job_name").agg(
    runs=("run_id", "size"), succeeded=("result_state", lambda s: int((s == "SUCCESS").sum())),
    failed=("result_state", lambda s: int((s == "FAILED").sum())),
    first_run_utc=("start_utc", "min"), last_run_utc=("start_utc", "max"),
    median_seconds=("duration_s", "median"), max_seconds=("duration_s", "max"))
job_summary.to_csv(DATA / "job_reliability.csv")
print(live_summary.to_string()); print(job_summary.to_string())

# ── 5. New figures ───────────────────────────────────────────────────────────
# 5a. Bias by evaluation period
period = pd.read_csv(DATA / "accuracy_by_period.csv").set_index("period")
labels = {"Aug to Sep test (step 1)": "Aug–Sep test", "October": "October",
          "November 1 to 15": "Nov 1–15", "November 16 to 30 (production window)": "Nov 16–30\n(production window)"}
bias = period.loc[list(labels), "bias %"].rename(index=labels)
rmse = period.loc[list(labels), "RMSE"].rename(index=labels)
fig, ax = plt.subplots(figsize=(7.5, 3.0))
y = np.arange(len(bias))[::-1]
ax.barh(y, bias.to_numpy(), color=[GRAY] + [BLUE] * 3, height=0.55)
for yi, b, r in zip(y, bias.to_numpy(), rmse.to_numpy()):
    ax.text(b - 0.3, yi, f"{b:.1f}%   (RMSE {r:.2f})", va="center", ha="right", color=INK, fontsize=9)
ax.set_yticks(y, bias.index)
ax.set_xlim(-24, 0.5)
ax.axvline(0, color="#999999", lw=1)
ax.set_xlabel("Bias: mean expected vs. mean actual departures (%)")
ax.grid(axis="y", visible=False)
fig.tight_layout()
fig.savefig(FIG / "fig_bias_by_period.png")
plt.close(fig)

# 5b. Closure nights, one at a time
fig, ax = plt.subplots(figsize=(7.5, 3.2))
x = np.arange(len(per_night))
eff = per_night["near above comparison %"].to_numpy()
partial = per_night["hours counted"].to_numpy() < 6
ax.bar(x, eff, color=[GRAY if p else BLUE for p in partial], width=0.6)
for xi, e in zip(x, eff):
    ax.text(xi, e + (0.8 if e >= 0 else -0.8), f"{e:+.1f}", ha="center", va="bottom" if e >= 0 else "top",
            fontsize=9, color=INK)
ax.axhline(0, color="#999999", lw=1)
ax.set_xticks(x, [pd.Timestamp(n).strftime("%a\n%b %d") for n in per_night["night"]])
ax.set_ylabel("Near the G above\ncomparison stations (%)")
ax.set_ylim(-12, 31)
ax.grid(axis="x", visible=False)
fig.tight_layout()
fig.savefig(FIG / "fig_closure_nights.png")
plt.close(fig)

# 5c. Live log: expected departures per hour, with the logged suspension hours shaded
model_rows = pred[pred["group"].isin(["exposed corridor", "other corridor"])]
hourly = model_rows.groupby(["hour", "group"])["expected_departures"].sum().unstack().reindex(hours_span)
fig, ax = plt.subplots(figsize=(9, 3.4))
for hour in status_hourly.loc[status_hourly["g_level"] == "suspended", "hour"]:
    ax.axvspan(hour, hour + pd.Timedelta(hours=1), color="#d9d9d9", lw=0)
for col, color, name in [("exposed corridor", BLUE, "Near the G (46)"),
                         ("other corridor", ORANGE, "Comparison (48)")]:
    ax.plot(hourly.index, hourly[col], color=color, lw=1.6, label=name)
ax.set_ylabel("Expected departures\nper hour (sum)")
ax.set_ylim(bottom=0)
ax.xaxis.set_major_locator(mdates.DayLocator())
ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
ax.legend(loc="upper left", ncols=2)
ax.text(pd.Timestamp("2026-12-15 01:00"), ax.get_ylim()[1] * 0.93, "G suspended,\nGreenpoint",
        ha="center", va="top", fontsize=8.5, color=INK2)
fig.tight_layout()
fig.savefig(FIG / "fig_live_expected.png")
plt.close(fig)

# 5d. Live log: stations with no bikes and no docks, each hour
fig, ax = plt.subplots(figsize=(9, 3.0))
ph = per_hour.reindex(hours_span)
ax.plot(ph.index, ph["no_docks"], color=ORANGE, lw=1.4)
ax.plot(ph.index, ph["no_bikes"], color=BLUE, lw=1.4)
ax.text(ph.index[-1] + pd.Timedelta(hours=3), ph["no_docks"].iloc[-1], "No open docks", va="center",
        fontsize=9, color=INK)
ax.text(ph.index[-1] + pd.Timedelta(hours=3), ph["no_bikes"].iloc[-1], "No bikes", va="center",
        fontsize=9, color=INK)
ax.set_xlim(ph.index[0], ph.index[-1] + pd.Timedelta(hours=22))
ax.set_ylabel("Operating stations")
ax.set_ylim(bottom=0)
ax.xaxis.set_major_locator(mdates.DayLocator())
ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
fig.tight_layout()
fig.savefig(FIG / "fig_live_stockouts.png")
plt.close(fig)

print("figures:", sorted(p.name for p in FIG.glob("*.png")))
