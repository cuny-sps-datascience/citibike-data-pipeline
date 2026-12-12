"""Shared settings and helpers for the Team 2 production notebooks.

Every production notebook imports this file, so paths, live feed addresses, the feature list and the
feature builder are defined once. No credentials or keys belong in this file.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

# ── Where the code runs ──────────────────────────────────────────────────────
# Databricks sets DATABRICKS_RUNTIME_VERSION. There, everything lives in the workspace folder that holds the
# notebooks (models/, logs/, site/, data/). On the PC, the project folder on D: is used.
ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ

# ── Paths ────────────────────────────────────────────────────────────────────
if ON_DATABRICKS:
    PRODUCTION = Path.cwd()                 # the notebook's own folder, e.g. /Workspace/Users/<you>/Production
    PROJECT    = PRODUCTION
    DATASOURCE = PRODUCTION / "data"        # mta_g_train_stops.csv is uploaded here
    PROCESSED  = DATASOURCE
else:
    PROJECT    = Path(r"D:\Docs\Documents\CUNY\Data_622\Project")
    DATASOURCE = PROJECT / "datasource"
    PROCESSED  = DATASOURCE / "processed"
    PRODUCTION = PROJECT / "Production"
MODEL_DIR  = PRODUCTION / "models"
LOG_DIR    = PRODUCTION / "logs"
# The class workspace erases the notebook folder after every run, so logs and pages live in the team volume.
# Any other Databricks workspace (or the PC) keeps them next to the notebooks.
CLASS_VOLUME = Path("/Volumes/citibike_project/team_2/monitor")
IN_CLASS_WORKSPACE = ON_DATABRICKS and CLASS_VOLUME.exists()
SITE_DIR   = CLASS_VOLUME / "site" if IN_CLASS_WORKSPACE else PRODUCTION / "site"
if IN_CLASS_WORKSPACE:
    LOG_DIR = CLASS_VOLUME / "logs"
    os.makedirs(LOG_DIR, exist_ok=True)

MODEL_VERSION = "gbm_live_v1"
# The model is stored in LightGBM's own text format, which loads on any Python version and machine
# (a pickle can break between Python versions). Everything else the scorer needs is in a JSON file.
MODEL_FILE    = MODEL_DIR / f"{MODEL_VERSION}.txt"     # the trees
MODEL_INFO    = MODEL_DIR / f"{MODEL_VERSION}.json"    # features, category lists, stations, metadata

PREDICTION_LOG = LOG_DIR / "predictions.parquet"   # one row per station per scored hour
G_STATUS_LOG   = LOG_DIR / "g_status.csv"          # one row per run

# ── Publishing ───────────────────────────────────────────────────────────────
# Where the page goes in S3, and the Databricks secret scope that holds the team-2 key
# (keys "aws-access-key-id" and "aws-secret-access-key"). The key itself is never stored in a file.
S3_BUCKET    = "cuny-sps-citibike-archive"
S3_REGION    = "us-west-2"
S3_PAGE_KEY  = "contributions/team-2/monitor/index.html"
S3_PUBLIC_DIR = "contributions/team-2/public"     # readable by anyone: the permanent address of both pages
SECRET_SCOPE = "team-2-aws" if IN_CLASS_WORKSPACE else "team2-aws"   # the scope has a different name in each workspace


def ensure_packages(*packages):
    """Install any missing package (Databricks compute has no lightgbm or folium). Does nothing on the PC."""
    missing = []
    for name in packages:
        try:
            __import__(name)
        except ImportError:
            missing.append(name)
    if missing:
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", *missing])
    return missing


# ── Live feeds (public, no key needed) ───────────────────────────────────────
# Same addresses as 0-external-data-download
GBFS_STATION_INFO   = "https://gbfs.lyft.com/gbfs/1.1/bkn/en/station_information.json"
GBFS_STATION_STATUS = "https://gbfs.lyft.com/gbfs/1.1/bkn/en/station_status.json"
MTA_ALERTS          = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/camsys%2Fsubway-alerts.json"
OPEN_METEO_FORECAST = "https://api.open-meteo.com/v1/forecast"
HTTP_HEADERS        = {"User-Agent": "DATA622-CitiBike-Analysis/1.0"}

# The one Open-Meteo grid cell the study uses for every station (tf.primary_weather_cell)
WEATHER_CELL = {"latitude": 40.738136, "longitude": -73.91489}

LOCAL_TZ = "America/New_York"

# G stops from Court Sq (G22) to Myrtle-Willoughby Avs (G32): the Greenpoint segment the study is about.
# Bedford-Nostrand Avs (G33) is left out because alerts for the southern segment also list it as an end point.
GREENPOINT_SEGMENT = {"G22", "G24", "G26", "G28", "G29", "G30", "G31", "G32"}

# G stops from the MTA station list used in the study. The stops whose id does not start with "G"
# (Hoyt-Schermerhorn Sts, A42, and Bergen St to Church Av, F20 to F27) are shared with the A/C or F.
# The study leaves them out: riders keep the F when the G is suspended there.
G_STOPS_FILE = DATASOURCE / "mta_g_train_stops.csv"
SHARED_RADIUS_MILES = 0.25      # bike stations this close to a shared stop are shown for availability only


def haversine_miles(lat1, lon1, lat2, lon2):
    """Great circle distance in miles; works on numbers or numpy arrays that broadcast."""
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 2 * 3958.8 * np.arcsin(np.sqrt(a))


def g_stops_table():
    """Every stop the G serves, with flags for the Greenpoint segment and for stops shared with other lines."""
    stops = pd.read_csv(G_STOPS_FILE)
    stops = stops[stops["daytime_routes"].str.split().apply(lambda routes: "G" in routes)].copy()
    stops["greenpoint"] = stops["gtfs_stop_id"].isin(GREENPOINT_SEGMENT)
    stops["shared"] = ~stops["gtfs_stop_id"].str.startswith("G")
    stops["other_lines"] = stops["daytime_routes"].str.split().apply(
        lambda routes: "/".join(r for r in routes if r != "G"))
    return stops


# ── Live feed helpers ────────────────────────────────────────────────────────
# These hold the logic that depends on what the outside feeds send back. They live here, not in the
# notebooks, so 4_edge_case_tests.ipynb can check them with made-up inputs before a new version is deployed.
G_LEVELS = ("normal", "changes", "suspended", "unknown")
G_ALERT_COLUMNS = ["alert type", "header", "G stops", "affects Greenpoint"]


def fetch_json(url, params=None, attempts=3, wait_seconds=5, timeout=30):
    """GET a public JSON feed, trying again after a short wait if it fails. No keys are needed."""
    if params:
        url = f"{url}?{urlencode(params)}"
    for attempt in range(1, attempts + 1):
        try:
            with urlopen(Request(url, headers=HTTP_HEADERS), timeout=timeout) as response:
                return json.load(response)
        except Exception:
            if attempt == attempts:
                raise
            time.sleep(wait_seconds * attempt)


def g_status(alerts_feed, check_time, segment=None):
    """G alerts active at check_time (Unix seconds) and one status line for the page.

    Returns (alerts table, level, text). The level is one of G_LEVELS. A missing or unreadable feed gives
    "unknown" instead of stopping the run, and a single malformed alert is skipped, not fatal.
    The table always has the same columns and types, also when it is empty.
    """
    segment = GREENPOINT_SEGMENT if segment is None else segment
    empty = (pd.DataFrame(columns=G_ALERT_COLUMNS)
               .astype({"alert type": str, "header": str, "G stops": str, "affects Greenpoint": bool}))
    if not isinstance(alerts_feed, dict) or not isinstance(alerts_feed.get("entity"), list):
        return empty, "unknown", "G status unavailable: the MTA alerts feed did not answer"

    def is_active(alert):
        periods = alert.get("active_period") or []
        return any((p.get("start") or 0) <= check_time < (p.get("end") or float("inf")) for p in periods) \
            if periods else True

    rows = []
    for entity in alerts_feed["entity"]:
        try:
            alert = entity.get("alert") or {}
            g_entities = [ie for ie in (alert.get("informed_entity") or []) if ie.get("route_id") == "G"]
            if not g_entities or not is_active(alert):
                continue
            g_stops = {ie["stop_id"] for ie in g_entities if ie.get("stop_id")}
            mercury = alert.get("transit_realtime.mercury_alert") or {}
            translations = (alert.get("header_text") or {}).get("translation") or []
            header = next((t.get("text", "") for t in translations if t.get("language") == "en"), "")
            rows.append({
                "alert type": str(mercury.get("alert_type") or ""),
                "header": header.replace("\n", " "),
                "G stops": ", ".join(sorted(g_stops)) or "whole line",
                "affects Greenpoint": (not g_stops) or bool(g_stops & segment),
            })
        except Exception:
            continue                                    # one bad alert does not stop the run

    alerts = (pd.DataFrame(rows, columns=G_ALERT_COLUMNS)
                .astype({"alert type": str, "header": str, "G stops": str, "affects Greenpoint": bool}))
    greenpoint = alerts.loc[alerts["affects Greenpoint"]]
    suspended = greenpoint.loc[greenpoint["alert type"].str.contains("Suspend", case=False, na=False).astype(bool)]
    if not suspended.empty:
        return alerts, "suspended", suspended["header"].iloc[0]
    if not greenpoint.empty:
        return alerts, "changes", greenpoint["header"].iloc[0]
    if not alerts.empty:
        return alerts, "normal", "Running normally in Greenpoint; changes elsewhere on the G"
    return alerts, "normal", "Running normally"


def weather_for_hour(weather, hour, max_gap_hours=3):
    """Temperature and precipitation for a naive New York hour from an Open-Meteo hourly table.

    Uses the exact hour when it is there, otherwise the nearest hour within max_gap_hours.
    Returns (temperature, precipitation, note); the note says which hour was used.
    Raises ValueError when no usable hour is close enough.
    """
    usable = weather.dropna(subset=["temperature_2m", "precipitation"])
    if usable.empty:
        raise ValueError("Open-Meteo returned no usable hours")
    gap = (usable["hour"] - hour).abs()
    nearest = gap.idxmin()
    if gap[nearest] > pd.Timedelta(hours=max_gap_hours):
        raise ValueError(f"No Open-Meteo hour within {max_gap_hours} hours of {hour}; "
                         f"the forecast covers {usable['hour'].min()} to {usable['hour'].max()}")
    row = usable.loc[nearest]
    note = ("exact hour" if gap[nearest] == pd.Timedelta(0)
            else f"nearest hour used ({row['hour']:%Y-%m-%d %H:00})")
    return float(row["temperature_2m"]), float(row["precipitation"]), note


# ── Model inputs ─────────────────────────────────────────────────────────────
TARGET = "departures"
LIVE_FEATURES = [
    "station_id", "hour_of_day", "is_weekend", "day_of_week", "is_holiday",
    "temperature_2m", "precipitation", "precipitation_any",
    "capacity", "lat", "lon",
]


def model_frame(df, features, station_cats, dow_cats):
    """Feature matrix with fixed category lists.

    LightGBM encodes categories by position, so live rows must use the exact lists the model
    was trained with. Both lists are saved with the model in step 1.
    """
    X = df.copy()
    if "baseline_departures" in X:
        X["log_baseline"] = np.log1p(X["baseline_departures"])
    X = X[features]
    X["station_id"]  = pd.Categorical(X["station_id"], categories=station_cats)
    X["day_of_week"] = pd.Categorical(X["day_of_week"].astype(str), categories=dow_cats)
    for col in ["is_weekend", "is_holiday", "precipitation_any"]:
        X[col] = X[col].astype(int)
    return X


# ── Figure style ─────────────────────────────────────────────────────────────
# Knaflic layout, with the two colors used in 02_citibike_demand_analysis
C_BLUE   = "#247ba0"
C_ORANGE = "#f28e2b"
C_GRAY   = "#8C8C8C"


def set_knaflic_style():
    plt.rcParams.update({
        'figure.facecolor':   'white',
        'axes.facecolor':     'white',
        'axes.grid':          True,
        'grid.color':         '#f0f0f0',
        'grid.linewidth':     0.8,
        'axes.spines.top':    False,
        'axes.spines.right':  False,
        'axes.spines.left':   False,
        'axes.spines.bottom': True,
        'axes.edgecolor':     '#cccccc',
        'axes.titlesize':     13,
        'axes.titleweight':   'bold',
        'axes.titlepad':      12,
        'axes.labelsize':     11,
        'axes.labelcolor':    '#333333',
        'xtick.labelsize':    10,
        'ytick.labelsize':    10,
        'xtick.color':        '#333333',
        'ytick.color':        '#333333',
        'legend.frameon':     False,
        'legend.fontsize':    10,
        'figure.titlesize':   15,
        'figure.titleweight': 'bold',
        'font.family':        'sans-serif',
    })


# ── Warnings page: forecast of bikes and open docks ──────────────────────────
# Each station's bikes (or open docks) one and two hours ahead, from two signals:
#   the current rate: net change per hour over the last two logged hours, if they are at most 3 hours apart
#   the daily pattern: median change from this clock hour to the next hours on earlier days, using days of the
#   same type (weekday or weekend, holidays counting as weekend) once there are at least 3 of them
# The forecast adds the average of the signals that exist to the current count, clipped to [0, capacity].
from pandas.tseries.holiday import USFederalHolidayCalendar

MAX_RATE_GAP_HOURS = 3
MIN_DAYS_OF_A_TYPE = 3
_HOLIDAYS = USFederalHolidayCalendar().holidays("2025-01-01", "2030-12-31")


def _day_type(day):
    day = pd.Timestamp(day).normalize()
    return "weekend" if day.dayofweek >= 5 or day in _HOLIDAYS else "weekday"


def forecast_stock(log, latest_hour, column):
    """Forecast `column` (num_bikes_available or num_docks_available) at +1 h and +2 h for every station
    operating at `latest_hour`. Returns a table indexed by station_id with now, rate, pattern_1h, pattern_2h,
    in_1h, in_2h."""
    latest_hour = pd.Timestamp(latest_hour)
    ops = log[log["state"] == "operating"].dropna(subset=[column])
    ops = ops.drop_duplicates(["station_id", "hour"], keep="last")
    now = ops[ops["hour"] == latest_hour].set_index("station_id")
    out = pd.DataFrame(index=now.index)
    out["now"] = now[column].astype(float)
    capacity = now["capacity"].astype(float)

    # Current rate: the latest row and the one before it, if close enough in time
    earlier = ops[(ops["hour"] < latest_hour) & ops["station_id"].isin(now.index)]
    previous = earlier.sort_values("hour").groupby("station_id").tail(1).set_index("station_id")
    hours_between = (latest_hour - previous["hour"]) / pd.Timedelta(hours=1)
    rate = (out["now"] - previous[column].astype(float)) / hours_between
    out["rate"] = rate.where(hours_between <= MAX_RATE_GAP_HOURS)

    # Daily pattern: the same clock hour on earlier days
    wide = ops.pivot(index="hour", columns="station_id", values=column).astype(float)
    days = sorted({h.normalize() for h in wide.index if h.normalize() < latest_hour.normalize()})
    starts = [d + (latest_hour - latest_hour.normalize()) for d in days]
    today_type = _day_type(latest_hour)
    same_type = [s for s in starts if _day_type(s) == today_type]
    use = same_type if len(same_type) >= MIN_DAYS_OF_A_TYPE else starts
    base = wide.reindex(use)
    for h in (1, 2):
        ahead = wide.reindex([s + pd.Timedelta(hours=h) for s in use])
        change = pd.DataFrame(ahead.to_numpy() - base.to_numpy(), columns=wide.columns)
        pattern = change.median(axis=0, skipna=True)          # NaN for a station with no earlier day
        out[f"pattern_{h}h"] = pattern.reindex(out.index)

    for h in (1, 2):
        per_hour = pd.concat([out["rate"], out[f"pattern_{h}h"] / h], axis=1).mean(axis=1, skipna=True)
        forecast = out["now"] + h * per_hour.fillna(0)
        out[f"in_{h}h"] = forecast.clip(lower=0).clip(upper=capacity.where(capacity > 0))
    return out


def bike_status(state, now, in_1h, in_2h):
    """Stoplight for renting: empty (black) with no bikes now, red when forecast to run out within 1 hour,
    yellow within 2 hours, green otherwise, gray when the station is not operating or has no count."""
    if state != "operating" or pd.isna(now):
        return "gray"
    if now <= 0:
        return "empty"
    if in_1h <= 0:
        return "red"
    if in_2h <= 0:
        return "yellow"
    return "green"


def dock_status(state, now, in_1h, in_2h):
    """Returning a bike: full with no open docks now, filling when none are forecast within 2 hours,
    ok otherwise, gray when the station is not operating or has no count."""
    if state != "operating" or pd.isna(now):
        return "gray"
    if now <= 0:
        return "full"
    if in_1h <= 0 or in_2h <= 0:
        return "filling"
    return "ok"


def history_note(log, station_id, latest_hour, column):
    """How often the station was empty (bikes) or full (docks) at this clock hour on earlier days;
    empty text when it never was or there is no earlier day."""
    latest_hour = pd.Timestamp(latest_hour)
    rows = log[(log["station_id"] == station_id) & (log["state"] == "operating")
               & (log["hour"].dt.hour == latest_hour.hour) & (log["hour"] < latest_hour.normalize())]
    rows = rows.dropna(subset=[column])
    days, hits = len(rows), int((rows[column] <= 0).sum())
    if days == 0 or hits == 0:
        return ""
    word = "empty" if column == "num_bikes_available" else "full"
    return f"{word} at this hour on {hits} of the last {days} {'day' if days == 1 else 'days'}"


def nearest_open_docks(latest, station_id):
    """(name, miles) of the closest other operating station with open docks, or None."""
    here = latest[latest["station_id"] == station_id].iloc[0]
    others = latest[(latest["station_id"] != station_id) & (latest["state"] == "operating")
                    & (latest["num_docks_available"] > 0)].dropna(subset=["lat", "lon"])
    if others.empty:
        return None
    miles = haversine_miles(here["lat"], here["lon"], others["lat"], others["lon"])
    best = int(np.argmin(np.asarray(miles)))
    return str(others["name"].iloc[best]), float(np.asarray(miles)[best])
