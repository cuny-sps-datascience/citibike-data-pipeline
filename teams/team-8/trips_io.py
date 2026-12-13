"""Read Citi Bike trip-history zips into monthly trips per start station.

Handles both file schemas (before and after 2021), zips nested inside zips (yearly files hold
monthly zips) and ids that changed over time. Only the columns we need are read, in chunks.
"""
import io
import os
import re
import tempfile
import zipfile

import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

RENAMES = {
    "starttime": "started_at", "start station id": "start_station_id",
    "start station name": "start_station_name",
    "start station latitude": "start_lat", "start station longitude": "start_lng",
}
KEEP = ["started_at", "start_station_id", "start_station_name", "start_lat", "start_lng"]
WANTED = set(RENAMES) | set(KEEP)


def normalize_station_id(ids):
    """Trip files sometimes drop a trailing zero ("3834.10" appears as "3834.1").
    Restore it so one station is not split into two ids. Works on a pandas Series."""
    return ids.astype(str).str.strip().str.replace(r"^(\d+\.\d)$", r"\g<1>0", regex=True)


# ------------------------------------------------------------------ reading
def _csv_to_monthly(fileobj, chunksize=250_000):
    """Read only the 5 columns we need, as text, in small chunks (keeps memory low)."""
    parts = []
    for chunk in pd.read_csv(fileobj, chunksize=chunksize, dtype=str,
                             usecols=lambda c: c.strip().lower() in WANTED):
        chunk = chunk.rename(columns=lambda c: RENAMES.get(c.strip().lower(), c.strip().lower()))
        if not set(KEEP).issubset(chunk.columns):
            return pd.DataFrame()
        chunk = chunk[KEEP].dropna(subset=["start_station_id", "started_at"])
        chunk["start_station_id"] = normalize_station_id(chunk["start_station_id"])
        chunk["start_lat"] = pd.to_numeric(chunk["start_lat"], errors="coerce")
        chunk["start_lng"] = pd.to_numeric(chunk["start_lng"], errors="coerce")
        chunk["month"] = pd.to_datetime(chunk["started_at"], errors="coerce").dt.to_period("M").dt.to_timestamp()
        parts.append(chunk.groupby(["start_station_id", "month"]).agg(
            trips=("started_at", "size"), start_station_name=("start_station_name", "first"),
            lat=("start_lat", "mean"), lng=("start_lng", "mean")).reset_index())
        del chunk
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


def zip_to_monthly(zf):
    """zf: an open zipfile.ZipFile or a path. Returns trips per station per month.
    Nested zips are extracted to disk one at a time (not held in memory)."""
    if not isinstance(zf, zipfile.ZipFile):
        with zipfile.ZipFile(zf) as z:
            return zip_to_monthly(z)
    parts = []
    for name in zf.namelist():
        if name.startswith("__MACOSX") or name.endswith("/"):
            continue
        low = name.lower()
        if low.endswith(".zip"):
            with tempfile.TemporaryDirectory() as tmp:
                path = zf.extract(name, tmp)
                parts.append(zip_to_monthly(path))
        elif low.endswith(".csv"):
            with zf.open(name) as f:
                parts.append(_csv_to_monthly(f))
    parts = [p for p in parts if len(p)]
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


def combine_monthly(frames):
    """Re-aggregate (a station-month can be split across files or chunks)."""
    df = pd.concat([f for f in frames if len(f)], ignore_index=True)
    df["w"] = df["trips"]
    df["lat_w"], df["lng_w"] = df["lat"] * df["w"], df["lng"] * df["w"]
    g = df.groupby(["start_station_id", "month"]).agg(
        trips=("trips", "sum"), start_station_name=("start_station_name", "first"),
        lat_w=("lat_w", "sum"), lng_w=("lng_w", "sum"), w=("w", "sum")).reset_index()
    g["lat"], g["lng"] = g["lat_w"] / g["w"], g["lng_w"] / g["w"]
    return g[["start_station_id", "month", "trips", "start_station_name", "lat", "lng"]]


# ----------------------------------------------------------- finding files
def plan_sources(keys, months):
    """keys: list of (s3_key, size_bytes). months: iterable of pandas Periods.
    Returns ({key: {"size": bytes, "tags": set of 'YYYYMM'}}, missing_tags).
    Uses a monthly file when there is one, otherwise the yearly file."""
    monthly, annual = {}, {}
    for key, size in keys:
        m = re.match(r"^(\d{6})-citibike-tripdata(?:\.csv)?\.zip$", key)
        a = re.match(r"^(\d{4})-citibike-tripdata\.zip$", key)
        if m:
            monthly[m.group(1)] = (key, size)
        elif a:
            annual[a.group(1)] = (key, size)
    sources, missing = {}, []
    for p in months:
        tag = p.strftime("%Y%m")
        src = monthly.get(tag) or annual.get(tag[:4])
        if src is None:
            missing.append(tag)
            continue
        sources.setdefault(src[0], {"size": src[1], "tags": set()})["tags"].add(tag)
    return sources, missing


# ----------------------------------------------- station ids over the years
def merge_station_ids(monthly, max_dist_m=30, max_gap_months=6):
    """Citi Bike changed its station id scheme, so one physical station can appear under two ids.
    Merge ids that sit within 30 m of each other and take turns (one ends, the other starts
    within 6 months). Returns {old id: key}; the key is the most recent id of the group,
    which is the id used today."""
    g = monthly.groupby("start_station_id").agg(
        lat=("lat", "median"), lng=("lng", "median"),
        first=("month", "min"), last=("month", "max")).reset_index().dropna(subset=["lat", "lng"])
    g = g.reset_index(drop=True)
    x = np.radians(g["lng"] + 73.95) * 6_371_000 * np.cos(np.radians(40.73))
    y = np.radians(g["lat"] - 40.73) * 6_371_000
    parent = list(range(len(g)))

    def find(a):
        while parent[a] != a:
            parent[a] = parent[parent[a]]
            a = parent[a]
        return a

    for a, b in cKDTree(np.column_stack([x, y])).query_pairs(max_dist_m):
        if g.at[a, "first"] > g.at[b, "first"]:
            a, b = b, a                                   # a is the earlier id
        gap = (g.at[b, "first"].year - g.at[a, "last"].year) * 12 + (g.at[b, "first"].month - g.at[a, "last"].month)
        if -1 <= gap <= max_gap_months:
            parent[find(a)] = find(b)
    groups = {}
    for i in range(len(g)):
        groups.setdefault(find(i), []).append(i)
    mapping = {}
    for members in groups.values():
        key = g.loc[members].sort_values("last").iloc[-1]["start_station_id"]
        for i in members:
            mapping[g.at[i, "start_station_id"]] = key
    return mapping


# ------------------------------------------------------ normalizing demand
def add_normalized(monthly):
    """Divide each station's monthly trips by the citywide total for that month, then rescale
    to the average month. 'ntrips' is trips per month at average citywide volume, so growth,
    seasons and partial months no longer distort comparisons between stations."""
    city = monthly.groupby("month")["trips"].sum().rename("city_total")
    out = monthly.merge(city, left_on="month", right_index=True)
    out["ntrips"] = out["trips"] / out["city_total"] * city.mean()
    return out


def build_targets(monthly, history_start, full_months=12, min_trips=30):
    """One row per station: opening month and first-year average of normalized monthly trips.

    The opening month is usually partial, so the target uses the months AFTER it (up to 12).
    Stations already active in the first month of the history are marked is_pre_history:
    they are used as neighbors but never as test stations."""
    value = "ntrips" if "ntrips" in monthly.columns else "trips"
    m = monthly[monthly["trips"] >= min_trips].sort_values("month")
    rows = []
    for sid, g in m.groupby("start_station_id"):
        first = g["month"].iloc[0]
        window = g[(g["month"] > first) & (g["month"] <= first + pd.DateOffset(months=full_months))]
        if window.empty:
            continue
        rows.append({"start_station_id": sid, "first_month": first,
                     "target": window[value].mean(), "n_months": len(window),
                     "is_pre_history": first <= pd.Timestamp(history_start)})
    return pd.DataFrame(rows)


def seasonal_share(monthly):
    """Share of annual trips by calendar month (sums to 1), from citywide monthly totals.

    With 3 or more years the trend is removed first (ratio to a centered 12-month moving
    average); with less data it uses each month relative to the overall average.
    Calendar months with no data are filled by circular interpolation."""
    totals = monthly.groupby("month")["trips"].sum().sort_index()
    totals = totals.reindex(pd.date_range(totals.index.min(), totals.index.max(), freq="MS"))
    if len(totals) >= 36:
        trend = totals.rolling(13, center=True).apply(
            lambda v: (0.5 * v[0] + v[1:-1].sum() + 0.5 * v[-1]) / 12, raw=True)
        ratio = totals / trend
    else:
        ratio = totals / totals.mean()
    by_cal = ratio.groupby(ratio.index.month).mean().reindex(range(1, 13))
    if by_cal.isna().any():
        have = by_cal.dropna()
        print("seasonal_share: no data for months", list(by_cal.index[by_cal.isna()]), "- interpolated")
        by_cal = pd.Series(np.interp(range(1, 13), have.index, have.values, period=12), index=range(1, 13))
    return (by_cal / by_cal.sum()).rename_axis("month_of_year")
