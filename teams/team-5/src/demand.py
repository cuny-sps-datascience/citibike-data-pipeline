"""Hourly trip starts per station from 5-minute station-status snapshots, and the scaling that corrects them.

The trip files are published monthly, so the models cannot get recent demand from them. The status feed is live, but
it only shows bikes available. A drop in bikes available between two snapshots is a bike taken. This misses trips
that are hidden by a return in the same interval, so the raw count is about 64% of the true starts. We fix that
with a scale factor for each station-size decile and local hour of day, fitted on months where the trip files and
the status data overlap.

Counting rule: for each station, take every pair of consecutive snapshots that are 1 to 15 minutes
apart and where the station is installed and renting at both. The drop in num_bikes_available counts as bikes taken,
capped at 6 per pair so a truck removing a rack of bikes does not look like demand. The pair belongs to the UTC hour
of the later snapshot.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

import config

MAX_PER_INTERVAL = 6
MAX_GAP_MIN = 15
TZ = "America/New_York"
SNAPSHOT_COLS = ["station_id", "fetched_at", "num_bikes_available", "is_installed", "is_renting"]


def prepare(df: pd.DataFrame) -> pd.DataFrame:
    """Keep the columns the rule needs, with an `active` flag, whole-second times and no duplicate snapshots."""
    d = df[SNAPSHOT_COLS].copy()
    d["active"] = d.pop("is_installed").fillna(False).astype(bool) & d.pop("is_renting").fillna(False).astype(bool)
    d["fetched_at"] = pd.to_datetime(d["fetched_at"]).dt.floor("s")
    return d.drop_duplicates(["station_id", "fetched_at"])


def hourly_taken(snaps: pd.DataFrame, prev: pd.DataFrame | None = None):
    """Bikes taken per station and UTC hour from prepared snapshots.

    prev holds the last snapshot of each station from before these snapshots, so the first pair is not lost. It is
    the second return value of an earlier call. Returns (hourly, last): hourly has station_id, hour_utc,
    bikes_taken and n_intervals (pairs that were counted), and last is the final snapshot of each station.
    """
    cur = snaps.assign(is_cur=True)
    if prev is not None and len(prev):
        cur = pd.concat([prev.assign(is_cur=False), cur], ignore_index=True)
    cur = cur.sort_values(["station_id", "fetched_at"], kind="stable")
    g = cur.groupby("station_id", sort=False)
    gap = (cur["fetched_at"] - g["fetched_at"].shift()).dt.total_seconds() / 60
    drop = g["num_bikes_available"].shift() - cur["num_bikes_available"]
    both_active = cur["active"] & g["active"].shift(fill_value=False).astype(bool)
    ok = (gap > 0) & (gap <= MAX_GAP_MIN) & both_active
    cur["taken"] = drop.where(ok & (drop > 0), 0).clip(upper=MAX_PER_INTERVAL)
    cur["ok"] = ok.astype(int)
    new = cur[cur["is_cur"]]
    last = new.groupby("station_id").tail(1)[["station_id", "fetched_at", "num_bikes_available", "active"]]
    hourly = (new.assign(hour_utc=new["fetched_at"].dt.floor("h"))
              .groupby(["station_id", "hour_utc"], as_index=False)
              .agg(bikes_taken=("taken", "sum"), n_intervals=("ok", "sum")))
    return hourly, last


def local_hour(hour_utc: pd.Series) -> pd.Series:
    return pd.DatetimeIndex(hour_utc).tz_localize("UTC").tz_convert(TZ).hour.to_series(index=hour_utc.index)


def size_deciles(mean_starts: pd.Series) -> pd.Series:
    """Decile 0 to 9 of each station by its mean true starts (ties broken by order)."""
    return pd.qcut(mean_starts.rank(method="first"), 10, labels=False)


def fit_factors(d: pd.DataFrame):
    """Scale factors from rows with columns decile, hod (local hour), starts (true) and proxy.

    Returns (global factor, Series indexed by (decile, hod)). A cell with no proxy counts gets the global factor.
    """
    g = d["starts"].sum() / d["proxy"].sum()
    cell = d.groupby(["decile", "hod"])[["starts", "proxy"]].sum()
    f = (cell["starts"] / cell["proxy"]).replace([np.inf, -np.inf], np.nan).fillna(g)
    return float(g), f


MIN_TYPICAL_PAIRS = 9      # a full hour has 12 five-minute pairs


def drop_thin_hours(proxy: pd.DataFrame) -> pd.Series:
    """bikes_taken as floats, NaN for every station in an hour where the typical station counted fewer than 9 of
    its 12 pairs (the poller was down or missed polls). Counting fewer pairs means fewer bikes seen, so such an hour
    would read as low demand; leaving it missing lets the week-back fill cover it. A single station with no pairs
    in an otherwise normal hour (it was out of service) keeps its zero. Frames without n_intervals are returned as is."""
    out = proxy["bikes_taken"].astype(float)
    if "n_intervals" not in proxy:
        return out
    typical = proxy.groupby("hour_utc")["n_intervals"].transform("median")
    return out.where(typical >= MIN_TYPICAL_PAIRS)


def apply_factors(proxy: pd.DataFrame, calib: dict) -> pd.Series:
    """Estimated starts for rows with station, hour_utc and bikes_taken (and n_intervals, see drop_thin_hours).
    Stations without a decile in the calibration get the global factor."""
    dec = proxy["station"].map(calib["decile"])
    key = dec.astype("Int64").astype(str) + "_" + local_hour(proxy["hour_utc"]).astype(str)
    factor = key.map(calib["factor"]).astype(float)
    factor = factor.where(dec.notna() & factor.notna(), calib["global"])
    return (drop_thin_hours(proxy) * factor).astype(np.float32)


# ---- putting the estimates next to the true trip counts ----
#
# The models read one hourly series per station. Hours the trip files cover come from the trips. Hours after
# that (the trip files come monthly) come from the estimates. A missing estimate hour is filled from the same
# hour one, two or three weeks earlier, so a gap in our polling does not leave holes in the lag features.

WEEK_H = 168
FILL_WEEKS = (1, 2, 3)


def fill_weeks_back(x, first_col, last_col, weeks=FILL_WEEKS):
    """Fill NaN in columns first_col to last_col of x (stations x hours) from the same hour 1, 2, then 3 weeks
    earlier. The earlier values are the original ones: a filled hour is never used to fill another hour. NaN
    stays where all three are missing. Returns a new array."""
    out = x.copy()
    last_col = min(last_col, x.shape[1] - 1)
    if last_col < first_col:
        return out
    cols = np.arange(first_col, last_col + 1)
    for w in weeks:
        lag = w * WEEK_H
        src = cols - lag
        ok = src >= 0
        cur = out[:, cols]
        prev = np.full_like(cur, np.nan)
        prev[:, ok] = x[:, src[ok]]
        out[:, cols] = np.where(np.isnan(cur), prev, cur)
    return out


def scan_trips(path, names, first_hour, n_hours):
    """One pass over the hourly trips file. Returns (starts for the stations in names as [station, hour], and
    the total starts and the number of stations with a count per hour, over all stations in the file)."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    sidx = pd.Index(names)
    mat = np.full((len(names), n_hours), np.nan, np.float32)
    tot = np.zeros(n_hours)
    cnt = np.zeros(n_hours, np.int64)
    fsys, inner = config.filesystem(path)
    pf = pq.ParquetFile(inner, filesystem=fsys)
    t0 = np.datetime64(first_hour, "h")
    for g in range(pf.num_row_groups):
        t = pf.read_row_group(g, columns=["station", "hour_utc", "starts"])
        d = pc.dictionary_encode(t["station"].cast(pa.string())).combine_chunks()
        si = sidx.get_indexer(d.dictionary.to_pylist())[d.indices.to_numpy()]
        hi = (np.asarray(t["hour_utc"].to_numpy(), dtype="datetime64[h]") - t0).astype(np.int64)
        v = t["starts"].to_numpy(zero_copy_only=False).astype(np.float32)
        inside = (hi >= 0) & (hi < n_hours) & np.isfinite(v)
        tot += np.bincount(hi[inside], weights=v[inside], minlength=n_hours)
        cnt += np.bincount(hi[inside], minlength=n_hours)
        ok = inside & (si >= 0)
        mat[si[ok], hi[ok]] = v[ok]
    return mat, tot, cnt


def trips_last_hour(path):
    """Last hour_utc with a count in the trips file (from the row-group statistics, without reading the data)."""
    import pyarrow.parquet as pq
    fsys, inner = config.filesystem(path)
    pf = pq.ParquetFile(inner, filesystem=fsys)
    col = pf.schema_arrow.names.index("hour_utc")
    return max(pd.Timestamp(pf.metadata.row_group(g).column(col).statistics.max)
               for g in range(pf.num_row_groups))


def read_estimates(first_day, last_day):
    """The estimated_starts_hourly files for the UTC dates first_day to last_day, as one frame (station,
    hour_utc, est_starts, n_intervals). Missing days are skipped."""
    import io
    parts = []
    for day in pd.date_range(pd.Timestamp(first_day).normalize(), pd.Timestamp(last_day).normalize(), freq="D"):
        p = config.path("demand", "estimated_starts_hourly", f"date={day.date()}.parquet")
        if config.exists(p):
            parts.append(pd.read_parquet(io.BytesIO(config.read_bytes(p))))
    if not parts:
        return pd.DataFrame({"station": [], "hour_utc": pd.to_datetime([]), "est_starts": [], "n_intervals": []})
    d = pd.concat(parts, ignore_index=True)
    d["station"] = d["station"].astype(str)
    d["hour_utc"] = pd.to_datetime(d["hour_utc"]).astype("datetime64[ns]")
    return d


def combined_series(names, hours, trips_path, est, est_from, fill_until=None):
    """Hourly starts for the stations in names on the DatetimeIndex hours.

    Hours before est_from come from the trips file. Hours from est_from on come from est (a frame as read_estimates
    returns it); a trip count there is ignored. Missing estimate hours are filled by fill_weeks_back, up to
    fill_until (default: the last hour that has an estimate). Returns (starts [station, hour], is_est [station, hour] int8, sys_h) where
    sys_h is the total over all stations per hour (trips before est_from, estimates after, NaN if none)."""
    n = len(hours)
    first = hours[0]
    mat, tot, cnt = scan_trips(trips_path, names, first, n)
    col0 = int(np.clip((pd.Timestamp(est_from) - first) / pd.Timedelta(hours=1), 0, n))
    sys_h = np.where(cnt > 0, tot, np.nan)
    mat[:, col0:] = np.nan
    sys_h[col0:] = np.nan
    last_col = col0 - 1
    if len(est):
        e = est[est["hour_utc"] >= pd.Timestamp(est_from)]
        hi = ((e["hour_utc"].values.astype("datetime64[h]") - np.datetime64(first, "h"))
              .astype(np.int64))
        keep = (hi >= 0) & (hi < n)
        e, hi = e[keep], hi[keep]
        si = pd.Index(names).get_indexer(e["station"].astype(str))
        ok = si >= 0
        mat[si[ok], hi[ok]] = e["est_starts"].values.astype(np.float32)[ok]
        s_tot = np.bincount(hi, weights=e["est_starts"].values.astype(float), minlength=n)
        s_cnt = np.bincount(hi, minlength=n)
        sys_h[col0:] = np.where(s_cnt > 0, s_tot, np.nan)[col0:]
        if len(hi):
            last_col = int(hi.max())
    if fill_until is not None:
        last_col = int(np.clip((pd.Timestamp(fill_until) - first) / pd.Timedelta(hours=1), -1, n - 1))
    filled = fill_weeks_back(mat, col0, last_col)
    is_est = np.zeros(mat.shape, np.int8)
    is_est[:, col0:] = np.isfinite(filled[:, col0:])
    return filled, is_est, sys_h
