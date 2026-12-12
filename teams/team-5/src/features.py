"""Station-hour feature table, written to DATA_ROOT/features/features/month=YYYY-MM/ by build().

One row per station and hour. The columns are trip counts at the same local hour on earlier days, means and
medians for the same weekday, holidays, daylight, station info, outage flags, and observed rain (MRMS QPE) and
temperature (RTMA) at the station's grid cell. A trip feature only looks at hours up to 24 hours before the row
(t-24), so it can be known the evening before. FEATURE_BLOCKS lists the columns by group.
"""
import time

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pandas.tseries.holiday import USFederalHolidayCalendar

import config

TZ = "America/New_York"
T0 = pd.Timestamp(config.SERIES_START)
T1 = pd.Timestamp(config.SERIES_END)
HOURS = pd.date_range(T0, T1, freq="h")
NT = len(HOURS)
MM_PER_HOUR_CUT = 0.1
MAX_CELL_DIST = 0.03
CITY_LAT, CITY_LON = 40.73, -73.98

# Outage flags mark hours and days when the whole system recorded far fewer trips than usual, which is usually
# missing data and not real demand.
# outage_hour: system-wide starts are under 5% of the median for the same hour and weekday over the previous
# 8 weeks (needs at least 3 of those weeks, and a median of at least 20).
# outage_day: 4 or more outage hours in the day, or a day total under 10% of the median of the previous 8
# same-weekday totals.
OUTAGE_HOUR_FRAC, OUTAGE_MIN_REF, OUTAGE_DAY_HOURS, OUTAGE_DAY_FRAC = 0.05, 20.0, 4, 0.10
# dock_oos: a station out of service. At least 48 hours in a row with no starts, at a station whose earlier
# rate would have given 10 or more starts in that time.
OOS_MIN_HOURS, OOS_MIN_EXPECTED, OOS_RATE_WINDOW = 48, 10.0, 672
ZERO_RUN_CAP = 720

# The 650-station sample: 60 stations from each trip-volume decile plus 50 newer stations
SAMPLE_PER_DECILE, SAMPLE_COLD, SEED = 60, 50, 622
PRE_CUTOFF_LOCAL = pd.Timestamp("2025-01-01")
MIN_PRE_HOURS = 720

MAJOR_FEDERAL = {"New Year's Day", "Memorial Day", "Independence Day", "Labor Day", "Thanksgiving Day",
                 "Christmas Day"}
MINOR_FEDERAL = {"Birthday of Martin Luther King, Jr.", "Washington's Birthday",
                 "Juneteenth National Independence Day", "Columbus Day", "Veterans Day"}

KEYS = ["station", "hour_utc", "local_date"]
TARGETS = ["starts", "ends"]
FEATURE_BLOCKS = {
    "BASE_TIME": ["hour_local", "dow", "is_weekend", "is_holiday", "is_holiday_minor", "month"],
    "STATION": ["capacity", "capacity_missing", "lat", "lon", "has_cell"],
    "LAGS_UTC": ["lag24_utc", "lag168_utc", "mean_last7d_same_hour_utc", "station_mean_to_t24"],
    "LAGS_LOCAL": ["lag24", "lag168", "lag336", "lag504", "lag672", "lag24_ex", "lag168_ex",
                "mean_last7d_same_hour", "mean_last7d_same_hour_trim",
                "sw_mean_2w", "sw_mean_4w", "sw_mean_8w", "sw_mean_4w_ex", "sw_mean_8w_ex",
                "sw_median_4w_ex", "sw_median_8w_ex", "station_mean_to_t24", "station_mean_to_t24_ex",
                "zero_run_t24"],
    "WEATHER_LAG": ["rain_at_lag24", "rain_sum3_at_lag24", "rain_sum24_at_lag24", "temp_at_lag24",
                    "rain_at_lag168", "rain_sum3_at_lag168", "temp_at_lag168"],
    "RAIN": ["rain_mm", "rain_l1", "rain_l2", "rain_l3", "rain_sum3", "rain_sum6", "rain_sum24", "is_raining",
             "hours_since_rain"],
    "TEMP": ["temp_c", "temp_d3", "temp_d24"],
    "DAYLIGHT": ["day_length_h", "sunrise_h", "sunset_h", "hours_from_sunset", "is_dark"],
    "WX_MISSING": ["wx_missing_qpe", "wx_missing_temp"],
    "NETFLOW": ["ends_lag168", "ends_sw_mean_4w"],
    # only for filtering rows, never model inputs: outage_day and dock_oos look at the same day's trips
    "LABELS": ["outage_hour", "outage_day", "dock_oos"],
}
MONOTONE_NEG = ("rain_mm", "rain_l1", "rain_l2", "rain_l3", "rain_sum3", "rain_sum6", "rain_sum24")
# Trip columns that may only use hours up to t-24. `01_build_features.py check-leak` tests this.
DAY_AHEAD_SAFE = FEATURE_BLOCKS["LAGS_LOCAL"] + FEATURE_BLOCKS["LAGS_UTC"] + FEATURE_BLOCKS["NETFLOW"] + \
    FEATURE_BLOCKS["WEATHER_LAG"]
LOCAL_LAG_DAYS = (1, 2, 3, 4, 5, 6, 7, 14, 21, 28, 35, 42, 49, 56)


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def hour_index(ts, t0=T0):
    return (np.asarray(ts, dtype="datetime64[h]") - np.datetime64(t0, "h")).astype(np.int64)


def local_source_index(hours_utc, k_days, day_ahead=True):
    """Position in hours_utc of the same local hour k days earlier, or -1 if that is before the series starts.

    Daylight saving: a missing 02:00 (spring forward) maps to 03:00, and a repeated 01:00 (fall back) maps to
    the first one. With day_ahead, a source less than 24 hours back is replaced by t-24.
    """
    loc = pd.DatetimeIndex(hours_utc).tz_localize("UTC").tz_convert(TZ).tz_localize(None)
    src_wall = loc - pd.Timedelta(days=k_days)
    src = src_wall.tz_localize(TZ, ambiguous=np.ones(len(src_wall), bool), nonexistent="shift_forward")
    src_utc = src.tz_convert("UTC").tz_localize(None)
    i = np.arange(len(hours_utc))
    s = hour_index(src_utc, pd.Timestamp(hours_utc[0]))
    if day_ahead:
        s = np.where(i - s < 24, i - 24, s)
    return np.where(s >= 0, s, -1)


def holiday_sets(start="2023-12-01", end="2031-12-31"):
    """Return (major, minor) holiday dates. Major adds Christmas Eve, New Year's Eve and the day after
    Thanksgiving to the big federal holidays."""
    cal = USFederalHolidayCalendar()
    major, minor = set(), set()
    for rule in cal.rules:
        obs = pd.DatetimeIndex(rule.dates(start, end, return_name=False))
        target = major if rule.name in MAJOR_FEDERAL else minor
        for d in obs:
            target.add(d.normalize())
        if rule.name in ("Independence Day", "Christmas Day", "New Year's Day"):
            for y in range(pd.Timestamp(start).year, pd.Timestamp(end).year + 1):
                md = {"Independence Day": (7, 4), "Christmas Day": (12, 25), "New Year's Day": (1, 1)}[rule.name]
                major.add(pd.Timestamp(y, *md))
        if rule.name == "Thanksgiving Day":
            for d in obs:
                major.add(d.normalize() + pd.Timedelta(days=1))
    for y in range(pd.Timestamp(start).year, pd.Timestamp(end).year + 1):
        major.add(pd.Timestamp(y, 12, 24))
        major.add(pd.Timestamp(y, 12, 31))
    minor -= major
    return major, minor


def sun_times(local_dates, lat=CITY_LAT, lon=CITY_LON):
    """Sunrise and sunset in local decimal hours and day length in hours (NOAA solar formula)."""
    d = pd.DatetimeIndex(local_dates)
    g = 2 * np.pi / 365 * (d.dayofyear.values - 1)
    eqt = 229.18 * (0.000075 + 0.001868 * np.cos(g) - 0.032077 * np.sin(g) - 0.014615 * np.cos(2 * g)
                    - 0.040849 * np.sin(2 * g))
    decl = (0.006918 - 0.399912 * np.cos(g) + 0.070257 * np.sin(g) - 0.006758 * np.cos(2 * g)
            + 0.000907 * np.sin(2 * g) - 0.002697 * np.cos(3 * g) + 0.00148 * np.sin(3 * g))
    la = np.deg2rad(lat)
    cosha = np.cos(np.deg2rad(90.833)) / (np.cos(la) * np.cos(decl)) - np.tan(la) * np.tan(decl)
    ha = np.rad2deg(np.arccos(np.clip(cosha, -1, 1)))
    rise_utc = (720 - 4 * (lon + ha) - eqt) / 60
    set_utc = (720 - 4 * (lon - ha) - eqt) / 60
    noon = (d + pd.Timedelta(hours=12)).tz_localize(TZ)
    off = np.array([x.utcoffset().total_seconds() / 3600 for x in noon])
    return rise_utc + off, set_utc + off, 8 * ha / 60


def time_features(hours_utc):
    loc = pd.DatetimeIndex(hours_utc).tz_localize("UTC").tz_convert(TZ)
    ld = loc.tz_localize(None).normalize()
    major, minor = holiday_sets()
    uniq = ld.unique()
    rise, sset, dlen = sun_times(uniq)
    sun = pd.DataFrame({"sunrise_h": rise, "sunset_h": sset, "day_length_h": dlen}, index=uniq).reindex(ld)
    mid = loc.hour.values + 0.5
    return pd.DataFrame({
        "local_date": ld.values,
        "hour_local": loc.hour.astype(np.int8), "dow": loc.day_of_week.astype(np.int8),
        "is_weekend": (loc.day_of_week >= 5).astype(np.int8),
        "is_holiday": ld.isin(list(major)).astype(np.int8),
        "is_holiday_minor": ld.isin(list(minor)).astype(np.int8),
        "month": loc.month.astype(np.int8),
        "day_length_h": sun.day_length_h.values.astype(np.float32),
        "sunrise_h": sun.sunrise_h.values.astype(np.float32),
        "sunset_h": sun.sunset_h.values.astype(np.float32),
        "hours_from_sunset": (mid - sun.sunset_h.values).astype(np.float32),
        "is_dark": ((mid < sun.sunrise_h.values) | (mid > sun.sunset_h.values)).astype(np.int8),
    })


def pivot_cells(path, value_cols, cells, lead=None):
    arrs = {c: np.full((len(cells), NT), np.nan, np.float32) for c in value_cols}
    cell_idx = pd.Index(cells)
    pf = pq.ParquetFile(path)
    cols = ["timestamp", "grid_id"] + value_cols + (["lead"] if lead else [])
    for g in range(pf.num_row_groups):
        t = pf.read_row_group(g, columns=cols)
        if lead:
            t = t.filter(pc.equal(t["lead"], lead))
        if t.num_rows == 0:
            continue
        d = pc.dictionary_encode(t["grid_id"].cast(pa.string())).combine_chunks()
        gi = cell_idx.get_indexer(d.dictionary.to_pylist())[d.indices.to_numpy()]
        hi = hour_index(t["timestamp"].to_numpy())
        ok = (gi >= 0) & (hi >= 0) & (hi < NT)
        for c in value_cols:
            v = t[c].to_numpy(zero_copy_only=False).astype(np.float32)
            arrs[c][gi[ok], hi[ok]] = v[ok]
    return arrs


def shift(x, k):
    out = np.full_like(x, np.nan)
    out[:, k:] = x[:, :-k]
    return out


def wsum(x, w, minvalid=None):
    """Sum over the last w hours; NaN if fewer than minvalid (default w) hours are present."""
    minvalid = w if minvalid is None else minvalid
    v = np.isfinite(x)
    cs = np.concatenate([np.zeros((x.shape[0], 1)), np.cumsum(np.where(v, x, 0), axis=1, dtype=np.float64)], 1)
    cn = np.concatenate([np.zeros((x.shape[0], 1), np.int32), np.cumsum(v, axis=1, dtype=np.int32)], 1)
    idx = np.arange(1, x.shape[1] + 1)
    lo = np.maximum(idx - w, 0)
    s = cs[:, idx] - cs[:, lo]
    n = cn[:, idx] - cn[:, lo]
    return np.where((n >= minvalid) & (idx >= w), s, np.nan).astype(np.float32)


def hours_since(event, cap, known):
    n = event.shape[1]
    t = np.arange(n)[None, :]
    last = np.maximum.accumulate(np.where(event, t, -1), axis=1)
    hs = np.where(last >= 0, np.minimum(t - last, cap), np.where(t >= cap, cap, np.nan))
    return np.where(known, hs, np.nan).astype(np.float32)


WX_MARGIN = 400  # extra hours of weather loaded before each month, for the rolling-window weather features


def load_raw_cells(cells):
    log("loading QPE")
    raw = {"q": pivot_cells(config.path("qpe", "qpe_hourly.parquet"), ["precip_mm"], cells)["precip_mm"]}
    log("loading temperature")
    raw["temp"] = pivot_cells(config.path("weather", "temperature_hourly.parquet"), ["temp_c"], cells)["temp_c"]
    return raw


def cell_features(raw, lo, hi):
    """Weather features (cell x hour) for hours lo to hi-1."""
    q = raw["q"][:, lo:hi]
    temp = raw["temp"][:, lo:hi]
    f = {}
    known = np.isfinite(q)
    f["rain_mm"] = q
    for k in (1, 2, 3):
        f[f"rain_l{k}"] = shift(q, k)
    for w in (3, 6, 24):
        f[f"rain_sum{w}"] = wsum(q, w)
    f["is_raining"] = np.where(known, q >= MM_PER_HOUR_CUT, np.nan).astype(np.float32)
    f["hours_since_rain"] = hours_since(np.nan_to_num(q, nan=0) >= MM_PER_HOUR_CUT, 48, known)
    f["wx_missing_qpe"] = (~known).astype(np.float32)
    f["temp_c"] = temp
    f["temp_d3"] = temp - shift(temp, 3)
    f["temp_d24"] = temp - shift(temp, 24)
    f["wx_missing_temp"] = (~np.isfinite(temp)).astype(np.float32)
    return f


def load_trips(stations, with_flag=False):
    """Hourly starts and ends per station from config.TRIPS_FILE. With with_flag, also a third array that is 1
    where the hour is an estimate from the status feed (the merged file has a starts_is_est column, the plain
    trips file does not, so then the flag is 0 everywhere)."""
    sidx = pd.Index(stations)
    starts = np.full((len(stations), NT), np.nan, np.float32)
    ends = np.full_like(starts, np.nan)
    flag = np.zeros(starts.shape, np.int8)
    fs, inner = config.filesystem(config.trips_path())
    pf = pq.ParquetFile(inner, filesystem=fs)
    has_flag = with_flag and "starts_is_est" in pf.schema_arrow.names
    for g in range(pf.num_row_groups):
        t = pf.read_row_group(g, columns=["station", "hour_utc", "starts", "ends"] + (["starts_is_est"] if has_flag else []))
        d = pc.dictionary_encode(t["station"].cast(pa.string())).combine_chunks()
        si = sidx.get_indexer(d.dictionary.to_pylist())[d.indices.to_numpy()]
        hi = hour_index(t["hour_utc"].to_numpy())
        ok = (si >= 0) & (hi >= 0) & (hi < NT)
        for name, arr in (("starts", starts), ("ends", ends)):
            v = t[name].to_numpy(zero_copy_only=False).astype(np.float32)
            arr[si[ok], hi[ok]] = v[ok]
        if has_flag:
            flag[si[ok], hi[ok]] = np.nan_to_num(t["starts_is_est"].to_numpy(zero_copy_only=False), nan=0).astype(np.int8)[ok]
    return (starts, ends, flag) if with_flag else (starts, ends)


def station_table(cells_df):
    s = pd.read_parquet(config.path("reference", "stations.parquet")).sort_values("short_name").reset_index(drop=True)
    lat = s.lat.where((s.lat != 0) & (s.lon != 0))
    lon = s.lon.where((s.lat != 0) & (s.lon != 0))
    lk = pd.read_csv(config.path("reference", "station_grid_lookup.csv"), dtype=str).drop_duplicates(
        "short_name").set_index("short_name")
    cell_of = s.short_name.map(lk["grid_id"])
    cl = cells_df.lat.values[None, :]
    co = cells_df.lon.values[None, :]
    cosl = np.cos(np.deg2rad(40.7))
    need = cell_of.isna() & lat.notna()
    if need.any():
        d = np.hypot(lat[need].values[:, None] - cl, (lon[need].values[:, None] - co) * cosl)
        j = d.argmin(1)
        ok = d[np.arange(len(j)), j] <= MAX_CELL_DIST
        cell_of.loc[need[need].index[ok]] = cells_df.grid_id.values[j[ok]]
    cap = s.capacity.where(s.capacity > 0)
    st = pd.DataFrame({"station": s.short_name, "capacity": cap.astype("float32"), "lat": lat.astype("float32"),
                       "lon": lon.astype("float32"), "total_starts": s.total_starts, "grid_id": cell_of})
    st["cell"] = pd.Index(cells_df.grid_id).get_indexer(st.grid_id)
    return st


def outage_flags(starts, src, sys_h=None):
    """Return (outage_hour mask, daily table with outage_day, system starts per hour, reference median).
    sys_h is the system total per hour (NaN where no station reported). By default it is summed from starts,
    which must then hold all stations; the live builder passes it in because it only loads the sample stations."""
    if sys_h is None:
        sys_h = np.nansum(starts, axis=0).astype(np.float64)
        any_station = np.isfinite(starts).any(axis=0)
        sys_h[~any_station] = np.nan
    refs = np.stack([np.where(src[k] >= 0, sys_h[np.maximum(src[k], 0)], np.nan) for k in range(7, 57, 7)])
    nv = np.isfinite(refs).sum(0)
    with np.errstate(all="ignore"):
        ref = np.where(nv >= 3, np.nanmedian(refs, 0), np.nan)
    ohour = np.isfinite(sys_h) & np.isfinite(ref) & (ref >= OUTAGE_MIN_REF) & (sys_h < OUTAGE_HOUR_FRAC * ref)
    loc = HOURS.tz_localize("UTC").tz_convert(TZ).tz_localize(None).normalize()
    day = pd.DataFrame({"local_date": loc, "sys": sys_h, "oh": ohour}).groupby("local_date").agg(
        starts=("sys", "sum"), outage_hours=("oh", "sum"), hours=("sys", "count"))
    full = day.hours >= 23
    tot = day.starts.where(full)
    prev = pd.concat([tot.shift(7 * k, freq="D").rename(k) for k in range(1, 9)], axis=1).reindex(day.index)
    day["ref_median"] = prev.median(axis=1, skipna=True).where(prev.notna().sum(1) >= 3)
    day["ratio"] = day.starts / day.ref_median
    day["outage_day"] = ((day.outage_hours >= OUTAGE_DAY_HOURS) | (day.ratio < OUTAGE_DAY_FRAC)).astype(np.int8)
    return ohour, day, sys_h, ref


def zero_runs_and_oos(starts, ohour, chunk=250):
    """Return (zero-start run length per station and hour, dock_oos mask, list of spells). Outage hours are
    skipped; a nonzero or missing hour ends a run."""
    ns, n = starts.shape
    run_all = np.zeros((ns, n), np.int16)
    oos = np.zeros((ns, n), bool)
    spells = []
    for c0 in range(0, ns, chunk):
        S = starts[c0:c0 + chunk]
        z = (S == 0) & ~ohour[None, :]
        reset = ~(S == 0)
        c = np.cumsum(z, axis=1, dtype=np.int32)
        run = c - np.maximum.accumulate(np.where(reset, c, 0), axis=1)
        del c
        run_all[c0:c0 + chunk] = np.minimum(run, 32767)
        ok = np.isfinite(S) & ~ohour[None, :]
        for r_i in range(S.shape[0]):
            r = run[r_i]
            nxt_reset = np.append(reset[r_i, 1:], True)
            ends_ = np.nonzero((r >= OOS_MIN_HOURS) & nxt_reset)[0]
            if len(ends_) == 0:
                continue
            rpos = np.nonzero(reset[r_i])[0]
            cs = np.concatenate([[0.0], np.cumsum(np.where(ok[r_i], S[r_i], 0), dtype=np.float64)])
            cn = np.concatenate([[0], np.cumsum(ok[r_i])])
            for e in ends_:
                k = np.searchsorted(rpos, e) - 1
                b = rpos[k] + 1 if k >= 0 else 0
                lo = max(b - OOS_RATE_WINDOW, 0)
                nh = cn[b] - cn[lo]
                if nh < 168:
                    continue
                rate = (cs[b] - cs[lo]) / nh
                if rate * r[e] >= OOS_MIN_EXPECTED:
                    oos[c0 + r_i, b:e + 1] = True
                    spells.append((c0 + r_i, b, e, int(r[e]), rate))
        del run, z, reset, ok
    return run_all, oos, spells


def station_sample(st, starts, tf):
    """Pick 60 stations per volume decile and 50 new stations, using only data before 2025-01-01."""
    pre = (tf.local_date.values < np.datetime64(PRE_CUTOFF_LOCAL)).nonzero()[0]
    P = starts[:, pre]
    nh = np.isfinite(P).sum(1)
    rate = np.where(nh > 0, np.nansum(P, 1) / np.maximum(nh, 1), np.nan)
    d = pd.DataFrame({"station": st.station.values, "pre_hours": nh, "pre_rate": rate})
    est = d.pre_hours >= MIN_PRE_HOURS
    d["group"] = np.where(est, "established", "cold_start")
    d.loc[est, "stratum"] = "d" + (pd.qcut(d.loc[est, "pre_rate"].rank(method="first"), 10, labels=False) + 1).astype(int).astype(str)
    d.loc[~est, "stratum"] = "cold"
    rng = np.random.default_rng(SEED)
    d["sampled"] = False
    for h, g in d.groupby("stratum"):
        n = SAMPLE_COLD if h == "cold" else SAMPLE_PER_DECILE
        n = min(n, len(g))
        pick = rng.choice(g.index.values, n, replace=False)
        d.loc[pick, "sampled"] = True
        d.loc[g.index, "n_stratum"] = len(g)
        d.loc[g.index, "n_sampled"] = n
    d["prob"] = d.n_sampled / d.n_stratum
    d["sample_weight"] = 1.0 / d.prob
    return d


def month_bounds(m):
    a = pd.Timestamp(m + "-01").tz_localize(TZ).tz_convert("UTC").tz_localize(None)
    b = (pd.Timestamp(m + "-01") + pd.offsets.MonthBegin(1)).tz_localize(TZ).tz_convert("UTC").tz_localize(None)
    return max(int(hour_index([a])[0]), 0), min(int(hour_index([b])[0]), NT)


def gather(arr, si, src_t):
    return np.where(src_t >= 0, arr[si, np.maximum(src_t, 0)], np.nan)


def prefix_sums(starts, ohour, upto, chunk=4096):
    """Per-station sum and count of starts before hour upto, for all hours and for non-outage hours."""
    ns = starts.shape[0]
    out = [np.zeros(ns, np.float64), np.zeros(ns, np.int64), np.zeros(ns, np.float64), np.zeros(ns, np.int64)]
    for h0 in range(0, max(upto, 0), chunk):
        S = starts[:, h0:min(h0 + chunk, upto)]
        v = np.isfinite(S)
        ve = v & ~ohour[None, h0:h0 + S.shape[1]]
        out[0] += np.where(v, S, 0).sum(1)
        out[1] += v.sum(1)
        out[2] += np.where(ve, S, 0).sum(1)
        out[3] += ve.sum(1)
    return out


def f32(x):
    return np.asarray(x, dtype=np.float32)


def month_frame(m, ctx):
    """Feature columns for one local month as a dict of arrays. One row for every station-hour with a count."""
    starts = ctx["starts"]
    a, b = month_bounds(m)
    S = starts[:, a:b]
    si, hi = np.nonzero(np.isfinite(S))
    del S
    return frame_rows(si, hi + a, ctx, a, b)


def frame_rows(si, th, ctx, a=None, b=None):
    """Feature columns for the station-hours (si = station position, th = hour position in HOURS) as a dict of
    arrays. The hours do not need a count: the live builder asks for hours that have not happened yet, and then
    starts and ends are NaN. a and b bound the hours (default: first and last row); lags only look at t-24 or
    earlier, so the rows do not depend on them."""
    st, starts, ends, raw, tf, src = ctx["st"], ctx["starts"], ctx["ends"], ctx["raw"], ctx["tf"], ctx["src"]
    oh = ctx["ohour"]
    si, th = np.asarray(si), np.asarray(th)
    if a is None:
        a, b = int(th.min()), int(th.max()) + 1
    s_, e_ = starts[si, th], ends[si, th]
    if ctx.get("float_labels") or not (np.isfinite(s_).all() and np.isfinite(e_).all()):
        # estimated hours have no end counts and fractional starts, so the labels are floats; ends are not a
        # model input
        D_lab = {"starts": s_.astype(np.float32), "ends": e_.astype(np.float32)}
        if ctx.get("float_labels"):
            D_lab["ends"] = np.nan_to_num(e_, nan=0.0).astype(np.float32)
    else:
        D_lab = {"starts": s_.astype(np.int32), "ends": e_.astype(np.int32)}
    D = {"station": si.astype(np.int32), "hour_utc": HOURS.values[th], **D_lab}
    if ctx.get("is_est") is not None:
        D["starts_is_est"] = ctx["is_est"][si, th].astype(np.int8)
    tfr = tf.iloc[th]
    for c in tf.columns:
        D[c] = tfr[c].values
    del tfr
    D["capacity"] = st.capacity.values[si]
    D["capacity_missing"] = np.isnan(st.capacity.values[si]).astype(np.int8)
    D["lat"] = st.lat.values[si]
    D["lon"] = st.lon.values[si]

    lu = {k: gather(starts, si, th - k) for k in range(24, 169, 24)}
    D["lag24_utc"] = f32(lu[24])
    D["lag168_utc"] = f32(lu[168])
    stk = np.stack(list(lu.values()))
    del lu
    nv = np.isfinite(stk).sum(0)
    with np.errstate(all="ignore"):
        D["mean_last7d_same_hour_utc"] = f32(np.where(nv >= 4, np.nansum(stk, 0) / np.maximum(nv, 1), np.nan))
    del stk

    st_k = {k: src[k][th] for k in LOCAL_LAG_DAYS}
    L = {k: f32(gather(starts, si, st_k[k])) for k in LOCAL_LAG_DAYS}
    O = {k: np.where(st_k[k] >= 0, oh[np.maximum(st_k[k], 0)], False) for k in LOCAL_LAG_DAYS}
    for k, name in ((1, "lag24"), (7, "lag168"), (14, "lag336"), (21, "lag504"), (28, "lag672")):
        D[name] = L[k]
    D["lag24_ex"] = f32(np.where(O[1], np.nan, L[1]))
    D["lag168_ex"] = f32(np.where(O[7], np.nan, L[7]))
    with np.errstate(all="ignore"):
        s7 = np.stack([L[k] for k in range(1, 8)])
        nv = np.isfinite(s7).sum(0)
        tot = np.nansum(s7, 0)
        mx = np.nanmax(np.where(np.isfinite(s7), s7, -np.inf), 0)
        mn = np.nanmin(np.where(np.isfinite(s7), s7, np.inf), 0)
        D["mean_last7d_same_hour"] = f32(np.where(nv >= 4, tot / np.maximum(nv, 1), np.nan))
        D["mean_last7d_same_hour_trim"] = f32(np.where(nv >= 4, (tot - mx - mn) / np.maximum(nv - 2, 1), np.nan))
        del s7, tot, mx, mn
        for w, need in ((2, 1), (4, 2), (8, 4)):
            sk = np.stack([L[7 * j] for j in range(1, w + 1)])
            nv = np.isfinite(sk).sum(0)
            D[f"sw_mean_{w}w"] = f32(np.where(nv >= need, np.nansum(sk, 0) / np.maximum(nv, 1), np.nan))
            if w in (4, 8):
                ske = np.stack([np.where(O[7 * j], np.nan, L[7 * j]) for j in range(1, w + 1)])
                nv = np.isfinite(ske).sum(0)
                D[f"sw_mean_{w}w_ex"] = f32(np.where(nv >= need, np.nansum(ske, 0) / np.maximum(nv, 1), np.nan))
                med = np.full(ske.shape[1], np.nan, np.float32)
                okc = nv >= need
                med[okc] = np.nanmedian(ske[:, okc], 0)
                D[f"sw_median_{w}w_ex"] = med
                del ske
            del sk
    del L, O

    # each station's mean of all its starts up to t-24
    j0 = a - 24
    carry = prefix_sums(starts, oh, j0) if j0 > 0 else [np.zeros(len(st))] * 4
    w0 = max(j0, 0)
    W = starts[:, w0:b - 24] if b - 24 > w0 else starts[:, :0]
    v = np.isfinite(W)
    ve = v & ~oh[None, w0:w0 + W.shape[1]]
    j = th - 24
    jw = np.clip(j - w0, 0, max(W.shape[1] - 1, 0))
    for suf, vv, cs0, cn0 in (("", v, carry[0], carry[1]), ("_ex", ve, carry[2], carry[3])):
        cs = np.cumsum(np.where(vv, W, 0), axis=1, dtype=np.float64)
        cn = np.cumsum(vv, axis=1, dtype=np.int64)
        sm = cs0[si] + (cs[si, jw] if W.shape[1] else 0)
        cnt = cn0[si] + (cn[si, jw] if W.shape[1] else 0)
        sm = np.where(j >= 0, sm, 0)
        cnt = np.where(j >= 0, cnt, 0)
        D["station_mean_to_t24" + suf] = f32(np.where(cnt > 0, sm / np.maximum(cnt, 1), np.nan))
        del cs, cn
    del W, v, ve
    zr = np.where(j >= 0, ctx["run"][si, np.maximum(j, 0)], np.nan)
    D["zero_run_t24"] = f32(np.minimum(zr, ZERO_RUN_CAP))

    D["ends_lag168"] = f32(gather(ends, si, st_k[7]))
    with np.errstate(all="ignore"):
        ek = np.stack([gather(ends, si, st_k[7 * q]) for q in range(1, 5)])
        nv = np.isfinite(ek).sum(0)
        D["ends_sw_mean_4w"] = f32(np.where(nv >= 2, np.nansum(ek, 0) / np.maximum(nv, 1), np.nan))
        del ek

    lo = max(a - WX_MARGIN, 0)
    cf = cell_features(raw, lo, b)
    cell = st.cell.values[si]
    has = cell >= 0
    D["has_cell"] = has.astype(np.int8)
    c0 = np.maximum(cell, 0)
    for name, arr in cf.items():
        vv = arr[c0, th - lo]
        D[name] = f32(np.where(has, vv, 1.0 if "missing" in name else np.nan))
    for k, tag in ((1, "lag24"), (7, "lag168")):
        sk = st_k[k]
        okk = has & (sk >= lo)
        sk0 = np.clip(sk - lo, 0, None)
        cols = [("rain_at_", "rain_mm"), ("rain_sum3_at_", "rain_sum3"), ("temp_at_", "temp_c")]
        if k == 1:
            cols.append(("rain_sum24_at_", "rain_sum24"))
        for pre, src_col in cols:
            D[pre + tag] = f32(np.where(okk, cf[src_col][c0, sk0], np.nan))
    del cf

    D["outage_hour"] = oh[th].astype(np.int8)
    D["outage_day"] = ctx["outage_day_h"][th].astype(np.int8)
    D["dock_oos"] = ctx["oos"][si, th].astype(np.int8)
    return D


def to_table(D, station_names):
    cols = {}
    for k, v in D.items():
        if k == "station":
            cols[k] = pa.DictionaryArray.from_arrays(pa.array(v, pa.int32()), pa.array(station_names, pa.string()))
        elif k == "hour_utc":
            cols[k] = pa.array(v.astype("datetime64[us]"))
        elif k == "local_date":
            cols[k] = pa.array(np.asarray(v, dtype="datetime64[D]"), pa.date32())
        else:
            cols[k] = pa.array(v)
    return pa.table(cols)


def series_flags(starts, sys_h=None):
    """Everything the rows need that comes from the whole demand series: time features, lag source hours, outage
    flags and zero-start runs. starts is the station x hour matrix; sys_h is the system total per hour when starts
    holds only some of the stations (see outage_flags)."""
    tf = time_features(HOURS)
    src = {k: local_source_index(HOURS, k, day_ahead=True) for k in LOCAL_LAG_DAYS}
    i = np.arange(NT)
    for k, s_ in src.items():
        assert ((s_ < 0) | (i - s_ >= 24)).all(), f"local lag {k} newer than t-24"
    ohour, day, sys_h, ref = outage_flags(starts, src, sys_h)
    od = set(day.index[day.outage_day == 1])
    outage_day_h = tf.local_date.isin(list(od)).values
    run, oos, spells = zero_runs_and_oos(starts, ohour)
    return dict(tf=tf, src=src, ohour=ohour, day=day, sys_h=sys_h, ref=ref, od=od, outage_day_h=outage_day_h,
                run=run, oos=oos, spells=spells)


def live_context(names, starts, sys_h, is_est=None):
    """Context for frame_rows with only the given stations (the live builder does not load all 2,700).
    starts is [stations, hours] on HOURS and sys_h the all-station total per hour."""
    cells_df = pd.read_csv(config.GRID_CELLS)
    st_all = station_table(cells_df)
    st = st_all.set_index(st_all.station.astype(str)).reindex(names)
    st["station"] = st.index
    st = st.reset_index(drop=True)
    st["cell"] = st["cell"].fillna(-1).astype(int)
    fl = series_flags(starts, sys_h)
    raw = load_raw_cells(cells_df.grid_id.tolist())
    ctx = dict(st=st, starts=starts, ends=np.full_like(starts, np.nan), raw=raw, tf=fl["tf"], src=fl["src"],
               ohour=fl["ohour"], outage_day_h=fl["outage_day_h"], run=fl["run"], oos=fl["oos"],
               cells=cells_df.grid_id.tolist(), names=list(names))
    if is_est is not None:
        ctx.update(is_est=is_est, float_labels=True)
    return ctx


def build(months=None, write=True, sample=True):
    """Write the feature table one local month at a time and return row count and run time."""
    t_start = time.time()
    FEAT_DIR = config.local_path("features")
    FEAT = FEAT_DIR / "features"
    FEAT_DIR.mkdir(parents=True, exist_ok=True)
    FEAT.mkdir(parents=True, exist_ok=True)
    cells_df = pd.read_csv(config.GRID_CELLS)
    st = station_table(cells_df)
    names = st.station.astype(str).tolist()
    log(f"stations {len(st)}")
    starts, ends, is_est = load_trips(names, with_flag=True)
    log(f"trips loaded, {int(is_est.sum()):,} station-hours are estimates")
    fl = series_flags(starts)
    tf, src, ohour, day, sys_h, ref = fl["tf"], fl["src"], fl["ohour"], fl["day"], fl["sys_h"], fl["ref"]
    od, outage_day_h, run, oos, spells = fl["od"], fl["outage_day_h"], fl["run"], fl["oos"], fl["spells"]
    pd.DataFrame({"hour_utc": HOURS, "local_date": tf.local_date.values, "hour_local": tf.hour_local.values,
                  "sys_starts": sys_h, "ref_median": ref, "outage_hour": ohour.astype(np.int8)}).to_csv(
        FEAT_DIR / "outage_hours.csv", index=False)
    day.reset_index().to_csv(FEAT_DIR / "outage_days_all.csv", index=False)
    day[(day.outage_hours > 0) | (day.ratio < 0.3)].reset_index().to_csv(FEAT_DIR / "outage_days.csv", index=False)
    log(f"outage hours {int(ohour.sum())}, outage days {sorted(str(d.date()) for d in od)}")

    sp = pd.DataFrame(spells, columns=["s", "start_idx", "end_idx", "zero_hours", "rate_before"])
    sp["station"] = st.station.values[sp.s] if len(sp) else []
    sp["start_utc"] = HOURS[sp.start_idx] if len(sp) else []
    sp["end_utc"] = HOURS[sp.end_idx] if len(sp) else []
    sp.drop(columns=["s", "start_idx", "end_idx"]).to_csv(FEAT_DIR / "dock_oos_spells.csv", index=False)
    log(f"dock_oos spells {len(sp)}, hours {int(oos.sum())}")

    saved = FEAT_DIR / "features_sample_stations.csv"
    if saved.exists():
        # keep the sample chosen the first time: months that are already built used it, and picking again would
        # change the cold-start stations whenever a new station appears (delete the file to pick a new sample)
        samp = pd.read_csv(saved, dtype={"station": str})
    else:
        samp = station_sample(st, starts, tf)
        samp.to_csv(saved, index=False)
    chosen = np.isin(np.arange(len(st)), np.nonzero(st.station.isin(samp.station[samp.sampled]).values)[0])
    sw = samp.set_index("station").reindex(st.station)
    w_by_idx = sw.sample_weight.values.astype(np.float32)
    g_by_idx = sw.stratum.values.astype(str)
    log(f"sample stations {int(chosen.sum())}")

    raw = load_raw_cells(cells_df.grid_id.tolist())
    ctx = dict(st=st, starts=starts, ends=ends, raw=raw, tf=tf, src=src, ohour=ohour, outage_day_h=outage_day_h,
               run=run, oos=oos)
    if is_est.any():
        # estimated hours have fractional starts and no ends, so every month gets float labels and a flag column
        ctx.update(is_est=is_est, float_labels=True)
    if months is None:
        last = (T1 - pd.Timedelta(hours=6)).strftime("%Y-%m")
        months = pd.period_range(T0.strftime("%Y-%m"), last, freq="M").astype(str)
    writer, stats, nulls, nrows = None, [], {}, 0
    for m in months:
        t = time.time()
        D = month_frame(m, ctx)
        for k, v in D.items():
            if np.issubdtype(np.asarray(v).dtype, np.floating):
                nulls[k] = nulls.get(k, 0) + int(np.isnan(v).sum())
            else:
                nulls.setdefault(k, 0)
        n = len(D["starts"])
        mask = chosen[D["station"]]
        tab = to_table(D, names)
        st_sum, en_sum = int(D["starts"].sum()), int(D["ends"].sum())
        del D
        if write:
            d = FEAT / f"month={m}"
            d.mkdir(exist_ok=True)
            pq.write_table(tab, d / "part.parquet", compression="zstd")
        if sample:
            sub = tab.filter(pa.array(mask))
            sidx = sub["station"].combine_chunks().indices.to_numpy()
            sub = sub.append_column("sample_group", pa.array(g_by_idx[sidx]))
            sub = sub.append_column("sample_weight", pa.array(w_by_idx[sidx]))
            if writer is None:
                writer = pq.ParquetWriter(FEAT_DIR / "features_sample.parquet", sub.schema, compression="zstd")
            writer.write_table(sub.cast(writer.schema))
            del sub
        stats.append({"month": m, "rows": n, "starts": st_sum, "ends": en_sum, "sample_rows": int(mask.sum()),
                      "seconds": round(time.time() - t, 1)})
        nrows += n
        del tab
        pd.DataFrame(stats).to_csv(FEAT_DIR / "features_month_counts.csv", index=False)
        log(f"{m} rows {n:,} sample {int(mask.sum()):,} {time.time() - t:.0f}s")
    if writer:
        writer.close()
    nr = pd.DataFrame({"column": list(nulls), "null_count": list(nulls.values())})
    nr["null_rate"] = (nr.null_count / max(nrows, 1)).round(6)
    nr.to_csv(FEAT_DIR / "features_null_rates.csv", index=False)
    return {"rows": nrows, "seconds": round(time.time() - t_start, 1)}
