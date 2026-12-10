"""Build the day-ahead and nowcast tables for the sample stations in features/features_sample.parquet.

forecast/issue_time_table.parquet has one row per issue, target hour and station. The issue is the 00 UTC HRRR
cycle of date D and the targets are the 24 local hours of D (leads 4 to 28).
forecast/nowcast_table.parquet has one row per target hour, lead (1 to 6) and station, issued at target minus
lead. It stores only lead-dependent columns; the rest are joined from features_sample.

At issue time T a row may use trips up to hour T-1, observed weather up to T, and the HRRR cycle issued at T.
Weather columns are observed up to T and forecast after it. The row for trip hour [t, t+1) has rain ending at t;
fc_precip_in_hour and obs_rain_in_hour are the rain during the trip hour.

    python data_pipeline/07_build_issue_tables.py build [--table issue|nowcast|both] [--months 2025-01 ...] [--rebuild-from 2026-10]
    python data_pipeline/07_build_issue_tables.py combine      # join the monthly parts into the two tables

Months already built are skipped, unless --rebuild-from YYYY-MM names a month to start rebuilding from. The weekly
job uses that for the months that hold estimated starts (see 12_merge_estimates.py).
"""
import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402
import features as fv  # noqa: E402
import model_spec as ms  # noqa: E402

OUTDIR = config.local_path("forecast")
PARTS = config.local_path("cache", "issue_parts")
TZ = "America/New_York"
T0 = fv.T0                                    # hour index 0
TE = pd.Timestamp(config.FORECAST_END)
HOURS2 = pd.date_range(T0, TE, freq="h")
N2 = len(HOURS2)
FS = config.local_path("features", "features_sample.parquet")
ISSUE_FC = config.local_path("hrrr", "hrrr_issue_cycle.parquet")
SHORT_FC = config.local_path("hrrr", "hrrr_short_lead.parquet")
FC_VARS = ["temp_c", "precip_mm", "wind_ms", "nb10_precip_max", "nb10_precip_mean", "nb10_wet_share"]
_LAST = (pd.Timestamp(config.SERIES_END) - pd.Timedelta(hours=6)).strftime("%Y-%m")
ISSUE_MONTHS = list(pd.period_range(T0.strftime("%Y-%m"), _LAST, freq="M").astype(str))
# the nowcast table starts one year after the series so every row has a year of history
NOW_MONTHS = list(pd.period_range((T0 + pd.DateOffset(years=1)).strftime("%Y-%m"), _LAST, freq="M").astype(str))
WIN = 49            # target hour and the 48 hours before it
CUT = fv.MM_PER_HOUR_CUT

# columns copied from features_sample (they do not depend on the lead)
COPY_COLS = ["starts", "ends", "local_date", "hour_local", "dow", "is_weekend", "is_holiday", "is_holiday_minor",
             "month", "day_length_h", "sunrise_h", "sunset_h", "hours_from_sunset", "is_dark", "capacity",
             "capacity_missing", "lat", "lon", "has_cell",
             "lag168", "lag336", "lag504", "lag672", "lag168_ex", "sw_mean_2w", "sw_mean_4w", "sw_mean_4w_ex",
             "sw_median_4w_ex", "sw_mean_8w", "sw_mean_8w_ex", "sw_median_8w_ex", "ends_lag168", "ends_sw_mean_4w",
             "rain_at_lag168", "rain_sum3_at_lag168", "temp_at_lag168",
             "outage_hour", "outage_day", "dock_oos", "sample_group", "sample_weight"]
OBS_COLS = ["rain_mm", "rain_l1", "rain_l2", "rain_l3", "rain_sum3", "rain_sum6", "rain_sum24", "is_raining",
            "hours_since_rain", "temp_c", "temp_d3", "temp_d24", "wx_missing_qpe", "wx_missing_temp"]
HYB_COLS = ["rain_mm", "rain_l1", "rain_l2", "rain_l3", "rain_sum3", "rain_sum6", "rain_sum24", "is_raining",
            "hours_since_rain", "temp_c", "temp_d3", "temp_d24"]
FC_OUT = ["fc_temp_c", "fc_precip_mm", "fc_wind_ms", "fc_nb10_precip_max", "fc_nb10_precip_mean",
          "fc_nb10_wet_share", "fc_precip_in_hour", "fc_missing"]
ISSUE_BLOCKS, NOWCAST_BLOCKS = ms.ISSUE_BLOCKS, ms.NOWCAST_BLOCKS


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def hidx(ts):
    return fv.hour_index(ts)


def rss_gb():
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS"):
                    return int(line.split()[1]) / 1e6
    except OSError:
        pass
    return float("nan")


def pivot_obs(path, col, cells):
    arr = np.full((len(cells), N2), np.nan, np.float32)
    cidx = pd.Index(cells)
    pf = pq.ParquetFile(path)
    for g in range(pf.num_row_groups):
        t = pf.read_row_group(g, columns=["timestamp", "grid_id", col])
        d = pc.dictionary_encode(t["grid_id"].cast(pa.string())).combine_chunks()
        gi = cidx.get_indexer(d.dictionary.to_pylist())[d.indices.to_numpy()]
        hi = hidx(t["timestamp"].to_numpy())
        ok = (gi >= 0) & (hi >= 0) & (hi < N2)
        arr[gi[ok], hi[ok]] = t[col].to_numpy(zero_copy_only=False).astype(np.float32)[ok]
    return arr


def load_context():
    cells_df = pd.read_csv(config.GRID_CELLS)
    cells = cells_df.grid_id.tolist()
    st = fv.station_table(cells_df)
    samp = pd.read_csv(config.local_path("features", "features_sample_stations.csv"), dtype={"station": str})
    names = sorted(samp.station[samp.sampled].astype(str))
    stt = st.set_index(st.station.astype(str)).reindex(names)
    sidx = pd.Index(names)
    starts = np.full((len(names), N2), np.nan, np.float32)
    fsys, inner = config.filesystem(config.trips_path())
    pf = pq.ParquetFile(inner, filesystem=fsys)
    for g in range(pf.num_row_groups):
        t = pf.read_row_group(g, columns=["station", "hour_utc", "starts"])
        d = pc.dictionary_encode(t["station"].cast(pa.string())).combine_chunks()
        si = sidx.get_indexer(d.dictionary.to_pylist())[d.indices.to_numpy()]
        hi = hidx(t["hour_utc"].to_numpy())
        ok = (si >= 0) & (hi >= 0) & (hi < N2)
        starts[si[ok], hi[ok]] = t["starts"].to_numpy(zero_copy_only=False).astype(np.float32)[ok]
    log(f"trips loaded for {len(names)} stations, rss {rss_gb():.2f} GB")
    oh_df = pd.read_csv(config.local_path("features", "outage_hours.csv"), usecols=["hour_utc", "outage_hour"], parse_dates=["hour_utc"])
    ohour = np.zeros(N2, bool)
    ohour[hidx(oh_df.hour_utc.values)] = oh_df.outage_hour.values.astype(bool)
    q = pivot_obs(config.local_path("qpe", "qpe_hourly.parquet"), "precip_mm", cells)
    temp = pivot_obs(config.local_path("weather", "temperature_hourly.parquet"), "temp_c", cells)
    log(f"observed weather loaded, rss {rss_gb():.2f} GB")
    return make_context(names, stt, cells, starts, ohour, q, temp)


def make_context(names, stt, cells, starts, ohour, q, temp):
    """Running sums, zero runs and lag source hours from a station x hour matrix of starts. starts, ohour, q and
    temp must all be on HOURS2 (the live builder passes its own arrays here)."""
    # running sums and counts of starts per station, with and without outage hours
    v = np.isfinite(starts)
    ve = v & ~ohour[None, :]
    S0 = np.where(v, starts, 0)
    cs = np.cumsum(S0, axis=1, dtype=np.float64)
    cn = np.cumsum(v, axis=1, dtype=np.int32)
    cse = np.cumsum(np.where(ve, starts, 0), axis=1, dtype=np.float64)
    cne = np.cumsum(ve, axis=1, dtype=np.int32)
    del S0, ve
    # zero-start runs, same rule as features.zero_runs_and_oos
    z = (starts == 0) & ~ohour[None, :]
    reset = ~(starts == 0)
    c = np.cumsum(z, axis=1, dtype=np.int32)
    run = (c - np.maximum.accumulate(np.where(reset, c, 0), axis=1)).astype(np.int32)
    del z, reset, c, v
    src = {k: fv.local_source_index(HOURS2, k, day_ahead=False) for k in range(1, 9)}
    ctx = dict(names=names, sidx=pd.Index(names), cell=stt.cell.values.astype(np.int64), cells=cells, starts=starts,
               ohour=ohour, q=q, temp=temp, qs3=fv.wsum(q, 3), qs24=fv.wsum(q, 24), cs=cs, cn=cn, cse=cse,
               cne=cne, run=run, src=src)
    log(f"context ready, rss {rss_gb():.2f} GB")
    return ctx


def gather2(arr, r, c):
    """arr[r, c] with NaN where c is outside [0, ncols)."""
    ok = (c >= 0) & (c < arr.shape[1]) & (r >= 0)
    return np.where(ok, arr[np.maximum(r, 0), np.clip(c, 0, arr.shape[1] - 1)], np.nan)


def read_fs_month(m, cols):
    a = pd.Timestamp(m + "-01")
    b = a + pd.offsets.MonthBegin(1)
    dset = ds.dataset(FS, format="parquet")
    f = (pc.field("local_date") >= pa.scalar(a.date(), pa.date32())) & \
        (pc.field("local_date") < pa.scalar(b.date(), pa.date32()))
    t = dset.to_table(columns=["station", "hour_utc"] + cols, filter=f)
    return t


def derive(hq, ht, t_global):
    """Weather features at the last hour of each window. hq, ht: [..., WIN] rain and temperature; t_global: hour
    index of the target."""
    f = {}
    x = hq[..., -1]
    f["rain_mm"] = x
    for k in (1, 2, 3):
        f[f"rain_l{k}"] = hq[..., -1 - k]
    for w in (3, 6, 24):
        s = hq[..., -w:]
        f[f"rain_sum{w}"] = np.where(np.isfinite(s).all(-1), np.nansum(s.astype(np.float64), -1), np.nan)
    known = np.isfinite(x)
    f["is_raining"] = np.where(known, x >= CUT, np.nan)
    ev = np.nan_to_num(hq, nan=0.0) >= CUT
    anyev = ev.any(-1)
    dist = np.argmax(ev[..., ::-1], axis=-1)            # 0 = target hour itself
    hs = np.where(anyev, np.minimum(dist, 48), np.where(t_global >= 48, 48, np.nan))
    f["hours_since_rain"] = np.where(known, hs, np.nan)
    tt = ht[..., -1]
    f["temp_c"] = tt
    f["temp_d3"] = tt - ht[..., -4]
    f["temp_d24"] = tt - ht[..., -25]
    return {k: v.astype(np.float32) for k, v in f.items()}


def obs_window(arr, t_idx):
    """[cells, len(t_idx), WIN] observed values at labels t-48..t."""
    off = np.arange(-(WIN - 1), 1)
    cols = t_idx[:, None] + off[None, :]
    ok = (cols >= 0) & (cols < arr.shape[1])
    w = arr[:, np.clip(cols, 0, arr.shape[1] - 1)]
    return np.where(ok[None], w, np.nan)


def read_issue_cycles(issue_idx, cells):
    """Return {var: [issue, lead 1 to 30, cell]} for the 00 UTC cycles at the given hour indices."""
    pf = pq.ParquetFile(ISSUE_FC)
    want = {int(i): j for j, i in enumerate(issue_idx)}
    out = {v: np.full((len(issue_idx), 30, len(cells)), np.nan, np.float32) for v in FC_VARS}
    cidx = pd.Index(cells)
    md = pf.metadata
    col = pf.schema_arrow.names.index("issue_time_utc")
    for g in range(md.num_row_groups):
        stt = md.row_group(g).column(col).statistics
        lo = int(hidx([pd.Timestamp(stt.min)])[0])
        hi = int(hidx([pd.Timestamp(stt.max)])[0])
        if not any(lo <= i <= hi for i in want):
            continue
        t = pf.read_row_group(g)
        it = hidx(t["issue_time_utc"].to_numpy())
        vt = hidx(t["valid_time_utc"].to_numpy())
        ld = t["lead_h"].to_numpy().astype(np.int64)
        assert (vt - it == ld).all(), "valid != issue + lead"
        d = pc.dictionary_encode(t["grid_id"].cast(pa.string())).combine_chunks()
        gi = cidx.get_indexer(d.dictionary.to_pylist())[d.indices.to_numpy()]
        j = np.array([want.get(int(x), -1) for x in it])
        ok = (j >= 0) & (gi >= 0)
        for v in FC_VARS:
            out[v][j[ok], ld[ok] - 1, gi[ok]] = t[v].to_numpy(zero_copy_only=False).astype(np.float32)[ok]
    return out


def read_short(v_lo, v_hi, cells):
    """Return {var: [cell, valid hour - v_lo, lead - 1]} for valid hours v_lo to v_hi."""
    pf = pq.ParquetFile(SHORT_FC)
    nv = v_hi - v_lo + 1
    out = {v: np.full((len(cells), nv, 6), np.nan, np.float32) for v in FC_VARS}
    cidx = pd.Index(cells)
    md = pf.metadata
    col = pf.schema_arrow.names.index("valid_time_utc")
    for g in range(md.num_row_groups):
        stt = md.row_group(g).column(col).statistics
        lo = int(hidx([pd.Timestamp(stt.min)])[0])
        hi = int(hidx([pd.Timestamp(stt.max)])[0])
        if hi < v_lo or lo > v_hi:
            continue
        t = pf.read_row_group(g)
        vt = hidx(t["valid_time_utc"].to_numpy())
        it = hidx(t["issue_time_utc"].to_numpy())
        ld = t["lead_h"].to_numpy().astype(np.int64)
        assert (vt - it == ld).all(), "valid != issue + lead"
        sel = (vt >= v_lo) & (vt <= v_hi)
        d = pc.dictionary_encode(t["grid_id"].cast(pa.string())).combine_chunks()
        gi = cidx.get_indexer(d.dictionary.to_pylist())[d.indices.to_numpy()]
        ok = sel & (gi >= 0)
        for v in FC_VARS:
            out[v][gi[ok], vt[ok] - v_lo, ld[ok] - 1] = t[v].to_numpy(zero_copy_only=False).astype(np.float32)[ok]
        del t
    return out


def issue_month(m, ctx):
    return issue_rows(read_fs_month(m, COPY_COLS + OBS_COLS), ctx)


def issue_lags(D, si, th, T, ctx):
    """Add the demand-history columns of a day-ahead row to D and return the source hour of lag24.
    si: station position, th: target hour index, T: issue hour index (00 UTC of the target local date). Only
    hours up to T-1 are read."""
    starts, src, oh = ctx["starts"], ctx["src"], ctx["ohour"]
    # trip lags: a source hour s can be used only if s <= T-1, otherwise take the day before
    s1 = src[1][th]
    use1 = s1 <= T - 1
    k0 = np.where(use1, 1, 2)
    D["lag24_src_days"] = k0.astype(np.int8)
    S = {k: src[k][th] for k in range(1, 9)}
    L = {k: gather2(starts, si, S[k]).astype(np.float32) for k in range(1, 9)}
    O = {k: np.where(S[k] >= 0, oh[np.maximum(S[k], 0)], False) for k in range(1, 9)}
    src_lag = np.where(use1, S[1], S[2])
    D["lag24"] = np.where(use1, L[1], L[2]).astype(np.float32)
    o24 = np.where(use1, O[1], O[2])
    D["lag24_ex"] = np.where(o24, np.nan, D["lag24"]).astype(np.float32)
    stk = np.stack([np.where(use1, L[k], L[k + 1]) for k in range(1, 8)])   # 7 most recent usable days
    with np.errstate(all="ignore"):
        nv = np.isfinite(stk).sum(0)
        tot = np.nansum(stk, 0)
        mx = np.nanmax(np.where(np.isfinite(stk), stk, -np.inf), 0)
        mn = np.nanmin(np.where(np.isfinite(stk), stk, np.inf), 0)
        D["mean_last7d_same_hour"] = np.where(nv >= 4, tot / np.maximum(nv, 1), np.nan).astype(np.float32)
        D["mean_last7d_same_hour_trim"] = np.where(nv >= 4, (tot - mx - mn) / np.maximum(nv - 2, 1),
                                                   np.nan).astype(np.float32)
    del stk, L, O
    j = T - 1
    for suf, cs, cn in (("", ctx["cs"], ctx["cn"]), ("_ex", ctx["cse"], ctx["cne"])):
        sm = gather2(cs, si, j)
        cnt = gather2(cn, si, j)
        D["station_mean_to_t24" + suf] = np.where(cnt > 0, sm / np.maximum(cnt, 1), np.nan).astype(np.float32)
    D["zero_run_t24"] = np.minimum(gather2(ctx["run"], si, j), fv.ZERO_RUN_CAP).astype(np.float32)
    return src_lag


def issue_rows(t, ctx):
    """Day-ahead rows for the station-hours in t, a table with the COPY_COLS and OBS_COLS columns of
    features_sample (the live builder makes the same table for hours that have not happened yet)."""
    stn = t["station"].cast(pa.string()).to_numpy(zero_copy_only=False)
    si = ctx["sidx"].get_indexer(stn)
    assert (si >= 0).all()
    th = hidx(t["hour_utc"].to_numpy())
    ldate = t["local_date"].to_numpy().astype("datetime64[D]")
    T = hidx(ldate.astype("datetime64[h]"))            # 00 UTC on the target local date
    lead = th - T
    assert lead.min() >= 4 and lead.max() <= 28, (lead.min(), lead.max())
    D = {"station": stn, "hour_utc": t["hour_utc"].to_numpy(), "issue_time_utc": HOURS2.values[T],
         "lead_h": lead.astype(np.int8)}
    for c in COPY_COLS:
        D[c] = t[c].to_numpy(zero_copy_only=False)
    for c in OBS_COLS:
        D["obs_" + c] = t[c].to_numpy(zero_copy_only=False)
    del t
    src_lag = issue_lags(D, si, th, T, ctx)
    # observed weather at the lag24 source hour
    cell = ctx["cell"][si]
    has = cell >= 0
    c0 = np.where(has, cell, -1)
    for name, arr in (("rain_at_lag24", ctx["q"]), ("rain_sum3_at_lag24", ctx["qs3"]),
                      ("rain_sum24_at_lag24", ctx["qs24"]), ("temp_at_lag24", ctx["temp"])):
        D[name] = gather2(arr, c0, src_lag).astype(np.float32)
    D["obs_rain_in_hour"] = gather2(ctx["q"], c0, th + 1).astype(np.float32)
    # weather per cell and issue: observed up to T, forecast after
    iss, inv = np.unique(T, return_inverse=True)
    fc = read_issue_cycles(iss, ctx["cells"])
    ncell = len(ctx["cells"])
    off = np.arange(-48, 30)
    colsx = iss[:, None] + off[None, :]
    okx = (colsx >= 0) & (off[None, :] <= 0)
    hq = np.where(okx[None], ctx["q"][:, np.clip(colsx, 0, N2 - 1)], np.nan).astype(np.float32)
    ht = np.where(okx[None], ctx["temp"][:, np.clip(colsx, 0, N2 - 1)], np.nan).astype(np.float32)
    fq = np.transpose(fc["precip_mm"], (2, 0, 1))              # [cell, issue, lead-1]
    ftp = np.transpose(fc["temp_c"], (2, 0, 1))
    hq[:, :, 49:] = fq[:, :, :29]                              # offsets 1..29 = leads 1..29
    ht[:, :, 49:] = ftp[:, :, :29]
    leads = np.arange(4, 29)
    # one window per lead 4 to 28: [cell, issue, lead, WIN]
    widx = (48 + leads)[:, None] + np.arange(-(WIN - 1), 1)[None, :]
    F = derive(hq[:, :, widx], ht[:, :, widx], iss[None, :, None] + leads[None, None, :])
    del hq, ht
    li = lead - 4
    for k, arr in F.items():
        D[k] = np.where(has, arr[np.maximum(c0, 0), inv, li], np.nan).astype(np.float32)
    for v, name in zip(FC_VARS, FC_OUT[:6]):
        D[name] = np.where(has, np.transpose(fc[v], (2, 0, 1))[np.maximum(c0, 0), inv, lead - 1],
                           np.nan).astype(np.float32)
    D["fc_precip_in_hour"] = np.where(has, fq[np.maximum(c0, 0), inv, lead], np.nan).astype(np.float32)
    D["fc_missing"] = (~(np.isfinite(D["fc_precip_mm"]) & np.isfinite(D["fc_temp_c"]))).astype(np.int8)
    return D, {"cycles": len(iss), "cycles_any_nan": [str(HOURS2[i]) for n_, i in enumerate(iss)
                                                      if not np.isfinite(fc["precip_mm"][n_]).all()
                                                      or not np.isfinite(fc["temp_c"][n_]).all()]}


def nowcast_month(m, ctx):
    return nowcast_rows(read_fs_month(m, ["starts", "local_date", "sample_weight", "outage_day", "has_cell"]), ctx)


def nowcast_rows(t, ctx):
    """Nowcast rows (leads 1 to 6) for the station-hours in t, a table with the columns read above."""
    stn = t["station"].cast(pa.string()).to_numpy(zero_copy_only=False)
    si = ctx["sidx"].get_indexer(stn)
    th = hidx(t["hour_utc"].to_numpy())
    base = {"station": stn, "hour_utc": t["hour_utc"].to_numpy(),
            "local_date": t["local_date"].to_numpy(zero_copy_only=False),
            "starts": t["starts"].to_numpy(), "sample_weight": t["sample_weight"].to_numpy(),
            "outage_day": t["outage_day"].to_numpy()}
    del t
    starts = ctx["starts"]
    cell = ctx["cell"][si]
    has = cell >= 0
    c0 = np.maximum(cell, 0)
    tu, tinv = np.unique(th, return_inverse=True)
    sl = read_short(int(tu.min()) - 6, int(tu.max()) + 1, ctx["cells"])
    v_lo = int(tu.min()) - 6
    qw = obs_window(ctx["q"], tu)                                # [cell, nt, WIN]
    tw = obs_window(ctx["temp"], tu)
    jj = np.arange(-(WIN - 1), 1)
    parts = []
    for L in range(1, 7):
        I = th - L
        D = dict(base)
        D["issue_time_utc"] = HOURS2.values[I]
        D["lead_h"] = np.full(len(th), L, np.int8)
        D["starts_issue_l1"] = gather2(starts, si, I - 1).astype(np.float32)
        s3 = np.stack([gather2(starts, si, I - k) for k in (1, 2, 3)])
        D["starts_issue_sum3"] = np.where(np.isfinite(s3).all(0), s3.sum(0), np.nan).astype(np.float32)
        s3 = np.stack([gather2(starts, si, I - 24 - k) for k in (1, 2, 3)])
        D["starts_issue_sum3_lag24"] = np.where(np.isfinite(s3).all(0), s3.sum(0), np.nan).astype(np.float32)
        del s3
        hq, ht = qw.copy(), tw.copy()
        for j in range(-L + 1, 1):                               # hours after the issue use the forecast
            p = WIN - 1 + j
            vi = tu + j - v_lo
            hq[:, :, p] = sl["precip_mm"][:, vi, L + j - 1]
            ht[:, :, p] = sl["temp_c"][:, vi, L + j - 1]
        F = derive(hq, ht, tu[None, :])
        del hq, ht
        for k, arr in F.items():
            D[k] = np.where(has, arr[c0, tinv], np.nan).astype(np.float32)
        vi = th - v_lo
        for v, name in zip(FC_VARS, FC_OUT[:6]):
            D[name] = np.where(has, sl[v][c0, vi, L - 1], np.nan).astype(np.float32)
        D["fc_precip_in_hour"] = (np.where(has, sl["precip_mm"][c0, vi + 1, L], np.nan) if L < 6
                                  else np.full(len(th), np.nan)).astype(np.float32)
        D["fc_missing"] = (~(np.isfinite(D["fc_precip_mm"]) & np.isfinite(D["fc_temp_c"]))).astype(np.int8)
        parts.append(D)
    del qw, tw, sl
    out = {k: np.concatenate([p[k] for p in parts]) for k in parts[0]}
    o = np.lexsort((out["lead_h"], np.tile(th, 6), np.tile(si, 6)))
    return {k: v[o] for k, v in out.items()}, {}


def to_table(D):
    cols = {}
    for k, v in D.items():
        if k == "station":
            cols[k] = pa.array(v, pa.string()).dictionary_encode()
        elif k in ("hour_utc", "issue_time_utc"):
            cols[k] = pa.array(np.asarray(v).astype("datetime64[us]"))
        elif k == "local_date":
            cols[k] = pa.array(np.asarray(v).astype("datetime64[D]"), pa.date32())
        elif k == "sample_group":
            cols[k] = pa.array(v, pa.string())
        else:
            cols[k] = pa.array(v)
    return pa.table(cols)


def mark_rebuilt():
    """The months that were built from estimates have now been rebuilt, so the next rebuild starts at the first month
    after the last trip count (12_merge_estimates.py keeps an earlier month marked until this has run)."""
    b = dict(config.BOUNDS)
    b["rebuild_from"] = (pd.Timestamp(b["trips_end"]) + pd.Timedelta(hours=1)).tz_localize("UTC").tz_convert(TZ).strftime("%Y-%m")
    config.write_bytes(config.path("trips", "series_bounds.json"), json.dumps(b, indent=1).encode())


def build(tables, months, rebuild_from=None):
    """Build the monthly parts. Months that already have a part are skipped, except those from rebuild_from on
    (the weeks the trip files do not cover are estimates that change every time 12_merge_estimates.py runs)."""
    ctx = load_context()
    for name in tables:
        fn = issue_month if name == "issue" else nowcast_month
        mlist = [m for m in months if m in (ISSUE_MONTHS if name == "issue" else NOW_MONTHS)]
        pdir = PARTS / name
        pdir.mkdir(parents=True, exist_ok=True)
        for m in mlist:
            fpath = pdir / f"{m}.parquet"
            if fpath.exists() and not (rebuild_from and m >= rebuild_from):
                continue
            t0 = time.time()
            D, info = fn(m, ctx)
            tab = to_table(D)
            n = tab.num_rows
            del D
            tmp = fpath.with_suffix(".tmp")
            pq.write_table(tab, tmp, compression="zstd", row_group_size=1_000_000)
            tmp.rename(fpath)
            del tab
            with open(pdir / f"{m}.json", "w") as f:
                json.dump({"rows": n, "seconds": round(time.time() - t0, 1), "rss_gb": round(rss_gb(), 2), **info}, f)
            log(f"{name} {m} rows {n:,} {time.time() - t0:.0f}s rss {rss_gb():.2f} GB")


def combine():
    for name, fname in (("issue", "issue_time_table.parquet"), ("nowcast", "nowcast_table.parquet")):
        files = sorted((PARTS / name).glob("*.parquet"))
        if not files:
            continue
        schema = None
        for f in files:
            s = pq.read_schema(f)
            schema = s if schema is None else pa.unify_schemas([schema, s], promote_options="permissive")
        OUTDIR.mkdir(parents=True, exist_ok=True)
        tmp = OUTDIR / (fname + ".tmp")
        w = pq.ParquetWriter(tmp, schema, compression="zstd")
        n = 0
        for f in files:
            pf = pq.ParquetFile(f)
            for g in range(pf.num_row_groups):
                t = pf.read_row_group(g)
                t = t.cast(schema) if t.schema != schema else t
                w.write_table(t)
                n += t.num_rows
        w.close()
        tmp.rename(OUTDIR / fname)
        log(f"{fname}: {n:,} rows from {len(files)} months")


def load_nowcast(month, columns=None, fs_columns=None):
    """Nowcast rows of one local month, joined to the given features_sample columns."""
    a = pd.Timestamp(month + "-01")
    b = a + pd.offsets.MonthBegin(1)
    f = (pc.field("local_date") >= pa.scalar(a.date(), pa.date32())) & \
        (pc.field("local_date") < pa.scalar(b.date(), pa.date32()))
    nc = ds.dataset(OUTDIR / "nowcast_table.parquet").to_table(columns=columns, filter=f).to_pandas()
    if fs_columns:
        fsd = ds.dataset(FS).to_table(columns=["station", "hour_utc"] + list(fs_columns), filter=f).to_pandas()
        for d_ in (nc, fsd):
            d_["station"] = d_["station"].astype(str)
        nc = nc.merge(fsd, on=["station", "hour_utc"], how="left", validate="many_to_one")
    return nc


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["build", "combine"])
    ap.add_argument("--table", default="both", choices=["issue", "nowcast", "both"])
    ap.add_argument("--months", nargs="*")
    ap.add_argument("--rebuild-from", default=None,
                    help="also rebuild months already built from this month (YYYY-MM) on, or 'auto'")
    a = ap.parse_args()
    if a.cmd == "build":
        config.require("features/features_sample.parquet", "features/features_sample_stations.csv", "features/outage_hours.csv",
                       "hrrr/hrrr_issue_cycle.parquet", "hrrr/hrrr_short_lead.parquet", "qpe/qpe_hourly.parquet",
                       "weather/temperature_hourly.parquet", config.TRIPS_FILE, step="07_build_issue_tables build")
        tabs = ["issue", "nowcast"] if a.table == "both" else [a.table]
        rebuild = a.rebuild_from
        if rebuild == "auto":     # the month after the last trip count, from 12_merge_estimates.py
            rebuild = config.BOUNDS.get("rebuild_from")
        build(tabs, a.months or ISSUE_MONTHS, rebuild)
        if a.rebuild_from == "auto" and rebuild and "trips_end" in config.BOUNDS and a.table == "both" and not a.months:
            mark_rebuilt()
    else:
        combine()
