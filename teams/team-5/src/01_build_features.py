"""Build the station-hour feature table in DATA_ROOT/features/ and check it.

    python src/01_build_features.py build [--months 2024-01 2026-10] [--no-sample] [--sample-only]
    python src/01_build_features.py check-leak    # recompute 5 random rows from trips, QPE and temperature
    python src/01_build_features.py check-dst     # check lag source hours around the DST changes

Needs about 4 GB of memory and a local or /Volumes DATA_ROOT.
"""
import argparse
import json
import sys
import time
from datetime import timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config  # noqa: E402
import features as F  # noqa: E402

NY, UTC = ZoneInfo(F.TZ), ZoneInfo("UTC")
FEAT_DIR = config.local_path("features")
FEAT = FEAT_DIR / "features"


def same(a, b, tol=1e-4):
    a, b = np.asarray(a, np.float64), np.asarray(b, np.float64)
    both_nan = np.isnan(a) & np.isnan(b)
    close = np.abs(a - b) <= tol * np.maximum(1, np.abs(a))
    return both_nan | close


def src_utc(t_utc, k):
    """Source hour of lag k computed with zoneinfo, to check features.local_source_index."""
    loc = t_utc.replace(tzinfo=UTC).astimezone(NY)
    wall = loc.replace(tzinfo=None) - timedelta(days=k)
    s = wall.replace(tzinfo=NY, fold=0).astimezone(UTC).replace(tzinfo=None)
    if (t_utc - s) < timedelta(hours=24):
        s = t_utc - timedelta(hours=24)
    return s


def check_leak(n=5, seed=622):
    rng = np.random.default_rng(seed)
    last = (F.T1 - pd.Timedelta(hours=6)).strftime("%Y-%m")
    first = (F.T0 + pd.offsets.MonthBegin(2)).strftime("%Y-%m")
    months = rng.choice(pd.period_range(first, last, freq="M").astype(str), n, replace=False)
    cols = ["station", "hour_utc", "lag24", "lag168", "lag336", "lag504", "lag672", "mean_last7d_same_hour",
            "sw_mean_4w", "sw_mean_8w_ex", "sw_median_8w_ex", "lag24_ex", "station_mean_to_t24", "zero_run_t24",
            "ends_lag168", "rain_at_lag24", "rain_sum24_at_lag24", "temp_at_lag168", "rain_sum3"]
    oh = pd.read_csv(FEAT_DIR / "outage_hours.csv", parse_dates=["hour_utc"]).set_index("hour_utc").outage_hour
    st = F.station_table(pd.read_csv(config.GRID_CELLS)).set_index("station")
    rows, out = [], []
    for m in months:
        t = pq.read_table(FEAT / f"month={m}" / "part.parquet", columns=cols).to_pandas()
        rows.append(t.iloc[rng.integers(len(t))])
        del t
    for r in rows:
        stn, t = str(r.station), pd.Timestamp(r.hour_utc).to_pydatetime()
        tr = pd.read_parquet(config.path("trips", "trips_hourly.parquet"), columns=["hour_utc", "starts", "ends"],
                             filters=[("station", "==", stn)]).set_index("hour_utc")
        S, E = tr.starts.astype(float), tr.ends.astype(float)
        srcs = {k: src_utc(t, k) for k in F.LOCAL_LAG_DAYS}
        latest = max(srcs.values())
        g = lambda k: S.get(pd.Timestamp(srcs[k]), np.nan)  # noqa: E731
        is_out = lambda k: bool(oh.get(pd.Timestamp(srcs[k]), 0))  # noqa: E731
        l7 = [g(k) for k in range(1, 8)]
        sw4 = [g(k) for k in (7, 14, 21, 28)]
        sw8x = [np.nan if is_out(k) else g(k) for k in range(7, 57, 7)]
        hist = S[S.index <= pd.Timestamp(t) - pd.Timedelta(hours=24)]
        zr = 0
        for ts, v in hist[::-1].items():
            if bool(oh.get(ts, 0)):
                continue
            if v == 0:
                zr += 1
            else:
                break
        cell = st.loc[stn, "grid_id"]
        s1 = pd.Timestamp(srcs[1])
        q = pd.read_parquet(config.path("qpe", "qpe_hourly.parquet"), filters=[("grid_id", "==", cell),
                            ("timestamp", ">=", s1 - pd.Timedelta(hours=23)), ("timestamp", "<=", pd.Timestamp(t))])
        q = q.set_index("timestamp").precip_mm
        tmp = pd.read_parquet(config.path("weather", "temperature_hourly.parquet"), columns=["timestamp", "grid_id", "temp_c"],
                              filters=[("timestamp", "==", pd.Timestamp(srcs[7]))])
        tmp = tmp[tmp.grid_id.astype(str) == cell].temp_c
        qw = q[(q.index > s1 - pd.Timedelta(hours=24)) & (q.index <= s1)]
        hand = {
            "lag24": g(1), "lag168": g(7), "lag336": g(14), "lag504": g(21), "lag672": g(28),
            "mean_last7d_same_hour": np.nanmean(l7) if np.isfinite(l7).sum() >= 4 else np.nan,
            "sw_mean_4w": np.nanmean(sw4) if np.isfinite(sw4).sum() >= 2 else np.nan,
            "sw_mean_8w_ex": np.nanmean(sw8x) if np.isfinite(sw8x).sum() >= 4 else np.nan,
            "sw_median_8w_ex": np.nanmedian(sw8x) if np.isfinite(sw8x).sum() >= 4 else np.nan,
            "lag24_ex": np.nan if is_out(1) else g(1),
            "station_mean_to_t24": hist.mean() if len(hist) else np.nan,
            "zero_run_t24": min(zr, F.ZERO_RUN_CAP) if len(hist) else np.nan,
            "ends_lag168": E.get(pd.Timestamp(srcs[7]), np.nan),
            "rain_at_lag24": q.get(s1, np.nan),
            "rain_sum24_at_lag24": qw.sum() if len(qw) == 24 else np.nan,
            "temp_at_lag168": tmp.iloc[0] if len(tmp) else np.nan,
            "rain_sum3": q[q.index > pd.Timestamp(t) - pd.Timedelta(hours=3)].sum(),
        }
        rec = {"station": stn, "hour_utc": str(t), "hour_local": str(t.replace(tzinfo=UTC).astimezone(NY)),
               "latest_trip_source_utc": str(latest), "hours_before_t": (t - latest).total_seconds() / 3600,
               "station_mean_uses_upto": str(hist.index.max()) if len(hist) else None}
        bad = []
        for k, v in hand.items():
            ok = bool(same([v], [r[k]])[0])
            rec[k] = [None if pd.isna(v) else float(v), None if pd.isna(r[k]) else float(r[k]), ok]
            if not ok:
                bad.append(k)
        rec["mismatches"] = bad
        out.append(rec)
    (FEAT_DIR / "check_leak.json").write_text(json.dumps(out, indent=1))
    for rec in out:
        print(rec["station"], rec["hour_local"], "latest source", rec["hours_before_t"], "h before t; mismatches",
              rec["mismatches"])
    print("all source hours >= 24 h before t:", all(r["hours_before_t"] >= 24 for r in out))


def check_dst():
    H = pd.date_range("2025-02-01", "2026-11-15", freq="h")
    loc = H.tz_localize("UTC").tz_convert(F.TZ)
    rows = []
    for k in (1, 7):
        s = F.local_source_index(H, k)
        for day in ("2025-03-09", "2025-03-10", "2025-11-02", "2025-11-03", "2026-03-08", "2026-03-09",
                    "2026-11-01", "2026-11-02"):
            for i in np.nonzero(loc.strftime("%Y-%m-%d") == day)[0]:
                indep = src_utc(H[i].to_pydatetime(), k)
                rows.append({"k_days": k, "target_local": loc[i].strftime("%Y-%m-%d %H:%M %Z"),
                             "target_utc": H[i], "source_local": loc[s[i]].strftime("%Y-%m-%d %H:%M %Z"),
                             "source_utc": H[s[i]], "elapsed_h": int(i - s[i]),
                             "same_local_hour": loc[s[i]].hour == loc[i].hour,
                             "matches_zoneinfo": H[s[i]] == pd.Timestamp(indep)})
    d = pd.DataFrame(rows)
    d.to_csv(FEAT_DIR / "check_dst_lags.csv", index=False)
    print(d.groupby(["k_days"]).agg(n=("elapsed_h", "size"), min_elapsed=("elapsed_h", "min"),
                                    max_elapsed=("elapsed_h", "max"), not_same_hour=("same_local_hour",
                                                                                     lambda x: int((~x).sum())),
                                    zoneinfo_mismatch=("matches_zoneinfo", lambda x: int((~x).sum()))))
    print(d[~d.same_local_hour | (d.elapsed_h != d.k_days * 24)].to_string(index=False))
    # check lag24 against starts at the source hour for the busiest station in March 2025
    t = pq.read_table(FEAT / "month=2025-03" / "part.parquet", columns=["station", "hour_utc", "starts", "lag24",
                                                                         "lag168"]).to_pandas()
    stn = t.groupby("station", observed=True).starts.sum().idxmax()
    x = t[t.station == stn].set_index("hour_utc")
    s1 = F.local_source_index(F.HOURS, 1)
    idx = F.hour_index(x.index.values)
    exp = np.array([x.starts.get(F.HOURS[j], np.nan) if j >= 0 else np.nan for j in s1[idx]], float)
    inside = np.array([F.HOURS[j] in x.index if j >= 0 else False for j in s1[idx]])
    print("table check 2025-03, station", stn, "lag24 == starts at source:",
          int(same(exp[inside], x.lag24.values[inside]).sum()), "of", int(inside.sum()))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("what", choices=["build", "check-leak", "check-dst"])
    ap.add_argument("--months", nargs=2, default=None)
    ap.add_argument("--no-sample", action="store_true")
    ap.add_argument("--sample-only", action="store_true",
                    help="write only features_sample.parquet, not the per-month files for all stations (the weekly job)")
    a = ap.parse_args()
    t0 = time.time()
    if a.what == "build":
        months = None if a.months is None else pd.period_range(*a.months, freq="M").astype(str)
        print(F.build(months=months, write=not a.sample_only, sample=not a.no_sample))
    elif a.what == "check-leak":
        check_leak()
    else:
        check_dst()
    print(f"done in {time.time() - t0:.0f}s")
