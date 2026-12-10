"""Scale the status-feed counts to true trip starts.

The count of bikes taken from the status feed (09_status_to_hourly.py) is only about 64% of the true starts. fit
compares it with the true hourly starts from the trip files for a stretch of days where both exist, and stores a scale
factor for each station-size decile and local hour of day. apply multiplies recent counts by those factors.

Dates are New York dates. Refit when a new month of trip files has been added by 04_build_trips.py (the monthly
job does this). fit --latest picks the window itself: the last --days days (default 60) that have both trip counts
and status counts.

fit: writes DATA_ROOT/reference/demand_calibration.json. With --test-from it fits only on the days before that date,
prints how the factors do on the days from it, and still writes the file.
apply: writes DATA_ROOT/demand/estimated_starts_hourly/date=YYYY-MM-DD.parquet for UTC dates (default yesterday
and today). --since-trips starts at the last day of the trip file, which redoes every estimate that is still in use
after a refit.

  python data_pipeline/10_demand_calibration.py fit --start 2026-10-01 --end 2026-10-31 --test-from 2026-10-16
  python data_pipeline/10_demand_calibration.py fit --latest
  python data_pipeline/10_demand_calibration.py apply
  python data_pipeline/10_demand_calibration.py apply --since-trips
"""
import argparse
import io
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402
import demand  # noqa: E402

CALIB = config.path("reference", "demand_calibration.json")


def utc_bounds(first_local, last_local):
    """UTC start of the first New York date and UTC start of the day after the last one."""
    a = pd.Timestamp(first_local).tz_localize(demand.TZ).tz_convert("UTC").tz_localize(None)
    b = (pd.Timestamp(last_local) + pd.Timedelta(days=1)).tz_localize(demand.TZ).tz_convert("UTC").tz_localize(None)
    return a, b


def read_proxy(a, b):
    parts = []
    for day in pd.date_range(a.normalize(), (b - pd.Timedelta(seconds=1)).normalize(), freq="D"):
        p = config.path("demand", "proxy_hourly", f"date={day.date()}.parquet")
        if config.exists(p):
            parts.append(pd.read_parquet(io.BytesIO(config.read_bytes(p))))
    if not parts:
        raise SystemExit("no proxy files in that range; run 09_status_to_hourly.py first")
    d = pd.concat(parts, ignore_index=True)
    return d[(d["hour_utc"] >= a) & (d["hour_utc"] < b)]


def read_trips(a, b):
    fsys, inner = config.filesystem(config.path("trips", "trips_hourly.parquet"))
    f = (pc.field("hour_utc") >= pa.scalar(a)) & (pc.field("hour_utc") < pa.scalar(b))
    t = ds.dataset(inner, filesystem=fsys).to_table(columns=["station", "hour_utc", "starts"], filter=f).to_pandas()
    t = t.dropna(subset=["starts"])
    t["station"] = t["station"].astype(str)
    t["hour_utc"] = t["hour_utc"].astype("datetime64[ns]")
    return t


def joined(a, b):
    px = read_proxy(a, b)
    px["bikes_taken"] = demand.drop_thin_hours(px)         # the same hours the estimates leave out
    px = px.dropna(subset=["bikes_taken"]).rename(columns={"bikes_taken": "proxy"})
    px["hour_utc"] = px["hour_utc"].astype("datetime64[ns]")
    d = read_trips(a, b).merge(px[["station", "hour_utc", "proxy"]], on=["station", "hour_utc"], how="inner")
    d["starts"] = d["starts"].astype(float)
    d["proxy"] = d["proxy"].astype(float)
    d["hod"] = demand.local_hour(d["hour_utc"])
    d["local_date"] = d["hour_utc"].dt.tz_localize("UTC").dt.tz_convert(demand.TZ).dt.date
    return d


def score(name, d, est):
    y = d["starts"].values
    sd = pd.DataFrame({"s": d["station"].values, "d": d["local_date"].values, "y": y, "m": est}).groupby(
        ["s", "d"])[["y", "m"]].sum()
    return dict(method=name, ratio=round(est.sum() / y.sum(), 3), corr=round(np.corrcoef(y, est)[0, 1], 3),
                mae_hour=round(np.abs(y - est).mean(), 3), mae_station_day=round(np.abs(sd["y"] - sd["m"]).mean(), 2))


def latest_window(days):
    """The last `days` New York dates that have both trip counts and status counts."""
    t_end = demand.trips_last_hour(config.path("trips", "trips_hourly.parquet"))
    loc = t_end.tz_localize("UTC").tz_convert(demand.TZ)
    last_trip_day = loc.date() if loc.hour == 23 else (loc - pd.Timedelta(days=1)).date()
    files = config.list_files(config.path("demand", "proxy_hourly"))
    if not files:
        raise SystemExit("no proxy files; run 09_status_to_hourly.py first")
    stems = sorted(f.rsplit("/", 1)[-1][len("date="):-len(".parquet")] for f in files)
    # the first and last proxy files can be partial days, so leave them out
    first_ok, last_ok = pd.Timestamp(stems[0]) + pd.Timedelta(days=2), pd.Timestamp(stems[-1]) - pd.Timedelta(days=1)
    end = min(pd.Timestamp(last_trip_day), last_ok)
    start = max(end - pd.Timedelta(days=days - 1), first_ok)
    if start >= end:
        raise SystemExit(f"no overlap between trips (to {last_trip_day}) and status counts ({stems[0]} to {stems[-1]})")
    return str(start.date()), str(end.date())


def run_fit(a):
    config.require("trips/trips_hourly.parquet", step="10_demand_calibration fit")
    if a.latest:
        a.start, a.end = latest_window(a.days)
        print(f"window {a.start} to {a.end}")
    elif not (a.start and a.end):
        raise SystemExit("give --start and --end, or --latest")
    lo, hi = utc_bounds(a.start, a.end)
    cut = utc_bounds(a.test_from, a.test_from)[0] if a.test_from else hi
    d = joined(lo, hi)
    if len(d) < 10000:
        raise SystemExit(f"only {len(d)} station-hours have both trips and status counts between {a.start} and {a.end}; "
                         f"check that the trip file and the status counts cover those days")
    print(f"{len(d):,} station-hours with both trips and status counts", flush=True)
    trn, tst = d[d["hour_utc"] < cut], d[d["hour_utc"] >= cut]
    dec = demand.size_deciles(trn.groupby("station")["starts"].mean())
    trn = trn.assign(decile=trn["station"].map(dec))
    g, f = demand.fit_factors(trn)
    calib = dict(window=[a.start, a.end if not a.test_from else str(pd.Timestamp(a.test_from).date())],
                 fitted_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), rows=int(len(trn)),
                 stations=int(len(dec)), **{"global": g},
                 decile={s: int(v) for s, v in dec.items()},
                 factor={f"{i}_{h}": float(v) for (i, h), v in f.items()})
    if a.test_from and len(tst):
        tst = tst.assign(proxy_est=demand.apply_factors(
            tst.rename(columns={"proxy": "bikes_taken"}).assign(bikes_taken=tst["proxy"]), calib))
        res = [score("raw proxy", tst, tst["proxy"].values), score("global scale", tst, g * tst["proxy"].values),
               score("decile x hour", tst, tst["proxy_est"].values.astype(float))]
        print(f"fit on {trn['local_date'].min()} to {trn['local_date'].max()} ({len(trn):,} station-hours), "
              f"test on {tst['local_date'].min()} to {tst['local_date'].max()} ({len(tst):,})")
        print(pd.DataFrame(res).to_string(index=False))
    config.write_bytes(CALIB, json.dumps(calib).encode())
    print(f"global factor {g:.3f}, {len(dec)} stations, {len(f)} decile-hour factors -> {CALIB}")


def run_apply(a):
    config.require("reference/demand_calibration.json", step="10_demand_calibration apply (run fit first)")
    calib = json.loads(config.read_bytes(CALIB))
    today = datetime.now(timezone.utc).date()
    if a.since_trips:
        a.start = str(demand.trips_last_hour(config.path("trips", "trips_hourly.parquet")).date())
    first = pd.Timestamp(a.start or today - timedelta(days=1))
    last = pd.Timestamp(a.end or today)
    for day in pd.date_range(first, last, freq="D"):
        p = config.path("demand", "proxy_hourly", f"date={day.date()}.parquet")
        if not config.exists(p):
            print(f"{day.date()}: no proxy file")
            continue
        px = pd.read_parquet(io.BytesIO(config.read_bytes(p)))
        out = px[["station", "hour_utc"]].copy()
        out["est_starts"] = demand.apply_factors(px, calib)
        out["n_intervals"] = px["n_intervals"].values
        buf = io.BytesIO()
        out.to_parquet(buf, index=False)
        config.write_bytes(config.path("demand", "estimated_starts_hourly", f"date={day.date()}.parquet"),
                           buf.getvalue())
        print(f"{day.date()}: {len(out):,} station-hours, {out['est_starts'].sum():,.0f} estimated starts")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="mode", required=True)
    ft = sub.add_parser("fit")
    ft.add_argument("--start", help="first New York date of the fit window")
    ft.add_argument("--end", help="last New York date of the fit window")
    ft.add_argument("--latest", action="store_true", help="use the last --days days with trips and status counts")
    ft.add_argument("--days", type=int, default=60, help="length of the --latest window (default 60)")
    ft.add_argument("--test-from", help="fit before this date, score from it")
    ap_ = sub.add_parser("apply")
    ap_.add_argument("--from", dest="start", help="first UTC date (default yesterday)")
    ap_.add_argument("--to", dest="end", help="last UTC date (default today)")
    ap_.add_argument("--since-trips", action="store_true", help="start at the last day of the trip file")
    a = ap.parse_args()
    run_fit(a) if a.mode == "fit" else run_apply(a)


if __name__ == "__main__":
    main()
