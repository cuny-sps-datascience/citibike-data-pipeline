"""Build the model rows for a new issue, from the estimated demand, so 03_predict.py can run on it.

The issue tables made by 07_build_issue_tables.py only reach as far as the trip files, which come monthly. This
script makes the same rows for the newest issue. It calls the same functions instead of copying the feature
definitions, with demand taken from a series that has the true trip counts up to the last published month and the
estimates from 10_demand_calibration.py after that. Missing estimate hours are filled from the same hour 1, 2 or
3 weeks earlier (src/demand.py, fill_weeks_back).

One file per issue is written to DATA_ROOT/forecast/live/<product>/issue=YYYYMMDDHH.parquet. 03_predict.py and
src/tables.py read it before they look in the issue table.

  python data_pipeline/11_build_live_rows.py --product dayahead            # newest 00 UTC HRRR cycle
  python data_pipeline/11_build_live_rows.py --product nowcast             # newest HRRR cycle
  python data_pipeline/11_build_live_rows.py --product nowcast --issue-time 2026-12-09T14
  python data_pipeline/11_build_live_rows.py --product dayahead --first 2026-10-18 --last 2026-10-31   # replay

A row only uses demand up to the hour before the issue (the nowcast) or up to 00 UTC of the issue day
(the day-ahead, which looks at least a day back), the same as in training.
--est-from sets the first hour that comes from estimates (default: the hour after the last trip count). A replay of
past weeks sets it to the first day the trip files would not have covered then.
"""
import argparse
import importlib.util
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "src"))
import config  # noqa: E402

HORIZON_H = 36          # the day-ahead rows look up to 29 hours past the issue


def newest_issue(path, column="issue_time_utc"):
    """Latest issue time in an HRRR parquet file, from the row-group statistics."""
    pf = pq.ParquetFile(path)
    col = pf.schema_arrow.names.index(column)
    return max(pd.Timestamp(pf.metadata.row_group(g).column(col).statistics.max) for g in range(pf.num_row_groups))


def pick_issues(a):
    if a.first:
        last = a.last or a.first
        if a.product == "dayahead":
            return list(pd.date_range(a.first, last, freq="D"))
        return list(pd.date_range(pd.Timestamp(a.first), pd.Timestamp(last) + pd.Timedelta(hours=23), freq="h"))
    if a.issue_time != "latest":
        return [pd.Timestamp(a.issue_time).floor("h")]
    fc = config.local_path("hrrr", "hrrr_issue_cycle.parquet" if a.product == "dayahead" else "hrrr_short_lead.parquet")
    # never an issue in the future, whatever the tables hold
    return [min(newest_issue(fc), pd.Timestamp.now("UTC").tz_localize(None).floor("h"))]


MAX_AGE_H = {"dayahead": 12, "nowcast": 6}


def check_fresh(issue, now, product, max_age=None):
    """Stop when the newest HRRR issue is too old. Without this a failed weather fetch would build and
    predict the rows of an earlier issue and the job would still look fine. max_age is in hours (0 turns it off)."""
    limit = MAX_AGE_H[product] if max_age is None else max_age
    age = (now - pd.Timestamp(issue)) / pd.Timedelta(hours=1)
    if limit and age > limit:
        raise SystemExit(f"the newest {product} HRRR issue is {issue} ({age:.0f} hours old, limit {limit}); "
                         f"check the weather refresh, or pass --max-age-hours 0 to build it anyway")


def load_script(name):
    spec = importlib.util.spec_from_file_location(name.replace(".py", "").replace("-", "_").lstrip("0123456789_"), HERE / name)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def sample_info(names):
    samp = pd.read_csv(config.local_path("features", "features_sample_stations.csv"), dtype={"station": str})
    samp = samp.set_index("station").reindex(names)
    return samp["stratum"].astype(str).values, samp["sample_weight"].values.astype(np.float32)


def frame_table(fv, ctx, si, th, group, weight):
    """features_sample-style columns for the given station-hours as an Arrow table."""
    D = fv.frame_rows(si, th, ctx)
    D["sample_group"] = group[si]
    D["sample_weight"] = weight[si]
    D.pop("starts_is_est", None)
    return D, fv.to_table(D, ctx["names"])


ACTIVE_DAYS = 7


def active_stations(starts, issue_idx):
    """Stations with a count in the ACTIVE_DAYS days before the issue hour. The issue tables only have rows for
    hours a station existed, so a station that has no counts at all (not open yet, or gone) gets no row."""
    lo = max(issue_idx - ACTIVE_DAYS * 24, 0)
    return np.isfinite(starts[:, lo:issue_idx]).any(axis=1)


def dayahead_rows(M7, fv, ctx, ctx7, issue, group, weight):
    """Rows for one 00 UTC issue: every active sample station, the 24 local hours of the issue's date."""
    local_day = np.datetime64(issue.date())
    th = np.nonzero(ctx["tf"].local_date.values.astype("datetime64[D]") == local_day)[0]
    stations = np.nonzero(active_stations(ctx["starts"], int(fv.hour_index([issue])[0])))[0]
    si, thr = np.repeat(stations, len(th)), np.tile(th, len(stations))
    _, t = frame_table(fv, ctx, si, thr, group, weight)
    D, _ = M7.issue_rows(t, ctx7)
    return M7.to_table(D)


def nowcast_rows(M7, fv, ctx, ctx7, issues, group, weight):
    """Rows for the given hourly issues: the six hours after each one, every sample station."""
    first = int(fv.hour_index([issues[0]])[0])
    last = int(fv.hour_index([issues[-1]])[0])
    th = np.arange(first + 1, last + 7)
    ns = len(ctx["names"])
    si, thr = np.repeat(np.arange(ns), len(th)), np.tile(th, ns)
    Dfr, t = frame_table(fv, ctx, si, thr, group, weight)
    nc, _ = M7.nowcast_rows(t, ctx7)
    nc = pd.DataFrame(nc)
    nc["station"] = nc["station"].astype(str)
    fr = pd.DataFrame({k: v for k, v in Dfr.items() if k != "station"})
    fr["station"] = np.asarray(ctx["names"])[si]
    # the features_sample columns the nowcast needs, with observed weather renamed obs_*, as tables.py does
    obs = M7.ms.WEATHER + ["wx_missing_qpe", "wx_missing_temp"]
    fr = fr.rename(columns={c: "obs_" + c for c in obs if c in fr})
    extra = [c for c in fr.columns if c not in nc.columns or c in ("station", "hour_utc")]
    out = nc.merge(fr[extra], on=["station", "hour_utc"], how="left", validate="many_to_one")
    keep = np.array(out["issue_time_utc"].isin(pd.DatetimeIndex(issues).astype("datetime64[us]")).values)
    # drop stations that were not active at the issue (see active_stations)
    pos = pd.Series(np.arange(len(ctx["names"])), index=ctx["names"])
    issue_idx = fv.hour_index(out["issue_time_utc"].values)
    fin = np.cumsum(np.isfinite(ctx["starts"]), axis=1, dtype=np.int32)
    s_i = pos.reindex(out["station"]).values
    hi = np.clip(issue_idx - 1, 0, fin.shape[1] - 1)
    lo = np.clip(issue_idx - ACTIVE_DAYS * 24 - 1, 0, fin.shape[1] - 1)
    before = np.where(issue_idx - ACTIVE_DAYS * 24 - 1 >= 0, fin[s_i, lo], 0)
    keep &= (fin[s_i, hi] - before) > 0
    return pa.Table.from_pandas(out[keep].reset_index(drop=True), preserve_index=False)


def write_issue_file(product, issue, table):
    out = config.path("forecast", "live", product, f"issue={issue:%Y%m%d%H}.parquet")
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="zstd")
    config.write_bytes(out, sink.getvalue().to_pybytes())
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--product", choices=["dayahead", "nowcast"], required=True)
    ap.add_argument("--issue-time", default="latest", help="UTC issue hour, e.g. 2026-12-09T14, or 'latest'")
    ap.add_argument("--first", help="first issue (UTC date or hour) of a replay")
    ap.add_argument("--last", help="last issue of a replay (a date covers all its hours)")
    ap.add_argument("--est-from", default=None, help="first UTC hour taken from estimates (default: after the trips)")
    ap.add_argument("--chunk", type=int, default=48, help="nowcast issues built at once")
    ap.add_argument("--max-age-hours", type=int, default=None,
                    help="with --issue-time latest, stop if the newest HRRR issue is older than this "
                         "(default 12 for the day-ahead, 6 for the nowcast, 0 = no check)")
    a = ap.parse_args(argv)

    config.require("features/features_sample_stations.csv", "reference/stations.parquet",
                   "reference/station_grid_lookup.csv", "qpe/qpe_hourly.parquet", "weather/temperature_hourly.parquet",
                   "hrrr/hrrr_issue_cycle.parquet", "hrrr/hrrr_short_lead.parquet", "trips/trips_hourly.parquet",
                   step="11_build_live_rows")
    issues = pick_issues(a)
    if a.issue_time == "latest" and not a.first:
        check_fresh(issues[0], pd.Timestamp.now("UTC").tz_localize(None), a.product, a.max_age_hours)
    if a.product == "dayahead" and any(i.hour for i in issues):
        raise SystemExit("day-ahead issues are 00 UTC")
    # the feature modules take their hour range from config when they are imported
    end = (max(issues) + pd.Timedelta(hours=HORIZON_H)).strftime("%Y-%m-%d %H:%M")
    config.SERIES_END = config.FORECAST_END = end
    import demand
    import features as fv
    M7 = load_script("07_build_issue_tables.py")
    assert len(fv.HOURS) == len(M7.HOURS2), "series and forecast ranges differ"

    samp = pd.read_csv(config.local_path("features", "features_sample_stations.csv"), dtype={"station": str})
    names = sorted(samp.station[samp.sampled].astype(str))
    group, weight = sample_info(names)
    trips = config.trips_path()
    est_from = pd.Timestamp(a.est_from) if a.est_from else demand.trips_last_hour(trips) + pd.Timedelta(hours=1)
    est = demand.read_estimates(est_from.normalize(), pd.Timestamp(end).normalize())
    starts, is_est, sys_h = demand.combined_series(names, fv.HOURS, trips, est, est_from,
                                                   fill_until=max(issues) - pd.Timedelta(hours=1))
    print(f"demand: trips before {est_from}, estimates after ({len(est):,} estimate rows, "
          f"{int(is_est.sum()):,} station-hours used)", flush=True)
    if a.product == "nowcast":
        # the last three hours are the nowcast's strongest lags; say so when they come from earlier weeks
        last3 = [h for h in pd.date_range(max(issues) - pd.Timedelta(hours=3), periods=3, freq="h") if h >= est_from]
        have = set(pd.DatetimeIndex(est.loc[est["est_starts"].notna(), "hour_utc"]))
        gap = [str(h) for h in last3 if h not in have]
        if gap:
            print(f"WARNING: no demand estimate for {', '.join(gap)}; those hours use the same hour 1 to 3 weeks earlier",
                  flush=True)
    ctx = fv.live_context(names, starts, sys_h, is_est)
    ctx7 = M7.make_context(names, ctx["st"], ctx["cells"], starts, ctx["ohour"], ctx["raw"]["q"], ctx["raw"]["temp"])

    if a.product == "dayahead":
        for issue in issues:
            out = write_issue_file("dayahead", issue, dayahead_rows(M7, fv, ctx, ctx7, issue, group, weight))
            print(f"dayahead issue {issue}: -> {out}", flush=True)
    else:
        for k in range(0, len(issues), a.chunk):
            part = issues[k:k + a.chunk]
            tab = nowcast_rows(M7, fv, ctx, ctx7, part, group, weight)
            iss = pd.DatetimeIndex(tab["issue_time_utc"].to_numpy())
            for issue in part:
                sel = np.nonzero(iss == issue)[0]
                out = write_issue_file("nowcast", issue, tab.take(pa.array(sel)))
            print(f"nowcast issues {part[0]} to {part[-1]} written ({len(tab):,} rows)", flush=True)


if __name__ == "__main__":
    main()
