"""Count hourly starts and ends per station from the public Citi Bike monthly trip files.

Each month is downloaded, counted by local hour and saved to raw/trips_monthly/YYYYMM.parquet (months already
there are skipped). Then all months are converted to UTC and written to trips/trips_hourly.parquet and
reference/stations.parquet. The repeated hour on the fall-back day is split between its two UTC hours.
"""
import argparse
import json
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402

MONTHLY = config.local_path("raw", "trips_monthly")
URL = "https://s3.amazonaws.com/tripdata/{month}-citibike-tripdata.zip"
TZ = "America/New_York"
COUNT_COLS = ["starts", "ends", "starts_member", "starts_casual", "starts_classic", "starts_electric"]
OLD = {"Start Time": "started_at", "Stop Time": "ended_at", "Start Station ID": "start_station_id",
       "End Station ID": "end_station_id", "Start Station Name": "start_station_name",
       "End Station Name": "end_station_name", "Start Station Latitude": "start_lat",
       "Start Station Longitude": "start_lng", "End Station Latitude": "end_lat",
       "End Station Longitude": "end_lng", "User Type": "member_casual"}


def download(month, dest, tries=5):
    import time
    for i in range(tries):
        try:
            req = urllib.request.Request(URL.format(month=month), headers={"User-Agent": "static-data-script/1.0"})
            with urllib.request.urlopen(req, timeout=120) as r, open(dest, "wb") as f:
                while chunk := r.read(1 << 20):
                    f.write(chunk)
            return
        except Exception as e:
            if i == tries - 1:
                raise
            time.sleep(5 * 2 ** i)


def latest_published_month():
    """The newest month whose trip file is online: try last month, then the three before it."""
    m = pd.Timestamp.now().to_period("M")
    for back in range(1, 5):
        month = (m - back).strftime("%Y%m")
        try:
            req = urllib.request.Request(URL.format(month=month), method="HEAD",
                                         headers={"User-Agent": "static-data-script/1.0"})
            urllib.request.urlopen(req, timeout=60).close()
            return (m - back).strftime("%Y-%m")
        except Exception:
            continue
    raise SystemExit("no trip file found for the last four months")


def norm_id(s):
    return s.astype("string").str.strip()


def count_month(zip_path):
    starts, ends, sts, ends_st = [], [], [], []
    rows = 0
    null_start = 0
    with zipfile.ZipFile(zip_path) as z:
        for name in sorted(z.namelist()):
            if not name.endswith(".csv") or "__MACOSX" in name:
                continue
            for c in pd.read_csv(z.open(name), chunksize=1_000_000, dtype=str):
                c = c.rename(columns=OLD)
                rows += len(c)
                c["started_at"] = pd.to_datetime(c["started_at"], format="mixed")
                c["ended_at"] = pd.to_datetime(c["ended_at"], format="mixed")
                if "rideable_type" not in c:
                    c["rideable_type"] = None
                c["start_station_id"] = norm_id(c["start_station_id"])
                c["end_station_id"] = norm_id(c["end_station_id"])
                null_start += c["start_station_id"].isna().sum()
                s = c.dropna(subset=["start_station_id"]).copy()
                s["hour_local"] = s["started_at"].dt.floor("h")
                s["starts"] = 1
                s["starts_member"] = (s["member_casual"].str.lower().isin(["member", "subscriber"])).astype(int)
                s["starts_casual"] = (s["member_casual"].str.lower().isin(["casual", "customer"])).astype(int)
                s["starts_classic"] = s["rideable_type"].isin(["classic_bike", "docked_bike"]).astype(int)
                s["starts_electric"] = (s["rideable_type"] == "electric_bike").astype(int)
                starts.append(s.groupby(["start_station_id", "hour_local"])[
                    ["starts", "starts_member", "starts_casual", "starts_classic", "starts_electric"]].sum()
                    .reset_index().rename(columns={"start_station_id": "station"}))
                e = c.dropna(subset=["end_station_id", "ended_at"]).copy()
                e["hour_local"] = e["ended_at"].dt.floor("h")
                ends.append(e.groupby(["end_station_id", "hour_local"]).size().rename("ends").reset_index()
                            .rename(columns={"end_station_id": "station"}))
                for pre, idc, nm, la, lo, out in (("start", "start_station_id", "start_station_name", "start_lat",
                                                   "start_lng", sts), ("end", "end_station_id", "end_station_name",
                                                                      "end_lat", "end_lng", sts)):
                    if nm in c:
                        t = c[[idc, nm, la, lo]].dropna(subset=[idc]).copy()
                        t.columns = ["station", "name", "lat", "lon"]
                        t["lat"] = pd.to_numeric(t["lat"], errors="coerce")
                        t["lon"] = pd.to_numeric(t["lon"], errors="coerce")
                        out.append(t.groupby(["station", "name"]).agg(n=("lat", "size"), lat=("lat", "median"),
                                                                       lon=("lon", "median")).reset_index())
    keys = ["station", "hour_local"]
    st = pd.concat(starts).groupby(keys, as_index=False).sum()
    en = pd.concat(ends).groupby(keys, as_index=False).sum()
    hourly = st.merge(en, on=keys, how="outer").fillna(0)
    for col in COUNT_COLS:
        hourly[col] = hourly[col].astype("int32")
    sdf = pd.concat(sts)
    sdf["w"] = sdf["n"]
    names = sdf.groupby(["station", "name"], as_index=False).agg(n=("n", "sum"), lat=("lat", "median"),
                                                                  lon=("lon", "median"))
    meta = {"source_rows": int(rows), "null_start_station": int(null_start),
            "starts": int(hourly["starts"].sum()), "ends": int(hourly["ends"].sum())}
    return hourly, names, meta


def do_month(month, dry):
    out = MONTHLY / f"{month}.parquet"
    if out.exists():
        return
    if dry:
        print("would fetch", URL.format(month=month))
        return
    scratch = config.local_path("cache", "trips_zip")
    scratch.mkdir(parents=True, exist_ok=True)
    zp = scratch / f"{month}.zip"
    download(month, zp)
    hourly, names, meta = count_month(zp)
    names.to_parquet(MONTHLY / f"{month}_stations.parquet", index=False)
    (MONTHLY / f"{month}_meta.json").write_text(json.dumps(meta))
    hourly.to_parquet(out, index=False)
    zp.unlink()
    print(f"{month}: {meta}", flush=True)


def to_utc(df):
    """Convert local hours to UTC and split the repeated fall-back hour in two."""
    loc = df["hour_local"]
    first = loc.dt.tz_localize(TZ, ambiguous=True, nonexistent="shift_forward")
    unamb = loc.dt.tz_localize(TZ, ambiguous="NaT", nonexistent="shift_forward")
    amb = unamb.isna()
    df = df.copy()
    df["hour_utc"] = first.dt.tz_convert("UTC").dt.tz_localize(None)
    if amb.any():
        a = df[amb].copy()
        second = loc[amb].dt.tz_localize(TZ, ambiguous=False).dt.tz_convert("UTC").dt.tz_localize(None)
        b = a.copy()
        b["hour_utc"] = second
        for col in COUNT_COLS:
            a[col] = (a[col] + 1) // 2
            b[col] = df.loc[amb, col] // 2
        df = pd.concat([df[~amb], a, b], ignore_index=True)
    return df.drop(columns="hour_local")


def assemble(first, last):
    months = pd.period_range(first, last, freq="M")
    parts = []
    for m in months:
        p = pd.read_parquet(MONTHLY / f"{m.strftime('%Y%m')}.parquet")
        p["month"] = m.strftime("%Y-%m")
        parts.append(p)
    allm = pd.concat(parts, ignore_index=True)
    seen = allm.groupby("station")["month"].agg(["min", "max"])
    u = to_utc(allm.drop(columns="month"))
    u = u.groupby(["station", "hour_utc"], as_index=False)[COUNT_COLS].sum()
    hour_min = u.groupby("station")["hour_utc"].min()

    def utc_start(per):
        return pd.Timestamp(per.start_time).tz_localize(TZ, nonexistent="shift_forward").tz_convert("UTC").tz_localize(None)

    def utc_end(per):
        return pd.Timestamp(per.end_time).floor("h").tz_localize(TZ, ambiguous=False).tz_convert("UTC").tz_localize(None)

    out = config.local_path("trips", "trips_hourly.parquet")
    out.parent.mkdir(parents=True, exist_ok=True)
    writer = None
    stations = sorted(seen.index)
    total = 0
    for i in range(0, len(stations), 200):
        frames = []
        grp = u[u["station"].isin(stations[i:i + 200])]
        for st, part in grp.groupby("station"):
            rng = pd.date_range(utc_start(pd.Period(seen.loc[st, "min"])), utc_end(pd.Period(seen.loc[st, "max"])),
                                freq="h")
            f = part.set_index("hour_utc")[COUNT_COLS].reindex(rng)
            f = f.fillna(0).astype("float64")
            f[f.index < hour_min[st]] = np.nan
            f = f.astype("Int32")
            f.insert(0, "hour_utc", rng)
            f.insert(0, "station", st)
            frames.append(f.reset_index(drop=True))
        df = pd.concat(frames, ignore_index=True)
        df["hour_local"] = (df["hour_utc"].dt.tz_localize("UTC").dt.tz_convert(TZ).dt.tz_localize(None))
        tbl = pa.Table.from_pandas(df, preserve_index=False)
        if writer is None:
            writer = pq.ParquetWriter(out, tbl.schema, compression="zstd")
        writer.write_table(tbl)
        total += len(df)
        print(f"assembled {min(i + 200, len(stations))}/{len(stations)} stations, {total:,} rows", flush=True)
    writer.close()

    names = pd.concat([pd.read_parquet(MONTHLY / f"{m.strftime('%Y%m')}_stations.parquet")
                       for m in months])
    nm = names.sort_values("n").groupby("station")["name"].last()
    ll = names.groupby("station")[["lat", "lon"]].median()
    tot = allm.groupby("station")["starts"].sum()
    s = pd.DataFrame({"short_name": seen.index, "name": nm.reindex(seen.index).values,
                      "lat": ll["lat"].reindex(seen.index).values, "lon": ll["lon"].reindex(seen.index).values,
                      "first_month": seen["min"].values, "last_month": seen["max"].values,
                      "total_starts": tot.reindex(seen.index).values})
    info = pd.read_parquet(config.local_path("reference", "station_info.parquet"))
    info = info.sort_values("fetched_at").groupby("station_id", as_index=False).tail(1)
    info = info[["station_id", "short_name", "capacity"]].drop_duplicates("short_name")
    s = s.merge(info, on="short_name", how="left")
    s["matched"] = s["station_id"].notna()
    s.to_parquet(config.local_path("reference", "stations.parquet"), index=False)
    print(f"stations: {len(s)}, matched {int(s['matched'].sum())}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--first", default="2024-01")
    ap.add_argument("--last", default="2026-10", help="last month, YYYY-MM, or 'latest' (newest published month)")
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--require-existing", action="store_true",
                    help="stop if the earlier months are not there, instead of downloading them all again (monthly job)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--skip-assemble", action="store_true")
    a = ap.parse_args()
    if a.require_existing:
        config.require("trips/trips_hourly.parquet", "reference/stations.parquet", "raw/trips_monthly/202401.parquet",
                       step="04_build_trips (adding the newest month)")
    if a.last == "latest":
        a.last = latest_published_month()
        print("latest published month:", a.last, flush=True)
    MONTHLY.mkdir(parents=True, exist_ok=True)
    config.local_path("reference").mkdir(parents=True, exist_ok=True)
    ms = pd.period_range(a.first, a.last, freq="M").strftime("%Y%m")
    with ThreadPoolExecutor(min(a.workers, 3)) as ex:
        list(ex.map(lambda m: do_month(m, a.dry_run), ms))
    if not a.dry_run and not a.skip_assemble:
        assemble(a.first, a.last)


if __name__ == "__main__":
    main()
