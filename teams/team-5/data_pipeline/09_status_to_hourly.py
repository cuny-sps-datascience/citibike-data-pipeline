"""Turn 5-minute station-status snapshots into bikes taken per station and hour (before any scaling).

The counting rule is in src/demand.py. Output: DATA_ROOT/demand/proxy_hourly/date=YYYY-MM-DD.parquet, one file per
UTC date, with station (the trip-file id), hour_utc, bikes_taken and n_intervals (how many snapshot pairs were
counted). A station-hour with few intervals missed polls, so its count is low.

live: use the course workspace's archive of the status feed (config.STATUS_RAW, one json.gz file per snapshot) for one UTC hour. The default is the last hour that is over, never the
current one, because its count would be incomplete. It reads from 15 minutes before the hour so the first pair of
the hour is not lost.
archive: use the course export of past days (the folder with nyc_date=... partitions, local or on S3).
It is a weekly batch, so it is only good for history and for fitting the calibration, not for live use. Its counts
replace the ones made from our own snapshots for the same hours, and it has every 5-minute snapshot, so it is the
better source whenever it covers the day.
compact: the poller leaves about 288 small files a day. Days older than --before (default: two days ago) are
merged into one file, date=YYYY-MM-DD/compacted.parquet, and the small files are deleted only after the merged file
has been read back and checked. live does this at the end of each run.

  python data_pipeline/09_status_to_hourly.py live
  python data_pipeline/09_status_to_hourly.py live --hour 2026-12-09T14
  python data_pipeline/09_status_to_hourly.py archive --start 2026-09-21 --end 2026-10-31 --archive /path/to/status
  python data_pipeline/09_status_to_hourly.py archive --since-days 45        # the newest 45 days in the export
  python data_pipeline/09_status_to_hourly.py compact --before 2026-12-07
"""
import argparse
import gzip
import io
import json
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from pyarrow import fs as pafs

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402
import demand  # noqa: E402



def station_names():
    config.require("reference/station_info.parquet", step="09_status_to_hourly (run 00_get_station_info.py first)")
    fsys, inner = config.filesystem(config.path("reference", "station_info.parquet"))
    info = pq.read_table(inner, filesystem=fsys, columns=["station_id", "short_name"]).to_pandas()
    return info.dropna().drop_duplicates("station_id").set_index("station_id")["short_name"].astype(str)


def to_proxy_rows(hourly, names):
    """Map station ids to trip-file ids and sum stations that share one."""
    h = hourly.assign(station=hourly["station_id"].map(names))
    lost = h.loc[h["station"].isna(), "station_id"].nunique()
    if lost:
        print(f"{lost} stations have no trip-file id in reference/station_info.parquet and are left out")
    h = h.dropna(subset=["station"])
    h = h.groupby(["station", "hour_utc"], as_index=False).agg(bikes_taken=("bikes_taken", "sum"),
                                                               n_intervals=("n_intervals", "sum"))
    h["bikes_taken"] = h["bikes_taken"].astype(np.float32)
    h["n_intervals"] = h["n_intervals"].astype(np.int16)
    return h


def save_hours(rows):
    """Write rows into the UTC-date files. The hours in rows replace the same hours already in a file."""
    for day, part in rows.groupby(rows["hour_utc"].dt.date):
        out = config.path("demand", "proxy_hourly", f"date={day}.parquet")
        if config.exists(out):
            old = pd.read_parquet(io.BytesIO(config.read_bytes(out)))
            part = pd.concat([old[~old["hour_utc"].isin(part["hour_utc"].unique())], part], ignore_index=True)
        buf = io.BytesIO()
        part.sort_values(["hour_utc", "station"]).to_parquet(buf, index=False)
        config.write_bytes(out, buf.getvalue())


def list_files(fsys, folder):
    infos = fsys.get_file_info(pafs.FileSelector(folder, allow_not_found=True))
    return sorted(i.path for i in infos if i.type == pafs.FileType.File and i.path.endswith(".parquet"))


COMPACTED = "compacted"


def read_live(start, end):
    """Live snapshots with start <= fetched_at < end (UTC), from the small files or a day's compacted file."""
    fsys, base = config.filesystem(config.path("status", "live"))
    parts = []
    for day in sorted({start.date(), (end - timedelta(seconds=1)).date()}):
        for f in list_files(fsys, f"{base}/date={day}"):
            if Path(f).stem == COMPACTED:
                d = pq.read_table(f, filesystem=fsys).to_pandas()
                parts.append(d[(d["fetched_at"] >= start) & (d["fetched_at"] < end)])
                continue
            t = datetime.strptime(f"{day} {Path(f).stem}", "%Y-%m-%d %H%M%S")
            if start <= t < end:
                parts.append(pq.read_table(f, filesystem=fsys).to_pandas())
    parts = [p for p in parts if len(p)]
    return pd.concat(parts, ignore_index=True) if parts else None


STAMP = re.compile(r"status_(\d{8}T\d{6})Z\.json\.gz")


def read_archive(start, end):
    """Snapshots with start <= time < end (UTC) from the course workspace's archive, or None if there are none.

    The files are STATUS_RAW/year=YYYY/month=MM/day=DD/status_<UTC time>Z.json.gz, with the stations under
    payload.data.stations and is_installed and is_renting as 0 and 1. The time comes from the file name."""
    fsys, base = config.course_filesystem(config.STATUS_RAW)
    parts = []
    for day in sorted({start.date(), (end - timedelta(seconds=1)).date()}):
        for folder in (f"{base}/year={day:%Y}/month={day:%m}/day={day:%d}", f"{base}/year={day.year}/month={day.month}/day={day.day}"):
            infos = fsys.get_file_info(pafs.FileSelector(folder, allow_not_found=True))
            if infos:
                break                          # the archive pads the numbers; the second form is only a fallback
        for i in infos:
            m = STAMP.match(i.base_name)
            if not m:
                continue
            t = datetime.strptime(m.group(1), "%Y%m%dT%H%M%S")
            if not start <= t < end:
                continue
            try:
                with fsys.open_input_stream(i.path, compression=None) as fh:     # raw bytes, we unzip below
                    stations = json.loads(gzip.decompress(fh.read()))["payload"]["data"]["stations"]
                d = pd.DataFrame(stations)[["station_id", "num_bikes_available", "is_installed", "is_renting"]]
            except Exception as e:             # one unreadable file should not lose the hour
                print(f"skipped {i.base_name}: {e}")
                continue
            d["station_id"] = d["station_id"].astype(str)
            d["is_installed"] = d["is_installed"].astype(bool)
            d["is_renting"] = d["is_renting"].astype(bool)
            d["fetched_at"] = pd.Timestamp(t)
            parts.append(d)
    return pd.concat(parts, ignore_index=True) if parts else None


def compact_day(day):
    """Merge one UTC day's snapshot files into compacted.parquet. Returns how many small files were removed."""
    fsys, base = config.filesystem(config.path("status", "live"))
    folder = f"{base}/date={day}"
    files = list_files(fsys, folder)
    small = [f for f in files if Path(f).stem != COMPACTED]
    if not small:
        return 0
    parts = [pq.read_table(f, filesystem=fsys).to_pandas() for f in files]
    merged = pd.concat(parts, ignore_index=True).drop_duplicates(["station_id", "fetched_at"])
    merged = merged.sort_values(["fetched_at", "station_id"]).reset_index(drop=True)
    target = f"{folder}/{COMPACTED}.parquet"
    buf = io.BytesIO()
    merged.to_parquet(buf, index=False)
    config.write_bytes(config.path("status", "live", f"date={day}", f"{COMPACTED}.parquet"), buf.getvalue())
    # read it back and compare with what was merged before anything is deleted
    back = pq.read_table(target, filesystem=fsys).to_pandas()
    same = (len(back) == len(merged) and back["fetched_at"].nunique() == merged["fetched_at"].nunique()
            and back["num_bikes_available"].sum() == merged["num_bikes_available"].sum())
    if not same:
        print(f"{day}: merged file did not check out, keeping the small files")
        fsys.delete_file(target)
        return 0
    for f in small:
        fsys.delete_file(f)
    print(f"{day}: {len(small)} files -> {COMPACTED}.parquet ({len(merged):,} rows)")
    return len(small)


def run_compact(before):
    """Compact every UTC day before `before` (a date)."""
    fsys, base = config.filesystem(config.path("status", "live"))
    infos = fsys.get_file_info(pafs.FileSelector(base, allow_not_found=True))
    days = sorted(i.base_name[len("date="):] for i in infos
                  if i.type == pafs.FileType.Directory and i.base_name.startswith("date="))
    n = sum(compact_day(d) for d in days if pd.Timestamp(d).date() < before)
    if n:
        print(f"{n} small files compacted")


def run_live(a):
    if a.hour:
        hour = pd.Timestamp(a.hour).floor("h")
    else:
        hour = pd.Timestamp(datetime.now(timezone.utc).replace(tzinfo=None)).floor("h") - pd.Timedelta(hours=1)
    if hour + pd.Timedelta(hours=1) > pd.Timestamp(datetime.now(timezone.utc).replace(tzinfo=None)) and not a.allow_open:
        raise SystemExit(f"hour {hour} is not over yet; wait or pass --allow-open for a test")
    raw = read_archive((hour - pd.Timedelta(minutes=demand.MAX_GAP_MIN)).to_pydatetime(),
                       (hour + pd.Timedelta(hours=1)).to_pydatetime())
    if raw is None:
        raise SystemExit(f"no snapshots found around {hour} in {config.STATUS_RAW}; check STATUS_RAW and that the "
                         f"job can read that volume")
    snaps = demand.prepare(raw)
    n_in_hour = snaps.loc[(snaps["fetched_at"] >= hour) & (snaps["fetched_at"] < hour + pd.Timedelta(hours=1)),
                          "fetched_at"].nunique()
    hourly, _ = demand.hourly_taken(snaps)
    rows = to_proxy_rows(hourly[hourly["hour_utc"] == hour], station_names())
    save_hours(rows)
    warn = "  (expected 12; missed polls lose counts)" if n_in_hour < 12 else ""
    print(f"{hour}: {n_in_hour} snapshots{warn}, {len(rows)} stations, {rows['bikes_taken'].sum():.0f} bikes taken, "
          f"mean intervals per station {rows['n_intervals'].mean():.1f}")
    try:
        run_compact(datetime.now(timezone.utc).date() - timedelta(days=2))
    except Exception as e:  # tidying up must not fail the hourly count
        print(f"compaction skipped: {e}")


def run_archive(a):
    src = a.archive or config.COURSE_STATUS_EXPORT
    fsys, base = config.course_filesystem(src)
    names = station_names()
    if a.since_days:
        infos = fsys.get_file_info(pafs.FileSelector(base, allow_not_found=True))
        have = sorted(i.base_name[len("nyc_date="):] for i in infos if i.base_name.startswith("nyc_date="))
        if not have:
            raise SystemExit(f"no nyc_date=... folders in {src}")
        a.start, a.end = have[-a.since_days:][0], have[-1]
        print(f"newest {a.since_days} days in the export: {a.start} to {a.end}")
    elif not (a.start and a.end):
        raise SystemExit("give --start and --end, or --since-days")
    prev, out = None, []
    for day in pd.date_range(a.start, a.end, freq="D"):
        files = list_files(fsys, f"{base}/nyc_date={day.date()}")
        if not files:
            print(f"{day.date()}: no files")
            continue
        raw = pd.concat([pq.read_table(f, filesystem=fsys, columns=demand.SNAPSHOT_COLS).to_pandas() for f in files],
                        ignore_index=True)
        hourly, prev = demand.hourly_taken(demand.prepare(raw), prev)
        out.append(hourly)
        print(f"{day.date()}: {len(raw):,} rows", flush=True)
    if not out:
        raise SystemExit("no days found")
    allh = pd.concat(out, ignore_index=True).groupby(["station_id", "hour_utc"], as_index=False).sum()
    rows = to_proxy_rows(allh, names)
    save_hours(rows)
    print(f"{len(rows):,} station-hours, {rows['station'].nunique()} stations, {rows['hour_utc'].min()} to "
          f"{rows['hour_utc'].max()}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="mode", required=True)
    lv = sub.add_parser("live")
    lv.add_argument("--hour", help="UTC hour to process, e.g. 2026-12-09T14 (default: the last finished hour)")
    lv.add_argument("--allow-open", action="store_true", help="allow an hour that is not over yet (tests only)")
    ar = sub.add_parser("archive")
    ar.add_argument("--start", help="first NYC date, YYYY-MM-DD")
    ar.add_argument("--end", help="last NYC date, YYYY-MM-DD")
    ar.add_argument("--since-days", type=int, help="instead of --start and --end: the newest N days in the export")
    ar.add_argument("--archive", help="folder with nyc_date=... partitions (default: config.COURSE_STATUS_EXPORT, the course export on S3)")
    cp = sub.add_parser("compact")
    cp.add_argument("--before", help="compact UTC days before this date (default: two days ago)")
    a = ap.parse_args()
    if a.mode == "live":
        run_live(a)
    elif a.mode == "archive":
        run_archive(a)
    else:
        run_compact(pd.Timestamp(a.before).date() if a.before else datetime.now(timezone.utc).date() - timedelta(days=2))


if __name__ == "__main__":
    main()
