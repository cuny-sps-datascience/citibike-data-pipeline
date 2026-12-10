"""Download hourly RTMA 2 m temperature (and optionally dew point) for the grid cells from the public NOAA
bucket and write weather/temperature_hourly.parquet.

Day files are cached in cache/rtma/days/ and skipped if present. --assemble only rebuilds the parquet.
In the hourly job use --refresh-days 2 so today and yesterday are fetched again.
"""
import argparse
import os
import sys
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402

BASE = "https://noaa-rtma-pds.s3.amazonaws.com"
CELLS = Path(config.GRID_CELLS)
GRID_CACHE = config.local_path("cache", "rtma", "grid_index.npz")
DAYS = config.local_path("cache", "rtma", "days")
OUT = config.local_path("weather", "temperature_hourly.parquet")
FIELDS = {"temp": ("TMP", "t2m"), "dew": ("DPT", "d2m")}


def parse_args():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", default="2024-01-01", help="first day, UTC (YYYY-MM-DD)")
    ap.add_argument("--end", help="last day, UTC; default: today")
    ap.add_argument("--vars", default="temp", help="temp, dew or temp,dew")
    ap.add_argument("--workers", type=int, default=2, help="processes")
    ap.add_argument("--assemble", action="store_true", help="only build the parquet from the daily files")
    ap.add_argument("--refresh-days", type=int, default=0, help="rebuild the last N day files (hourly runs: 2)")
    ap.add_argument("--dry-run", action="store_true")
    return ap.parse_args()


def url_for(t):
    return f"{BASE}/rtma2p5.{t:%Y%m%d}/rtma2p5.t{t:%H}z.2dvaranl_ndfd.grb2_wexp"


def get(url, rng=None, tries=5):
    """Return bytes, or None if the file is not there."""
    for i in range(tries):
        req = urllib.request.Request(url, headers={"Range": f"bytes={rng}"} if rng else {})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                return None
            err = e
        except Exception as e:
            err = e
        time.sleep(2 ** i)
    raise RuntimeError(f"{url}: {err}")


def message_ranges(t, names):
    """Byte ranges of the wanted 2 m fields from the .idx file, or None if the hour is missing."""
    idx = get(url_for(t) + ".idx")
    if idx is None:
        return None
    lines = [l.split(":") for l in idx.decode().splitlines() if l]
    out = {}
    for k, l in enumerate(lines):
        if l[3] in names and l[4].startswith("2 m above"):
            end = int(lines[k + 1][1]) - 1 if k + 1 < len(lines) else ""
            out[l[3]] = f"{l[1]}-{end}"
    return out


def read_grib(blob, short):
    import xarray as xr
    with tempfile.NamedTemporaryFile(suffix=".grb2", delete=False) as f:
        f.write(blob)
        path = f.name
    try:
        ds = xr.open_dataset(path, engine="cfgrib", backend_kwargs={"indexpath": ""})
        a = ds[short].values.astype("float32")
        lat, lon = ds.latitude.values, ds.longitude.values
        ds.close()
    finally:
        os.unlink(path)
    return a, lat, lon


def load_cells():
    rows = [l.split(",") for l in CELLS.read_text().splitlines()[1:] if l.strip()]
    return [r[0] for r in rows], np.array([float(r[1]) for r in rows]), np.array([float(r[2]) for r in rows])


def build_grid_index(t):
    from scipy.spatial import cKDTree
    blob = get(url_for(t), rng=message_ranges(t, {"TMP"})["TMP"])
    _, lat, lon = read_grib(blob, "t2m")
    lon = np.where(lon > 180, lon - 360, lon)
    names, clat, clon = load_cells()
    r = 6371.0
    def xyz(la, lo):
        la, lo = np.radians(la), np.radians(lo)
        return np.c_[r * np.cos(la) * np.cos(lo), r * np.cos(la) * np.sin(lo), r * np.sin(la)]
    d, i = cKDTree(xyz(lat.ravel(), lon.ravel())).query(xyz(clat, clon))
    config.save_npz(GRID_CACHE, flat=i, dist_km=d, glat=lat.ravel()[i], glon=lon.ravel()[i])
    return i


def do_day(args):
    day, vars_, flat = args
    path = DAYS / f"{day:%Y%m%d}.npz"
    if path.exists():
        return day, 0, 0
    res = {v: np.full((24, len(flat)), np.nan, dtype="float32") for v in vars_}
    miss = 0
    for h in range(24):
        t = day + timedelta(hours=h)
        rng = message_ranges(t, {FIELDS[v][0] for v in vars_})
        if not rng:
            miss += 1
            continue
        for v in vars_:
            name, short = FIELDS[v]
            if name not in rng:
                continue
            blob = get(url_for(t), rng=rng[name])
            if blob is None:
                continue
            a, _, _ = read_grib(blob, short)
            res[v][h] = a.ravel()[flat] - 273.15
    config.save_npz(path, **res)
    return day, miss, 24


def assemble(first, last, vars_):
    import pandas as pd
    names = load_cells()[0]
    frames = []
    day = first
    while day <= last:
        p = DAYS / f"{day:%Y%m%d}.npz"
        if p.exists():
            z = np.load(p)
            ts = pd.date_range(day, periods=24, freq="h")
            temp = z["temp"] if "temp" in z else np.full((24, len(names)), np.nan, "float32")
            dew = z["dew"] if "dew" in z else np.full((24, len(names)), np.nan, "float32")
            frames.append(pd.DataFrame({
                "timestamp": np.repeat(ts.values, len(names)),
                "grid_id": np.tile(names, 24),
                "temp_c": temp.ravel(), "dewpoint_c": dew.ravel()}))
        day += timedelta(days=1)
    df = pd.concat(frames, ignore_index=True)
    df["grid_id"] = df["grid_id"].astype("category")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT.with_name(OUT.name + ".tmp")      # renamed when complete, so a reader never sees half a file
    df.to_parquet(tmp, index=False)
    os.replace(tmp, OUT)
    print(f"wrote {OUT} rows={len(df)}")


def main():
    a = parse_args()
    if a.refresh_days:
        config.require("weather/temperature_hourly.parquet", step="05_update_rtma (hourly refresh)")
    vars_ = a.vars.split(",")
    first = datetime.strptime(a.start, "%Y-%m-%d")
    last = datetime.strptime(a.end, "%Y-%m-%d") if a.end else datetime.now(timezone.utc).replace(tzinfo=None, hour=0, minute=0, second=0, microsecond=0)
    days = [first + timedelta(days=k) for k in range((last - first).days + 1)]
    DAYS.mkdir(parents=True, exist_ok=True)
    for d in days[-a.refresh_days:] if a.refresh_days else []:
        (DAYS / f"{d:%Y%m%d}.npz").unlink(missing_ok=True)
    todo = [d for d in days if not (DAYS / f"{d:%Y%m%d}.npz").exists()]
    print(f"{len(days)} days, {len(todo)} to fetch, vars={vars_}")
    if a.refresh_days and len(todo) > a.refresh_days + 14:
        raise SystemExit(f"{len(todo)} day files are missing from {DAYS}; an hourly refresh should only need the last few. "
                         f"Copy the cache folder into DATA_ROOT, or run this script without --refresh-days to fetch the history.")
    if a.dry_run:
        print("dry run: would fetch", todo[:1], "...", todo[-1:])
        return
    if a.assemble:
        assemble(first, last, vars_)
        return
    GRID_CACHE.parent.mkdir(parents=True, exist_ok=True)
    if GRID_CACHE.exists():
        flat = np.load(GRID_CACHE)["flat"]
    else:
        flat = build_grid_index(datetime(2024, 1, 1))
    done = 0
    with ProcessPoolExecutor(a.workers) as ex:
        for day, miss, n in ex.map(do_day, [(d, vars_, flat) for d in todo]):
            done += 1
            if done % 10 == 0 or miss:
                print(f"{datetime.now():%H:%M:%S} {day:%Y-%m-%d} done {done}/{len(todo)} missing_hours={miss}", flush=True)
    assemble(first, last, vars_)


if __name__ == "__main__":
    sys.exit(main())
