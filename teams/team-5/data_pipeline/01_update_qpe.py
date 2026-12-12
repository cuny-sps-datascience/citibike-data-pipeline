"""Append new hourly rainfall to DATA_ROOT/raw/rainfall.csv from the public NOAA MRMS bucket
(MultiSensor QPE 1-hour Pass 2). --source iastate uses the Iowa State archive instead.

One row per UTC hour and one column per grid cell in qpe_grid_cells.csv, in inches per hour, at the nearest MRMS
grid point. Pass 2 comes out about an hour after the hour ends, so the newest hour is picked up on the next run.

  python data_pipeline/01_update_qpe.py                       # every hour after the last row
  python data_pipeline/01_update_qpe.py --start 2024-01-01    # start a new file
  python data_pipeline/01_update_qpe.py --fill-gaps --dry-run
"""
import argparse
import gzip
import os
import sys
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402

PRODUCT = "MultiSensor_QPE_01H_Pass2"
SOURCES = {
    "noaa": "https://noaa-mrms-pds.s3.amazonaws.com/CONUS/{p}_00.00/{t:%Y%m%d}/MRMS_{p}_00.00_{t:%Y%m%d-%H%M%S}.grib2.gz",
    "iastate": "https://mtarchive.geol.iastate.edu/{t:%Y/%m/%d}/mrms/ncep/{p}/{p}_00.00_{t:%Y%m%d-%H%M%S}.grib2.gz",
}
ROW_FMT = "%Y-%m-%d %H:%M"


def parse_args():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=list(SOURCES), default="noaa")
    ap.add_argument("--csv", default=None, help="default: DATA_ROOT/raw/rainfall.csv")
    ap.add_argument("--start", help="first hour, UTC (YYYY-MM-DD or YYYY-MM-DDTHH); default: after the last row")
    ap.add_argument("--end", help="last hour, UTC; default: the current hour")
    ap.add_argument("--fill-gaps", action="store_true", help="also fetch hours missing inside the file")
    ap.add_argument("--cells", default=config.GRID_CELLS, help="grid_id,lat,lon list")
    ap.add_argument("--workers", type=int, default=6, help="download threads")
    ap.add_argument("--dry-run", action="store_true")
    return ap.parse_args()


def parse_hour(text):
    for fmt in ("%Y-%m-%dT%H", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            pass
    sys.exit(f"cannot read date {text!r}")


def read_table(path):
    if not path.exists():
        return None, {}
    with open(path) as f:
        header = f.readline().rstrip("\r\n")
        rows = {}
        for line in f:
            line = line.rstrip("\r\n")
            if line:
                rows[line.split(",", 1)[0]] = line
    return header, rows


def write_rows(path, header, rows, new):
    if rows and path.exists() and min(new) > max(rows):
        try:
            with open(path, "a") as f:
                f.write("\n".join(new[k] for k in sorted(new)) + "\n")
            return
        except OSError:
            pass      # Unity Catalog volumes do not allow appends; rewrite the file below instead
    merged = {**rows, **new}
    tmp = path.with_suffix(".csv.tmp")
    tmp.write_text(header + "\n" + "\n".join(merged[k] for k in sorted(merged)) + "\n")
    os.replace(tmp, path)


def hours(start, end):
    t = start
    while t <= end:
        yield t
        t += timedelta(hours=1)


def update(a, csv_path, header, rows):
    import numpy as np
    import xarray as xr

    cells = [(r[0], float(r[1]), float(r[2]))
             for r in (line.split(",") for line in Path(a.cells).read_text().splitlines()[1:] if line.strip())]
    names = [c[0] for c in cells]
    if header is None:
        header = "datetime_utc," + ",".join(names)
    elif header.split(",")[1:] != names:
        sys.exit("the columns of the rainfall file do not match the grid cell list")

    have = {datetime.strptime(k, ROW_FMT) for k in rows}
    end = parse_hour(a.end) if a.end else \
        datetime.now(timezone.utc).replace(tzinfo=None, minute=0, second=0, microsecond=0)
    if a.start:
        start = parse_hour(a.start)
    elif have:
        start = max(have) + timedelta(hours=1)
    else:
        sys.exit("no rainfall file yet, give --start (for example --start 2024-01-01)")
    wanted = set(hours(start, end))
    if a.fill_gaps and have:
        wanted |= set(hours(min(have), max(have)))
    todo = sorted(wanted - have)
    print(f"{len(have):,} hours in {csv_path}, {len(todo)} to fetch from {a.source}")
    if a.dry_run or not todo:
        return

    def fetch(ts):
        url = SOURCES[a.source].format(p=PRODUCT, t=ts)
        for attempt in range(3):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "qpe-update/1.0"})
                with urllib.request.urlopen(req, timeout=90) as r:
                    return gzip.decompress(r.read())
            except urllib.error.HTTPError as e:
                if e.code in (403, 404):
                    return None
            except (urllib.error.URLError, TimeoutError, OSError):
                pass
            time.sleep(2 * (attempt + 1))
        return None

    lat = xr.DataArray([c[1] for c in cells], dims="cell")
    lon = xr.DataArray([c[2] + 360 for c in cells], dims="cell")

    def decode(data):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "hour.grib2"
            p.write_bytes(data)
            ds = xr.open_dataset(p, engine="cfgrib", backend_kwargs={"indexpath": ""})
            mm = ds[next(iter(ds.data_vars))].sel(latitude=lat, longitude=lon, method="nearest").values.astype(float)
            ds.close()
        return mm

    new, missing = {}, []
    with ThreadPoolExecutor(max_workers=a.workers) as pool:
        for ts, data in zip(todo, pool.map(fetch, todo)):
            if data is None:
                missing.append(ts)
                continue
            try:
                mm = decode(data)
            except Exception as e:
                print(f"could not read {ts}: {e}")
                missing.append(ts)
                continue
            cells_txt = ["" if v < 0 or np.isnan(v) else f"{v / 25.4:.6f}" for v in mm]
            new[f"{ts:{ROW_FMT}}"] = f"{ts:{ROW_FMT}}," + ",".join(cells_txt)

    if new:
        write_rows(csv_path, header, rows, new)
        print(f"added {len(new)} hours ({min(new)} to {max(new)})")
    if missing:
        print(f"{len(missing)} hours not available yet or absent: "
              + ", ".join(f"{t:%Y-%m-%d %H}" for t in missing[:6]) + (" ..." if len(missing) > 6 else ""))


def main():
    a = parse_args()
    if not a.start and not a.csv:
        # an incremental run adds to the existing file; without it the run would start a new one
        config.require("raw/rainfall.csv", step="01_update_qpe (adding new hours; pass --start to build the file)")
    csv_path = Path(a.csv) if a.csv else config.local_path("raw", "rainfall.csv")
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    header, rows = read_table(csv_path)
    update(a, csv_path, header, rows)


if __name__ == "__main__":
    main()
