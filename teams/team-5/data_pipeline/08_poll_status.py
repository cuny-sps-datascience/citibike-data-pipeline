"""Save the current Citi Bike station status (bikes available at every station) as one parquet file.

The public feed only shows the latest snapshot and keeps no history, so the 5-minute history has to be collected
by calling this every 5 minutes. Each call writes DATA_ROOT/status/live/date=YYYY-MM-DD/HHMMSS.parquet (UTC time of
the call). 09_status_to_hourly.py turns these files into hourly counts.

  python data_pipeline/08_poll_status.py                        # one snapshot
  python data_pipeline/08_poll_status.py --count 12 --every 300 # one hour of snapshots from a single run
"""
import argparse
import io
import json
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402

FEED = "https://gbfs.citibikenyc.com/gbfs/en/station_status.json"
COLS = ["station_id", "num_bikes_available", "num_ebikes_available", "is_installed", "is_renting", "last_reported"]


def fetch(retries=2):
    last = None
    for k in range(retries + 1):
        try:
            req = urllib.request.Request(FEED, headers={"User-Agent": "citibike-weather-demand"})
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read())
        except Exception as e:  # network errors, bad json
            last = e
            time.sleep(3)
    raise SystemExit(f"could not fetch {FEED}: {last}")


def poll_once():
    now = datetime.now(timezone.utc).replace(microsecond=0, tzinfo=None)
    stations = fetch()["data"]["stations"]
    df = pd.DataFrame(stations).reindex(columns=COLS)
    for c in ("is_installed", "is_renting"):
        df[c] = df[c].fillna(0).astype(int).astype(bool)
    df["fetched_at"] = pd.Timestamp(now)
    df = df[["station_id", "fetched_at"] + COLS[1:]]
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    out = config.path("status", "live", f"date={now:%Y-%m-%d}", f"{now:%H%M%S}.parquet")
    config.write_bytes(out, buf.getvalue())
    print(f"{now} {len(df)} stations -> {out}", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--count", type=int, default=1, help="number of snapshots")
    ap.add_argument("--every", type=int, default=300, help="seconds between snapshots when count > 1")
    a = ap.parse_args()
    for k in range(a.count):
        t0 = time.time()
        poll_once()
        if k < a.count - 1:
            time.sleep(max(0, a.every - (time.time() - t0)))


if __name__ == "__main__":
    main()
