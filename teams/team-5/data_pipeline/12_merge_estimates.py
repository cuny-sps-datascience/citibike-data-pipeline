"""Make the hourly demand file that the weekly training reads: true counts first, estimates after.

The trip files come once a month, so the newest weeks have no true counts yet. This script copies
trips/trips_hourly.parquet and adds, for every hour after the last trip count, the estimated starts from
demand/estimated_starts_hourly/. Estimated rows have starts_is_est = 1 and no ends. The next time a month of trip
files is added (04_build_trips.py), running this script again drops the estimates for that month and uses the
true counts.

Output:
  trips/trips_with_estimates.parquet   same columns as the trips file plus starts_is_est; starts and ends are float
  trips/series_bounds.json             series_end, forecast_end, trips_end and rebuild_from (the first month whose
                                       issue-table part was built from estimates and has to be built again)

The builds read this file when TRIPS_FILE=trips/trips_with_estimates.parquet (the weekly job sets it). config.py
takes SERIES_END and FORECAST_END from series_bounds.json when the environment does not set them.

  python data_pipeline/12_merge_estimates.py
"""
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402
import demand  # noqa: E402

TZ = "America/New_York"
SRC = ("trips", "trips_hourly.parquet")
OUT = ("trips", "trips_with_estimates.parquet")
NO_ENDS = ["ends", "starts_member", "starts_casual", "starts_classic", "starts_electric"]


def estimate_table(est, schema):
    """Arrow table in the trips schema (plus the flag) for the estimate rows."""
    n = len(est)
    cols = {"station": pa.array(est["station"].astype(str).values, pa.large_string()),
            "hour_utc": pa.array(est["hour_utc"].values.astype("datetime64[us]")),
            "starts": pa.array(est["est_starts"].values.astype(np.float32))}
    for c in NO_ENDS:
        cols[c] = pa.nulls(n, pa.float32() if c in ("ends", "starts") else pa.int32())
    loc = est["hour_utc"].dt.tz_localize("UTC").dt.tz_convert(TZ).dt.tz_localize(None)
    cols["hour_local"] = pa.array(loc.values.astype("datetime64[us]"))
    cols["starts_is_est"] = pa.array(np.ones(n, np.int8))
    # the trips file can hold string or large_string and ns or us times depending on the pandas that wrote it
    return pa.table({f.name: cols[f.name] for f in schema}).cast(schema)


def main():
    config.require("trips/trips_hourly.parquet", step="12_merge_estimates")
    src = config.local_path(*SRC)       # a local folder or a /Volumes path, like the other build steps
    pf = pq.ParquetFile(src)
    last = demand.trips_last_hour(str(src))
    est = demand.read_estimates(last.normalize(), pd.Timestamp.now("UTC").tz_localize(None).normalize()
                                + pd.Timedelta(days=1))
    est = est[est["hour_utc"] > last].dropna(subset=["est_starts"])
    est = est.groupby(["station", "hour_utc"], as_index=False)["est_starts"].sum()
    print(f"trips end at {last}; {len(est):,} estimate rows after that"
          + (f" ({est['hour_utc'].min()} to {est['hour_utc'].max()})" if len(est) else ""), flush=True)

    schema = pf.schema_arrow
    for name in ("starts", "ends"):
        schema = schema.set(schema.get_field_index(name), pa.field(name, pa.float32()))
    schema = schema.append(pa.field("starts_is_est", pa.int8()))
    out_path = config.local_path(*OUT)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    writer = pq.ParquetWriter(out_path, schema.remove_metadata(), compression="zstd")
    rows = 0
    for g in range(pf.num_row_groups):
        t = pf.read_row_group(g)
        for name in ("starts", "ends"):
            i = t.schema.get_field_index(name)
            t = t.set_column(i, name, pc.cast(t[name], pa.float32()))
        t = t.append_column("starts_is_est", pa.array(np.zeros(t.num_rows, np.int8)))
        writer.write_table(t.select([f.name for f in schema]))
        rows += t.num_rows
    if len(est):
        writer.write_table(estimate_table(est, schema))
        rows += len(est)
    writer.close()

    end = est["hour_utc"].max() if len(est) else last
    # the issue-table months built last time from estimates have to be built again, even when the trip files
    # have caught up with them, so the rebuild starts after the previous trips_end
    prev = pd.Timestamp(config.BOUNDS["trips_end"]) if "trips_end" in config.BOUNDS else last
    first_est = min(prev, last) + pd.Timedelta(hours=1)
    rebuild_from = first_est.tz_localize("UTC").tz_convert(TZ).strftime("%Y-%m")
    pending = config.BOUNDS.get("rebuild_from")
    if pending and pending < rebuild_from:
        # 07_build_issue_tables.py has not finished the rebuild that was already due (it moves this value on when it
        # does), so an earlier month stays marked until it has been rebuilt
        rebuild_from = pending
    bounds = {"series_end": end.strftime("%Y-%m-%d %H:%M"),
              "forecast_end": (end + pd.Timedelta(days=1)).strftime("%Y-%m-%d %H:%M"),
              "trips_end": last.strftime("%Y-%m-%d %H:%M"),
              "rebuild_from": rebuild_from}
    config.write_bytes(config.path("trips", "series_bounds.json"), json.dumps(bounds, indent=1).encode())
    print(f"{rows:,} rows -> {out_path}\n{bounds}")


if __name__ == "__main__":
    main()
