"""Convert raw/rainfall.csv (inches per hour, one column per cell) to long tables in mm:
qpe/qpe_hourly.parquet (timestamp, grid_id, precip_mm). With --stations it also writes
qpe/qpe_station_hourly.parquet (timestamp, station_id, grid_id, precip_mm), about 135 million rows and 11 GB of
memory; nothing in this package reads it, so the hourly job leaves it out.
"""
import argparse
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--since", default="2024-01-01")
    ap.add_argument("--stations", action="store_true", help="also write the station-level table")
    a = ap.parse_args()
    wide = pd.read_csv(config.local_path("raw", "rainfall.csv"), parse_dates=["datetime_utc"])
    wide = wide[wide["datetime_utc"] >= a.since].rename(columns={"datetime_utc": "timestamp"})
    wide = wide.sort_values("timestamp")
    cols = [c for c in wide.columns if c != "timestamp"]
    long = wide.melt(id_vars="timestamp", var_name="grid_id", value_name="inches")
    mm = (long["inches"] * 25.4).astype("float32")
    long["precip_mm"] = mm.where(mm >= 0)
    long = long.drop(columns="inches")
    if long.empty:
        raise SystemExit("rainfall.csv has no rows; run 01_update_qpe.py first, so the table is not replaced by an empty one")
    out = config.local_path("qpe")
    out.mkdir(parents=True, exist_ok=True)
    final = out / "qpe_hourly.parquet"
    if final.exists():
        import pyarrow.parquet as pq
        pf = pq.ParquetFile(final)
        col = pf.schema_arrow.names.index("timestamp")
        old_end = max(pd.Timestamp(pf.metadata.row_group(g).column(col).statistics.max) for g in range(pf.num_row_groups))
        if old_end > long.timestamp.max():
            raise SystemExit(f"rainfall.csv ends at {long.timestamp.max()} but the existing qpe_hourly.parquet runs to "
                             f"{old_end}; run 01_update_qpe.py first, so the table does not shrink")
    tmp = out / "qpe_hourly.parquet.tmp"      # renamed when complete, so a reader never sees half a file
    long.to_parquet(tmp, index=False)
    tmp.replace(final)
    print(f"qpe_hourly {len(long):,} rows {long.timestamp.min()} to {long.timestamp.max()}")

    if a.stations:
        look = pd.read_csv(config.local_path("reference", "station_grid_lookup.csv"), dtype={"station_id": str})
        look = look[look.grid_id.isin(cols)][["station_id", "grid_id"]]
        st = look.merge(long, on="grid_id")[["timestamp", "station_id", "grid_id", "precip_mm"]]
        st = st.sort_values(["station_id", "timestamp"])
        st.to_parquet(out / "qpe_station_hourly.parquet", index=False)
        print(f"qpe_station_hourly {len(st):,} rows for {look.station_id.nunique()} stations")

    hrs = pd.date_range(a.since, wide.timestamp.max(), freq="h")
    miss = hrs.difference(pd.DatetimeIndex(wide.timestamp))
    print(f"missing hours since {a.since}: {len(miss)}")
    if len(miss):
        print(pd.Series(miss.date).value_counts().sort_index().to_string())
    print("rows with every cell empty:", int(wide[cols].isna().all(axis=1).sum()))


if __name__ == "__main__":
    main()
