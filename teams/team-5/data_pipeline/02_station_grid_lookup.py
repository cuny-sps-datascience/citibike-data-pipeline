"""Find the nearest QPE grid cell for each station in reference/station_info.parquet and write
reference/station_grid_lookup.csv."""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402


def main():
    st = pd.read_parquet(config.path("reference", "station_info.parquet"),
                         columns=["station_id", "short_name", "lat", "lon", "fetched_at"])
    st = st.sort_values("fetched_at").drop_duplicates("station_id", keep="last").dropna(subset=["lat", "lon"])
    st = st[(st.lat.between(40, 41.5)) & (st.lon.between(-75, -73))]
    cells = pd.read_csv(config.GRID_CELLS)
    k = [1, np.cos(np.radians(40.7))]
    d, i = cKDTree(cells[["lat", "lon"]].values * k).query(st[["lat", "lon"]].values * k)
    st["grid_id"] = cells.grid_id.values[i]
    st["dist_deg"] = d
    out = config.local_path("reference", "station_grid_lookup.csv")
    out.parent.mkdir(parents=True, exist_ok=True)
    st[["station_id", "short_name", "grid_id", "dist_deg"]].to_csv(out, index=False)
    print(len(st), "stations; max distance (deg)", round(float(d.max()), 4), "; cells used", st.grid_id.nunique())


if __name__ == "__main__":
    main()
