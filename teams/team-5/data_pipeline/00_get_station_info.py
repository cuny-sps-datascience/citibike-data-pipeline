"""Copy the course station metadata (config.COURSE_STATION_INFO, by default
s3://cuny-sps-citibike-archive/exports/station_info.parquet) to DATA_ROOT/reference/station_info.parquet. The course
file is only read.

  python data_pipeline/00_get_station_info.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402

def main():
    fsys, inner = config.course_filesystem(config.COURSE_STATION_INFO)
    with fsys.open_input_stream(inner) as f:
        data = f.read()
    out = config.path("reference", "station_info.parquet")
    config.write_bytes(out, data)
    print(f"{len(data) / 1e6:.1f} MB -> {out}")


if __name__ == "__main__":
    main()
