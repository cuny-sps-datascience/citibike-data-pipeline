"""Copy the course station metadata (s3://cuny-sps-citibike-archive/exports/station_info.parquet) to
DATA_ROOT/reference/station_info.parquet.

  python data_pipeline/00_get_station_info.py
"""
import sys
from pathlib import Path

from pyarrow import fs as pafs

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402

SOURCE = "cuny-sps-citibike-archive/exports/station_info.parquet"


def main():
    s3 = pafs.S3FileSystem(anonymous=True, region="us-west-2")
    with s3.open_input_stream(SOURCE) as f:
        data = f.read()
    out = config.path("reference", "station_info.parquet")
    config.write_bytes(out, data)
    print(f"{len(data) / 1e6:.1f} MB -> {out}")


if __name__ == "__main__":
    main()
