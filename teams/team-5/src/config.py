"""Paths and run settings from environment variables.

DATA_ROOT holds all data and models. It can be a local folder (default data/ in the repo), a Unity Catalog volume or
an S3 URI. The layout under it is listed in data_pipeline/README.md. Training and prediction work with any of
the three. The data pipeline and 01_build_features.py need a local folder or a /Volumes path.
"""
from __future__ import annotations

import os
import posixpath
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
VERSION = "team-weather-release-0.1.0"

# AWS credentials come from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (.env or a Databricks secret scope).
S3_BUCKET = os.environ.get("S3_BUCKET", "cuny-sps-citibike-archive")
S3_PREFIX = os.environ.get("S3_PREFIX", "contributions/team-5").strip("/")
S3_REGION = os.environ.get("AWS_REGION", os.environ.get("AWS_DEFAULT_REGION", "us-west-2"))
S3_URI = f"s3://{S3_BUCKET}/{S3_PREFIX}"
# DATA_ROOT is meant to be S3_URI (set it, for example, to an external volume over that prefix) and
# every key the code uses sits under it with the same relative path. The course's own files are outside
# DATA_ROOT: read-only, and read by their full S3 address with anonymous access.
COURSE_STATUS_EXPORT = os.environ.get("COURSE_STATUS_EXPORT", f"s3://{S3_BUCKET}/exports/station_status")
# The course workspace archives the station status feed itself. 09_status_to_hourly.py live reads the last finished
# hour from this folder, so our own poller (08_poll_status.py) is paused.
STATUS_RAW = os.environ.get("STATUS_RAW", "/Volumes/citibike_project/citibike/raw/station_status")
COURSE_STATION_INFO = os.environ.get("COURSE_STATION_INFO", f"s3://{S3_BUCKET}/exports/station_info.parquet")

DATA_ROOT = os.environ.get("DATA_ROOT", str(REPO_ROOT / "data")).rstrip("/")


def is_remote(p: str) -> bool:
    return "://" in str(p)


GRID_CELLS = os.environ.get("GRID_CELLS", str(REPO_ROOT / "data_pipeline" / "qpe_grid_cells.csv"))

# Series bounds in UTC for the feature and issue-table builds. 12_merge_estimates.py writes the bounds of the
# merged series to DATA_ROOT/trips/series_bounds.json, and they are used when the environment does not set them.
# Without that file the defaults below apply (the trips alone, ending 2026-10-31).
SERIES_START = os.environ.get("SERIES_START", "2024-01-01 00:00")


def _saved_bounds() -> dict:
    import json
    p = Path(DATA_ROOT, "trips", "series_bounds.json")
    try:
        return json.loads(p.read_text()) if not is_remote(DATA_ROOT) and p.exists() else {}
    except (OSError, ValueError):
        return {}


BOUNDS = _saved_bounds()
SERIES_END = os.environ.get("SERIES_END", BOUNDS.get("series_end", "2026-11-01 03:00"))
FORECAST_END = os.environ.get("FORECAST_END", BOUNDS.get("forecast_end", "2026-12-06 00:00"))
NUM_THREADS = int(os.environ.get("NUM_THREADS", "4"))
# Hourly demand series the feature and issue-table builds read. The weekly job points this at the file that also
# holds the estimated starts for the weeks the trip files do not cover yet (see 12_merge_estimates.py).
TRIPS_FILE = os.environ.get("TRIPS_FILE", "trips/trips_hourly.parquet")


def path(*parts: str) -> str:
    """Path under DATA_ROOT as a string, so it also works for S3 URIs."""
    if is_remote(DATA_ROOT):
        return posixpath.join(DATA_ROOT, *parts)
    return str(Path(DATA_ROOT, *parts))


def local_path(*parts: str) -> Path:
    """Path under DATA_ROOT as a Path. Fails if DATA_ROOT is an S3 URI."""
    if is_remote(DATA_ROOT):
        raise RuntimeError("this step needs DATA_ROOT to be a local folder or a /Volumes path, not " + DATA_ROOT)
    p = Path(DATA_ROOT, *parts)
    return p


def save_npz(path, compressed=False, **arrays):
    """np.savez to a path. The npz is built in memory and written in one pass, because Unity Catalog
    volumes do not allow the seeks np.savez makes when it writes straight to a file."""
    import io
    import numpy as np
    buf = io.BytesIO()
    (np.savez_compressed if compressed else np.savez)(buf, **arrays)
    Path(path).write_bytes(buf.getvalue())


def filesystem(p: str):
    """Return (pyarrow filesystem, path inside it) for a local path or a URI."""
    from pyarrow import fs as pafs
    if is_remote(p):
        if p.startswith("s3://"):
            return pafs.S3FileSystem(region=S3_REGION), p[len("s3://"):]
        return pafs.FileSystem.from_uri(p)
    return pafs.LocalFileSystem(), str(Path(p).resolve())


def makedirs(p: str) -> None:
    fs, inner = filesystem(p)
    fs.create_dir(inner, recursive=True)


def trips_path() -> str:
    """The hourly demand file the builds read (TRIPS_FILE under DATA_ROOT)."""
    return path(*TRIPS_FILE.split("/"))


def delete(p: str) -> None:
    fs, inner = filesystem(p)
    fs.delete_file(inner)


def list_files(folder: str, suffix: str = ".parquet") -> list:
    """Paths (as strings, in the form config.path gives) of the files directly inside folder."""
    from pyarrow import fs as pafs
    fs, inner = filesystem(folder)
    infos = fs.get_file_info(pafs.FileSelector(inner, allow_not_found=True))
    names = sorted(i.base_name for i in infos if i.type == pafs.FileType.File and i.base_name.endswith(suffix))
    return [folder.rstrip("/") + "/" + n for n in names]


def course_filesystem(uri: str):
    """(filesystem, path inside it) for one of the course's files. An s3:// address is read anonymously,
    anything else (a local copy for testing) as a normal path."""
    from pyarrow import fs as pafs
    if uri.startswith("s3://"):
        return pafs.S3FileSystem(anonymous=True, region=S3_REGION), uri[len("s3://"):]
    return pafs.LocalFileSystem(), str(Path(uri).resolve())


def require(*keys: str, step: str = "this step") -> None:
    """Stop with a clear message if files that already have to exist are not under DATA_ROOT. Keys are relative
    paths such as "reference/station_info.parquet". Without this a step would rebuild without telling you, or fail later in a
    confusing way when DATA_ROOT points at a new, empty place."""
    missing = [k for k in keys if not exists(path(*k.split("/")))]
    if missing:
        raise SystemExit(
            f"{step}: not found under DATA_ROOT ({DATA_ROOT}): {', '.join(missing)}\n"
            f"DATA_ROOT should be {S3_URI} (or a copy of it). If it points somewhere new and empty, copy the "
            f"existing files in first (see the Data section of README.md).")


def exists(p: str) -> bool:
    from pyarrow import fs as pafs
    fs, inner = filesystem(p)
    return fs.get_file_info(inner).type != pafs.FileType.NotFound


def read_bytes(p: str) -> bytes:
    fs, inner = filesystem(p)
    with fs.open_input_stream(inner) as f:
        return f.read()


def write_bytes(p: str, data: bytes) -> None:
    fs, inner = filesystem(p)
    parent = posixpath.dirname(inner) if is_remote(p) else str(Path(inner).parent)
    fs.create_dir(parent, recursive=True)
    with fs.open_output_stream(inner) as f:
        f.write(data)


def env_required(name: str) -> str:
    v = os.environ.get(name)
    if not v:
        raise SystemExit(f"environment variable {name} is not set (see .env.example)")
    return v
