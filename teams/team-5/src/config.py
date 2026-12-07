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

DATA_ROOT = os.environ.get("DATA_ROOT", str(REPO_ROOT / "data")).rstrip("/")
GRID_CELLS = os.environ.get("GRID_CELLS", str(REPO_ROOT / "data_pipeline" / "qpe_grid_cells.csv"))

# Series bounds in UTC for the feature and issue-table builds. Move SERIES_END forward when new data arrive.
SERIES_START = os.environ.get("SERIES_START", "2024-01-01 00:00")
SERIES_END = os.environ.get("SERIES_END", "2026-11-01 03:00")
FORECAST_END = os.environ.get("FORECAST_END", "2026-12-06 00:00")
NUM_THREADS = int(os.environ.get("NUM_THREADS", "4"))


def is_remote(p: str) -> bool:
    return "://" in str(p)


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
