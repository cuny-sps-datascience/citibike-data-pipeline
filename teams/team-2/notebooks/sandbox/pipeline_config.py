"""Run mode, workspace check and table locations for the Team 2 notebooks.

This works like the pipeline_config.py in the main folder. Notebooks run in "dev" mode by default and write to
workspace.team2_dev. If the run_mode widget is set to "production" they write to workspace.team2 instead.
workspace.citibike holds the course data and is only ever read, never written.

At the top of a notebook:

    import pipeline_config as cfg
    RUN_MODE = cfg.get_run_mode(dbutils)
    TARGET = cfg.output_config(RUN_MODE)
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

WORKSPACE_HOST = "https://dbc-ea9cccbd-698c.cloud.databricks.com"
WORKSPACE_ID = 7474656759723868

PRODUCTION = "production"
RUN_MODES = ("dev", PRODUCTION)
CATALOG = "workspace"
VOLUME = "raw"
PRODUCTION_SCHEMA = "team2"
DEV_SCHEMA = "team2_dev"
SOURCE_SCHEMA = "citibike"
DEFAULT_MAX_ROWS = 3_000_000

# Tables written by the numbered pipeline notebooks. Reading anything else through ``ProjectConfig.table`` is an error,
# which catches typos before a query is sent.
RAW_TABLES = frozenset({
    "bronze_trips",
    "bronze_trips_ingest_log",
    "bronze_station_status",
    "raw_station_info",
    "raw_mta_subway_stations",
    "raw_mta_subway_alerts_2026",
    "raw_mta_g_alerts_2012_2020",
    "raw_mta_g_delay_incidents_monthly",
    "raw_mta_g_station_hourly_ridership_2026",
    "raw_mta_live_alerts_snapshot",
    "raw_greenpoint_station_weather_lookup",
    "raw_greenpoint_weather_hourly_2026",
    "raw_greenpoint_weather_hourly_extended",
})
CLEAN_TABLES = frozenset({
    "silver_data_quality_checks",
    "trips",
    "trips_ingest_log",
    "trips_station_hourly",
    "station_status_hourly",
    "stations",
    "weather_hourly",
    "mta_g_stops",
    "g_service_closures_confirmed",
    "g_service_closures_confirmed_pre_august",
    "g_service_reduction_windows_inferred",
    "greenpoint_station_exposure",
    "model_station_sets",
    "mta_subway_shutdowns",
    "analysis_station_hour_panel",
    "analysis_station_hour_panel_extended",
    "baseline_accuracy_by_month",
    "shutdown_effect_screening",
    "data_quality_checks",
    "trip_hourly_model_stations",
    "greenpoint_station_g_stop_distances",
    "mta_g_service_events",
    "shutdown_events",
    "model_station_g_stop_distances",
    "status_proxy_check",
})
TABLES = RAW_TABLES | CLEAN_TABLES

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _check_identifier(kind: str, value: str) -> str:
    value = value.strip()
    if not _IDENTIFIER.match(value):
        raise ValueError(f"Invalid {kind} name {value!r}: use letters, digits and underscores only.")
    return value


@dataclass(frozen=True)
class ProjectConfig:
    catalog: str = CATALOG
    schema: str = DEV_SCHEMA
    volume: str = VOLUME

    def __post_init__(self):
        for kind in ("catalog", "schema", "volume"):
            object.__setattr__(self, kind, _check_identifier(kind, getattr(self, kind)))

    def table(self, name: str) -> str:
        """Fully qualified, quoted name of a project table, e.g. ```workspace`.`citibike`.`trips```."""
        if name not in TABLES:
            raise KeyError(f"Unknown table {name!r}. Known tables: {', '.join(sorted(TABLES))}")
        return f"`{self.catalog}`.`{self.schema}`.`{name}`"

    @property
    def volume_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/{self.volume}"

    @property
    def raw_data_dir(self) -> str:
        """Folder in the volume where the extraction notebooks store the raw files."""
        return f"{self.volume_root}/datasource"


SOURCE = ProjectConfig(schema=SOURCE_SCHEMA)


def get_run_mode(dbutils, default="dev"):
    """The run_mode widget, else the default. Rejects typos."""
    try:
        dbutils.widgets.dropdown("run_mode", default, list(RUN_MODES))
    except Exception:
        pass
    try:
        mode = dbutils.widgets.get("run_mode")
    except Exception:
        mode = default
    if mode not in RUN_MODES:
        raise ValueError(f"run_mode must be one of {RUN_MODES}, got {mode!r}")
    return mode


def output_config(mode) -> ProjectConfig:
    """Schema this run writes to: team2 in production, team2_dev otherwise."""
    return ProjectConfig(schema=PRODUCTION_SCHEMA if mode == PRODUCTION else DEV_SCHEMA)


def describe(**settings):
    """Print the settings at the top of a run."""
    width = max(len(name) for name in settings)
    for name, value in settings.items():
        print(f"{name:<{width}} = {value}")


def verify_workspace(client):
    """Stop if the notebook is connected to a different workspace than the one we expect."""
    host = client.config.host.rstrip("/")
    if host != WORKSPACE_HOST:
        raise ValueError(f"Wrong Databricks workspace host: {host}; expected {WORKSPACE_HOST}.")
    workspace_id = client.get_workspace_id()
    if workspace_id != WORKSPACE_ID:
        raise ValueError(f"Wrong Databricks workspace ID: {workspace_id}; expected {WORKSPACE_ID}.")
    print(f"Verified Databricks workspace: {host} (ID {workspace_id})")
    return client


def validate_output(output: ProjectConfig, source: ProjectConfig = SOURCE):
    """Stop if a notebook tries to write to the read-only schema."""
    if (output.catalog, output.schema) == (source.catalog, source.schema):
        raise ValueError(f"{output.catalog}.{output.schema} is read-only; use a Team 2 output schema.")


def trip_sources(*directories):
    """Discover nested trip CSVs; the first directory wins for overlapping months."""
    sources = {}
    for directory in map(Path, directories):
        if not directory.is_dir():
            raise FileNotFoundError(f"Raw data directory not found: {directory}")
        for folder in sorted(directory.iterdir()):
            match = re.fullmatch(r"(\d{4})(0[1-9]|1[0-2])-citibike-tripdata", folder.name)
            if not match or not folder.is_dir():
                continue
            month = f"{match[1]}-{match[2]}"
            if month in sources:
                continue
            files = sorted(folder.rglob("*.csv"))
            if not files:
                raise FileNotFoundError(f"No trip CSVs found in {folder}")
            sources[month] = (folder, len(files), sum(file.stat().st_size for file in files))
    return sources


def normalize_timestamps(frame: pd.DataFrame) -> pd.DataFrame:
    """Use nanosecond, time zone naive timestamps, as the analysis code expects (New York clock times)."""
    for column in frame.columns:
        if isinstance(frame[column].dtype, pd.DatetimeTZDtype):
            frame[column] = frame[column].dt.tz_localize(None)
        if pd.api.types.is_datetime64_any_dtype(frame[column].dtype):
            frame[column] = frame[column].astype("datetime64[ns]")
    return frame


def read_pandas(name, columns=None, where=None, *, spark, config, max_rows=DEFAULT_MAX_ROWS) -> pd.DataFrame:
    """pandas DataFrame for a project table; refuses results larger than ``max_rows`` rows."""
    frame = spark.table(config.table(name))
    if columns:
        frame = frame.select(*columns)
    if where:
        frame = frame.where(where)
    if max_rows is not None:
        frame = frame.limit(max_rows + 1)
    result = frame.toPandas()
    if max_rows is not None and len(result) > max_rows:
        raise ValueError(f"{name} returned more than {max_rows:,} rows; filter it or aggregate in Spark.")
    return normalize_timestamps(result)
