"""
Shared logic for the Citi Bike availability pipeline.

The SAME functions build features for training (historical snapshots) and for
live scoring (collector snapshots).  That is the main guard against
train/serve skew: never re-implement a feature inside a notebook.

Time semantics (all UTC):
  * snapshot_ts       when the feed was observed
  * prediction time t a point on a regular GRID_MIN grid
  * state at T        the latest snapshot with snapshot_ts in (T - tol, T]
                      ("as-of" join with a staleness tolerance)
  * features at t     use only states at t, t-15, t-30, t-60  -> no look-ahead
  * label at t        state at t + HORIZON_MIN
"""
from __future__ import annotations

import json
import math
import time
from typing import Iterable

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T_

import config as C

STD_STATUS_COLS = [
    "station_id", "snapshot_ts", "last_reported",
    "num_bikes_available", "num_ebikes_available", "num_docks_available",
    "num_bikes_disabled", "num_docks_disabled",
    "is_installed", "is_renting", "is_returning",
]
REQUIRED_STATUS = {"station_id", "snapshot_ts", "num_bikes_available", "num_docks_available"}

LIVE_STATUS_SCHEMA = T_.StructType([
    T_.StructField("station_id", T_.StringType(), False),
    T_.StructField("snapshot_ts", T_.TimestampType(), False),
    T_.StructField("last_reported", T_.TimestampType(), True),
    T_.StructField("num_bikes_available", T_.IntegerType(), True),
    T_.StructField("num_ebikes_available", T_.IntegerType(), True),
    T_.StructField("num_docks_available", T_.IntegerType(), True),
    T_.StructField("num_bikes_disabled", T_.IntegerType(), True),
    T_.StructField("num_docks_disabled", T_.IntegerType(), True),
    T_.StructField("is_installed", T_.IntegerType(), True),
    T_.StructField("is_renting", T_.IntegerType(), True),
    T_.StructField("is_returning", T_.IntegerType(), True),
    T_.StructField("feed_last_updated", T_.TimestampType(), True),
    T_.StructField("fetched_at", T_.TimestampType(), False),
    T_.StructField("source_url", T_.StringType(), True),
    T_.StructField("run_id", T_.StringType(), False),
])

LIVE_INFO_SCHEMA = T_.StructType([
    T_.StructField("station_id", T_.StringType(), False),
    T_.StructField("name", T_.StringType(), True),
    T_.StructField("capacity", T_.IntegerType(), True),
    T_.StructField("lat", T_.DoubleType(), True),
    T_.StructField("lon", T_.DoubleType(), True),
    T_.StructField("fetched_at", T_.TimestampType(), False),
])


# ===========================================================================
# Spark session hygiene
# ===========================================================================
def init_spark(spark: SparkSession) -> None:
    """All timestamp math in this project is UTC.

    PySpark converts naive Python datetimes using the *Python process* time zone in
    both directions (createDataFrame, F.lit, collect).  Pinning the process TZ and the
    Spark session TZ to UTC makes every naive datetime in this codebase mean UTC.
    """
    import os
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):
        time.tzset()
    spark.conf.set("spark.sql.session.timeZone", "UTC")


# ===========================================================================
# Live GBFS collection
# ===========================================================================
def fetch_json(urls: Iterable[str], timeout: int, retries: int):
    """Try each URL with exponential backoff. Returns (payload, url) or raises."""
    import requests

    errors = []
    for url in urls:
        for attempt in range(retries):
            try:
                r = requests.get(url, timeout=timeout, headers={"User-Agent": "cuny-data622-group1"})
                r.raise_for_status()
                payload = r.json()
                if "data" not in payload or "stations" not in payload["data"]:
                    raise ValueError("payload missing data.stations")
                return payload, url
            except Exception as e:  # noqa: BLE001 - we record and try the next attempt/host
                errors.append(f"{url} attempt {attempt + 1}: {type(e).__name__}: {e}")
                time.sleep(2 ** attempt)
    raise RuntimeError("All GBFS endpoints failed:\n" + "\n".join(errors))


def _epoch_to_ts(x):
    if x is None:
        return None
    try:
        return pd.Timestamp(int(x), unit="s", tz="UTC").tz_localize(None).to_pydatetime()
    except (TypeError, ValueError):
        return None


def _to_int(x):
    if x is None:
        return None
    if isinstance(x, bool):
        return int(x)
    try:
        return int(x)
    except (TypeError, ValueError):
        return None


def parse_status_payload(payload: dict, fetched_at, source_url: str, run_id: str) -> list[tuple]:
    """GBFS station_status -> rows matching LIVE_STATUS_SCHEMA.

    snapshot_ts is the feed's last_updated (when Lyft published the snapshot),
    falling back to fetched_at.  Booleans (GBFS 2.x/3.x) and ints (1.x) both map to 0/1.
    """
    feed_ts = _epoch_to_ts(payload.get("last_updated"))
    snap = feed_ts or fetched_at
    rows = []
    for s in payload["data"]["stations"]:
        sid = s.get("station_id")
        if sid is None:
            continue
        rows.append((
            str(sid), snap, _epoch_to_ts(s.get("last_reported")),
            _to_int(s.get("num_bikes_available")),
            _to_int(s.get("num_ebikes_available")),
            _to_int(s.get("num_docks_available")),
            _to_int(s.get("num_bikes_disabled")),
            _to_int(s.get("num_docks_disabled")),
            _to_int(s.get("is_installed")),
            _to_int(s.get("is_renting")),
            _to_int(s.get("is_returning")),
            feed_ts, fetched_at, source_url, run_id,
        ))
    return rows


def parse_info_payload(payload: dict, fetched_at) -> list[tuple]:
    rows = []
    for s in payload["data"]["stations"]:
        sid = s.get("station_id")
        if sid is None:
            continue
        lat, lon = s.get("lat"), s.get("lon")
        rows.append((str(sid), s.get("name"), _to_int(s.get("capacity")),
                     float(lat) if lat is not None else None,
                     float(lon) if lon is not None else None, fetched_at))
    return rows


# ===========================================================================
# Standardisation of the historical silver table
# ===========================================================================
def _to_timestamp_col(df: DataFrame, col: str):
    """Accept epoch seconds, epoch millis, timestamp, or string."""
    dt = dict(df.dtypes)[col]
    c = F.col(col)
    if dt in ("timestamp", "timestamp_ntz"):
        return c.cast("timestamp")
    if dt in ("bigint", "int", "double", "float", "decimal") or dt.startswith("decimal"):
        # millis if the value is implausibly large for seconds
        return F.when(c > F.lit(10_000_000_000), F.timestamp_seconds((c / 1000).cast("bigint"))) \
                .otherwise(F.timestamp_seconds(c.cast("bigint")))
    return F.to_timestamp(c)


def validate_colmap(df: DataFrame, colmap: dict, required: set[str], table: str) -> list[str]:
    """Raise with an actionable message if required source columns are missing."""
    present = set(df.columns)
    missing_req = [k for k in required if colmap.get(k) not in present]
    if missing_req:
        raise ValueError(
            f"{table}: required columns not found for {missing_req}. "
            f"Mapped names: { {k: colmap.get(k) for k in missing_req} }. "
            f"Available columns: {sorted(present)}. Fix STATUS_COLMAP / INFO_COLMAP in config.py."
        )
    return [k for k, v in colmap.items() if v is None or v not in present]


def standardize_status(df: DataFrame, colmap: dict, table: str = "status") -> tuple[DataFrame, list[str]]:
    missing_opt = validate_colmap(df, colmap, REQUIRED_STATUS, table)
    out = []
    for std in STD_STATUS_COLS:
        src = colmap.get(std)
        if std in missing_opt:
            default = {"is_installed": 1, "is_renting": 1, "is_returning": 1}.get(std)
            dtype = "timestamp" if std in ("snapshot_ts", "last_reported") else "int"
            out.append(F.lit(default).cast(dtype).alias(std))
        elif std in ("snapshot_ts", "last_reported"):
            out.append(_to_timestamp_col(df, src).alias(std))
        elif std == "station_id":
            out.append(F.col(src).cast("string").alias(std))
        else:
            # booleans and ints -> 0/1 / counts
            out.append(F.col(src).cast("int").alias(std))
    std_df = df.select(*out).where(F.col("station_id").isNotNull() & F.col("snapshot_ts").isNotNull())
    # one row per (station, snapshot)
    std_df = std_df.dropDuplicates(["station_id", "snapshot_ts"])
    return std_df, missing_opt


def standardize_info(df: DataFrame, colmap: dict) -> DataFrame:
    validate_colmap(df, colmap, {"station_id", "capacity"}, "station_info")
    cols = []
    for std in ["station_id", "name", "capacity", "lat", "lon"]:
        src = colmap.get(std)
        if src is None or src not in df.columns:
            cols.append(F.lit(None).cast("double" if std in ("lat", "lon") else "string").alias(std))
        else:
            cast = {"station_id": "string", "name": "string", "capacity": "int",
                    "lat": "double", "lon": "double"}[std]
            cols.append(F.col(src).cast(cast).alias(std))
    # keep the latest non-null capacity per station
    return df.select(*cols).groupBy("station_id").agg(
        F.max("name").alias("name"), F.max("capacity").alias("capacity"),
        F.avg("lat").alias("lat"), F.avg("lon").alias("lon"))


# ===========================================================================
# Grid, as-of state, features, labels
# ===========================================================================
def build_grid(status: DataFrame, grid_min: int, start=None, end=None) -> DataFrame:
    """Regular UTC grid per station between that station's first and last snapshot."""
    step = grid_min * 60
    bounds = status.groupBy("station_id").agg(
        F.min("snapshot_ts").alias("t0"), F.max("snapshot_ts").alias("t1"))
    if start is not None:
        bounds = bounds.withColumn("t0", F.greatest("t0", F.to_timestamp(F.lit(start))))
    if end is not None:
        bounds = bounds.withColumn("t1", F.least("t1", F.to_timestamp(F.lit(end))))
    # first grid point at or after t0
    # Stations whose snapshots all fall between two grid points get g0 > g1. Drop them
    # BEFORE sequence(): Databricks raises ILLEGAL_SEQUENCE_BOUNDARIES on reversed bounds.
    bounds = (bounds
              .withColumn("g0", F.timestamp_seconds((F.ceil(F.unix_timestamp("t0") / step) * step).cast("bigint")))
              .withColumn("g1", F.timestamp_seconds((F.floor(F.unix_timestamp("t1") / step) * step).cast("bigint")))
              .where(F.col("g0").isNotNull() & F.col("g1").isNotNull() & (F.col("g0") <= F.col("g1"))))
    return (bounds
            .select("station_id", F.explode(F.sequence("g0", "g1", F.expr(f"INTERVAL {grid_min} MINUTES"))).alias("t"))
            .where(F.col("t").isNotNull()))


def asof_state(status: DataFrame, grid: DataFrame, tol_min: int) -> DataFrame:
    """For every (station, t) on the grid: latest snapshot in (t - tol, t].

    Implemented as union + window `last(ignorenulls)` over a RANGE frame, which is
    exact point-in-time semantics (no future rows enter the frame) and avoids a
    range join.  Returns grid rows with the state struct flattened plus `state_age_min`.
    """
    tol_s = tol_min * 60
    payload_cols = [c for c in STD_STATUS_COLS if c not in ("station_id",)]
    snaps = status.select(
        "station_id",
        F.col("snapshot_ts").alias("ts"),
        F.struct(*[F.col(c) for c in payload_cols]).alias("s"),
        F.lit(0).alias("is_grid"),
    )
    grid_rows = grid.select(
        "station_id", F.col("t").alias("ts"),
        F.lit(None).cast(snaps.schema["s"].dataType).alias("s"),
        F.lit(1).alias("is_grid"),
    )
    w = (Window.partitionBy("station_id")
         .orderBy(F.unix_timestamp("ts"))
         .rangeBetween(-tol_s + 1, 0))           # (t - tol, t]
    # Snapshots must sort after nothing in the future: RANGE frames include peers with
    # the same ts, and grid rows carry null structs, so ties are safe.
    merged = snaps.unionByName(grid_rows).withColumn("st", F.last("s", ignorenulls=True).over(w))
    out = merged.where("is_grid = 1").select("station_id", F.col("ts").alias("t"), "st.*")
    return out.withColumn(
        "state_age_min",
        (F.unix_timestamp("t") - F.unix_timestamp("snapshot_ts")) / 60.0,
    )


def build_features_labels(status: DataFrame, info: DataFrame, cfg=C,
                          start=None, end=None, with_labels: bool = True) -> DataFrame:
    """Features at t and (optionally) labels at t + HORIZON_MIN, keyed on (station_id, t).

    Output columns: station_id, prediction_time_utc, feature columns, and if
    with_labels: empty_label, full_label, label_snapshot_ts, horizon_offset_min,
    eligible, exclusion_reason.
    """
    grid = build_grid(status, cfg.GRID_MIN, start, end)
    st = asof_state(status, grid, cfg.ASOF_TOLERANCE_MIN)

    w = Window.partitionBy("station_id").orderBy("t")
    step_s = cfg.GRID_MIN * 60
    df = st
    # Lags.  The grid is dense per station, so lag(k) is exactly t - k*GRID_MIN.
    for k in cfg.LAG_STEPS:
        m = k * cfg.GRID_MIN
        df = (df.withColumn(f"bikes_lag{m}", F.lag("num_bikes_available", k).over(w))
                .withColumn(f"docks_lag{m}", F.lag("num_docks_available", k).over(w))
                .withColumn(f"_tlag{m}", F.lag("t", k).over(w)))
        # guard against gaps: lag row must be exactly m minutes back
        df = (df.withColumn(f"bikes_lag{m}", F.when(F.unix_timestamp("t") - F.unix_timestamp(f"_tlag{m}") == k * step_s, F.col(f"bikes_lag{m}")))
                .withColumn(f"docks_lag{m}", F.when(F.unix_timestamp("t") - F.unix_timestamp(f"_tlag{m}") == k * step_s, F.col(f"docks_lag{m}")))
                .drop(f"_tlag{m}"))
        df = (df.withColumn(f"d_bikes_{m}", F.col("num_bikes_available") - F.col(f"bikes_lag{m}"))
                .withColumn(f"d_docks_{m}", F.col("num_docks_available") - F.col(f"docks_lag{m}")))

    if with_labels:
        h = cfg.HORIZON_MIN // cfg.GRID_MIN
        df = (df.withColumn("_t_lead", F.lead("t", h).over(w))
                .withColumn("_ok_lead", F.unix_timestamp("_t_lead") - F.unix_timestamp("t") == cfg.HORIZON_MIN * 60)
                .withColumn("y_bikes", F.when(F.col("_ok_lead"), F.lead("num_bikes_available", h).over(w)))
                .withColumn("y_docks", F.when(F.col("_ok_lead"), F.lead("num_docks_available", h).over(w)))
                .withColumn("y_snap", F.when(F.col("_ok_lead"), F.lead("snapshot_ts", h).over(w)))
                .withColumn("y_installed", F.when(F.col("_ok_lead"), F.lead("is_installed", h).over(w)))
                .withColumn("y_renting", F.when(F.col("_ok_lead"), F.lead("is_renting", h).over(w)))
                .withColumn("y_returning", F.when(F.col("_ok_lead"), F.lead("is_returning", h).over(w))))

    df = df.join(F.broadcast(info.select("station_id", "capacity")), "station_id", "left")

    local = F.from_utc_timestamp("t", cfg.LOCAL_TZ)
    minute_of_day = F.hour(local) * 60 + F.minute(local)
    total = F.col("num_bikes_available") + F.col("num_docks_available")
    df = (df
          .withColumn("hour_local", F.hour(local))
          .withColumn("dow_local", F.dayofweek(local))                     # 1=Sun..7=Sat
          .withColumn("is_weekend", F.col("dow_local").isin(1, 7).cast("int"))
          .withColumn("tod_sin", F.sin(2 * math.pi * minute_of_day / 1440))
          .withColumn("tod_cos", F.cos(2 * math.pi * minute_of_day / 1440))
          .withColumn("dow_sin", F.sin(2 * math.pi * (F.col("dow_local") - 1) / 7))
          .withColumn("dow_cos", F.cos(2 * math.pi * (F.col("dow_local") - 1) / 7))
          .withColumn("fill_ratio", F.when(total > 0, F.col("num_bikes_available") / total))
          .withColumn("is_empty_now", (F.col("num_bikes_available") == 0).cast("int"))
          .withColumn("is_full_now", (F.col("num_docks_available") == 0).cast("int"))
          .withColumn("ebike_share", F.when(F.col("num_bikes_available") > 0,
                                            F.col("num_ebikes_available") / F.col("num_bikes_available")))
          .withColumn("report_age_min", (F.unix_timestamp("t") - F.unix_timestamp("last_reported")) / 60.0))

    feature_ok = (F.col("snapshot_ts").isNotNull()
                  & (F.coalesce("is_installed", F.lit(1)) == 1)
                  & (F.coalesce("is_renting", F.lit(1)) == 1)
                  & (F.coalesce("is_returning", F.lit(1)) == 1))

    if with_labels:
        df = (df
              .withColumn("empty_label", (F.col("y_bikes") == 0).cast("int"))
              .withColumn("full_label", (F.col("y_docks") == 0).cast("int"))
              .withColumn("label_snapshot_ts", F.col("y_snap"))
              .withColumn("horizon_offset_min",
                          (F.unix_timestamp("y_snap") - F.unix_timestamp("t")) / 60.0)
              .withColumn("exclusion_reason", F.when(F.col("snapshot_ts").isNull(), "no_fresh_snapshot_at_t")
                          .when(~feature_ok, "station_not_operating_at_t")
                          .when(F.col("y_snap").isNull(), "no_fresh_snapshot_at_t_plus_h")
                          .when((F.coalesce("y_installed", F.lit(1)) != 1)
                                | (F.coalesce("y_renting", F.lit(1)) != 1)
                                | (F.coalesce("y_returning", F.lit(1)) != 1), "station_not_operating_at_t_plus_h"))
              .withColumn("eligible", F.col("exclusion_reason").isNull().cast("int")))
    else:
        df = (df.withColumn("exclusion_reason", F.when(F.col("snapshot_ts").isNull(), "no_fresh_snapshot_at_t")
                            .when(~feature_ok, "station_not_operating_at_t"))
                .withColumn("eligible", F.col("exclusion_reason").isNull().cast("int")))

    keep = ["station_id", F.col("t").alias("prediction_time_utc"), "snapshot_ts", "state_age_min",
            *FEATURE_COLS_SPARK]
    if with_labels:
        keep += ["empty_label", "full_label", "label_snapshot_ts", "horizon_offset_min"]
    keep += ["eligible", "exclusion_reason"]
    return df.select(*keep)


def _lag_feature_names(cfg=C) -> list[str]:
    names = []
    for k in cfg.LAG_STEPS:
        m = k * cfg.GRID_MIN
        names += [f"d_bikes_{m}", f"d_docks_{m}"]
    return names


FEATURE_COLS_SPARK = [
    "num_bikes_available", "num_ebikes_available", "num_docks_available",
    "num_bikes_disabled", "num_docks_disabled", "capacity",
    "fill_ratio", "is_empty_now", "is_full_now", "ebike_share", "report_age_min",
    *_lag_feature_names(),
    "hour_local", "dow_local", "is_weekend", "tod_sin", "tod_cos", "dow_sin", "dow_cos",
]

# Columns the models see (priors are joined in from the training split only).
PRIOR_COLS = ["prior_empty", "prior_full"]
MODEL_FEATURES = [c for c in FEATURE_COLS_SPARK if c not in ("hour_local", "dow_local")] + PRIOR_COLS


# ===========================================================================
# Station selection
# ===========================================================================
def station_quality(fl: DataFrame) -> DataFrame:
    """Coverage and event rates per station over the historical window."""
    return fl.groupBy("station_id").agg(
        F.count("*").alias("grid_points"),
        F.avg("eligible").alias("coverage"),
        F.avg(F.when(F.col("eligible") == 1, F.col("empty_label"))).alias("empty_rate"),
        F.avg(F.when(F.col("eligible") == 1, F.col("full_label"))).alias("full_rate"),
        F.avg("state_age_min").alias("mean_state_age_min"),
    )


def select_stations(quality: DataFrame, live_ids: DataFrame | None, cfg=C) -> DataFrame:
    """Deterministic selection: half highest event-rate, half seeded random, among
    well-covered stations that also appear in the live feed.

    The event-rate half guarantees enough positives to learn from; the random half
    keeps the evaluation from being only about the hardest stations.  Report both.
    """
    q = quality.where(F.col("coverage") >= cfg.MIN_COVERAGE)
    if live_ids is not None:
        q = q.join(live_ids.select("station_id").distinct(), "station_id", "inner")
    q = q.withColumn("event_rate", F.coalesce("empty_rate", F.lit(0)) + F.coalesce("full_rate", F.lit(0)))
    n_hi = cfg.N_STATIONS // 2
    hi = (q.orderBy(F.desc("event_rate"), "station_id").limit(n_hi)
            .withColumn("selection_stratum", F.lit("high_event_rate")))
    rest = q.join(hi.select("station_id"), "station_id", "left_anti")
    rnd = (rest.withColumn("_h", F.xxhash64("station_id", F.lit(cfg.SELECTION_SEED)))
               .orderBy("_h").limit(cfg.N_STATIONS - n_hi).drop("_h")
               .withColumn("selection_stratum", F.lit("seeded_random")))
    return hi.unionByName(rnd).withColumn("selected_at", F.current_timestamp())


def live_station_ids(spark: SparkSession, cfg=C, fallback: str = "workspace.default.live_station_status"):
    """Station ids seen in the live feed, or None if no live table exists yet.

    Reads this project's live table first; `fallback` covers a teammate whose
    collector writes to workspace.default instead.
    """
    for table in (cfg.T["live_status"], fallback):
        if table and spark.catalog.tableExists(table):
            print(f"live-feed station filter: {table}")
            return spark.table(table).select("station_id").distinct()
    return None


def select_stations_full(quality: DataFrame, live_ids: DataFrame | None, cfg=C) -> DataFrame:
    """Full network: every station with coverage >= MIN_COVERAGE that is in the live feed.

    `selection_stratum` holds an event-rate tier (low / mid / high, by ntile over
    empty_rate + full_rate) so results can still be broken out by how often a
    station runs empty or full.
    """
    from pyspark.sql import Window
    q = quality.where(F.col("coverage") >= cfg.MIN_COVERAGE)
    if live_ids is not None:
        q = q.join(live_ids.select("station_id").distinct(), "station_id", "inner")
    q = q.withColumn("event_rate", F.coalesce("empty_rate", F.lit(0)) + F.coalesce("full_rate", F.lit(0)))
    names = {1: "low_event_rate", 2: "mid_event_rate", 3: "high_event_rate"} if cfg.FULL_TIERS == 3 else {}
    tier = F.ntile(cfg.FULL_TIERS).over(Window.orderBy("event_rate", "station_id"))
    q = q.withColumn("_tier", tier)
    stratum = F.coalesce(*(F.when(F.col("_tier") == k, F.lit(v)) for k, v in names.items()),
                         F.concat(F.lit("tier_"), F.col("_tier").cast("string")))
    return q.withColumn("selection_stratum", stratum).drop("_tier").withColumn("selected_at", F.current_timestamp())


def sample_station_days(sdf: DataFrame, max_rows: int | None, seed: int, n: int | None = None) -> tuple[DataFrame, float]:
    """Deterministically keep whole (station, UTC day) blocks so that ~max_rows remain.

    Hash-based, so the same rows are chosen on every run and for every model.
    Returns (frame, kept_fraction).  max_rows=None keeps everything.
    """
    if max_rows is None:
        return sdf, 1.0
    n = sdf.count() if n is None else n
    if n <= max_rows:
        return sdf, 1.0
    frac = max_rows / n
    h = F.abs(F.xxhash64("station_id", F.to_date("prediction_time_utc"), F.lit(seed))) % 1_000_000
    return sdf.where(h < F.lit(int(frac * 1_000_000))), frac


# ---------------------------------------------------------------------------
# Station x hour priors computed in Spark (scale to the full network).
# Equivalent to fit_priors / fit_priors_oof below, but counted on ALL training
# rows in Spark, so priors are not thinned by the pandas training sample.
# ---------------------------------------------------------------------------
PRIOR_KEYS = ["station_id", "hour_local", "is_weekend"]


def prior_fold(t, t0, fold_days: int):
    """7-day block index; works on a Spark column or a pandas Series of timestamps."""
    if isinstance(t, pd.Series):
        return ((pd.to_datetime(t) - pd.Timestamp(t0)) // pd.Timedelta(days=fold_days)).astype(int)
    secs = F.unix_timestamp(t) - F.unix_timestamp(F.lit(t0).cast("timestamp"))
    return F.floor(secs / F.lit(fold_days * 86400)).cast("int")


def prior_counts_spark(train_sdf: DataFrame, t0, fold_days: int) -> pd.DataFrame:
    """Counts by station x hour x weekend x fold (small: ~stations*48*folds rows)."""
    return (train_sdf.withColumn("fold", prior_fold(F.col("prediction_time_utc"), t0, fold_days))
                     .groupBy(*PRIOR_KEYS, "fold")
                     .agg(F.count("*").alias("n"), F.sum("empty_label").alias("e"), F.sum("full_label").alias("f"))
                     .toPandas())


def priors_from_counts(counts: pd.DataFrame, m: float) -> pd.DataFrame:
    """Same output as fit_priors, from prior_counts_spark counts (all folds)."""
    agg = counts.groupby(PRIOR_KEYS)[["n", "e", "f"]].sum().reset_index()
    g_empty, g_full = agg["e"].sum() / agg["n"].sum(), agg["f"].sum() / agg["n"].sum()
    agg["prior_empty"] = (agg["e"] + m * g_empty) / (agg["n"] + m)
    agg["prior_full"] = (agg["f"] + m * g_full) / (agg["n"] + m)
    agg["global_empty"], agg["global_full"] = g_empty, g_full
    return agg[[*PRIOR_KEYS, "n", "prior_empty", "prior_full", "global_empty", "global_full"]]


def oof_priors_from_counts(df: pd.DataFrame, counts: pd.DataFrame, m: float, t0, fold_days: int) -> tuple[np.ndarray, np.ndarray]:
    """Out-of-fold priors for training rows in `df`: all-train counts minus the row's own fold.

    Matches fit_priors_oof (global rate also excludes the row's fold; a key unseen
    outside the fold falls back to that global rate).
    """
    if counts["fold"].nunique() < 2:
        raise ValueError("out-of-fold priors need at least two folds; shorten PRIOR_OOF_FOLD_DAYS")
    tot = counts.groupby(PRIOR_KEYS)[["n", "e", "f"]].sum().add_suffix("_tot").reset_index()
    fold_tot = counts.groupby("fold")[["n", "e", "f"]].sum().add_suffix("_fold").reset_index()
    N, E, Fs = counts["n"].sum(), counts["e"].sum(), counts["f"].sum()
    x = df[PRIOR_KEYS].copy()
    x["fold"] = prior_fold(df["prediction_time_utc"], t0, fold_days).to_numpy()
    x = (x.merge(counts, on=[*PRIOR_KEYS, "fold"], how="left")
          .merge(tot, on=PRIOR_KEYS, how="left")
          .merge(fold_tot, on="fold", how="left"))       # left merges keep df's row order
    x[["n", "e", "f"]] = x[["n", "e", "f"]].fillna(0)
    x[["n_tot", "e_tot", "f_tot"]] = x[["n_tot", "e_tot", "f_tot"]].fillna(0)
    g_e = (E - x["e_fold"]) / (N - x["n_fold"])
    g_f = (Fs - x["f_fold"]) / (N - x["n_fold"])
    n_out = x["n_tot"] - x["n"]
    pe = (x["e_tot"] - x["e"] + m * g_e) / (n_out + m)
    pf = (x["f_tot"] - x["f"] + m * g_f) / (n_out + m)
    return pe.to_numpy(), pf.to_numpy()


def episode_lengths_spark(fl: DataFrame, state_col: str) -> pd.DataFrame:
    """Run lengths (in grid steps) of consecutive 1s per station, ordered by time.

    Gaps-and-islands in Spark; null (ineligible) breaks a run.  Same result as
    run_lengths in 06 applied per station, without pulling every row to pandas.
    """
    from pyspark.sql import Window
    w_all = Window.partitionBy("station_id").orderBy("prediction_time_utc")
    w_val = Window.partitionBy("station_id", "_v").orderBy("prediction_time_utc")
    v = F.when(F.col(state_col) == 1, F.lit(1)).otherwise(F.lit(0))   # null / NaN / 0 all break a run
    return (fl.select("station_id", "prediction_time_utc", v.alias("_v"))
              .withColumn("_g", F.row_number().over(w_all) - F.row_number().over(w_val))
              .where("_v = 1").groupBy("station_id", "_g").agg(F.count("*").alias("steps"))
              .select("steps").toPandas())


class StepTimer:
    """Wall-clock timing of notebook steps, appended to T['run_timings'] (cost evidence)."""

    def __init__(self, notebook: str, cfg=C):
        import time
        self._time, self.cfg, self.notebook = time, cfg, notebook
        self.rows, self._t0, self._name = [], None, None

    def start(self, name: str):
        self._name, self._t0 = name, self._time.time()

    def stop(self, rows: int | None = None, **extra):
        sec = self._time.time() - self._t0
        self.rows.append({"notebook": self.notebook, "step": self._name, "seconds": round(sec, 1),
                          "rows": int(rows) if rows is not None else None,
                          "detail": json.dumps(extra, default=str) if extra else None})
        print(f"[timing] {self.notebook} · {self._name}: {sec:,.1f}s" + (f" · {rows:,} rows" if rows is not None else ""))
        return sec

    def save(self, spark: SparkSession):
        import datetime as _dt
        if not self.rows:
            return pd.DataFrame()
        now, rt = _dt.datetime.utcnow(), runtime_info()
        records = [(r["notebook"], r["step"], float(r["seconds"]), int(r["rows"]) if r["rows"] is not None else None,
                    r["detail"], self.cfg.SCOPE, now, rt) for r in self.rows]      # plain Python values: missing rows -> NULL
        df = pd.DataFrame(records, columns=["notebook", "step", "seconds", "rows", "detail", "scope", "run_ts", "runtime"])
        (spark.createDataFrame(records, schema="notebook string, step string, seconds double, rows long, detail string, "
                                          "scope string, run_ts timestamp, runtime string")
              .write.mode("append").option("mergeSchema", "true").saveAsTable(self.cfg.T["run_timings"]))
        return df


# ===========================================================================
# Pandas-side modelling helpers (pure functions, unit-testable)
# ===========================================================================
def _weighted_ap(y_s, w, starts):
    """Average precision on scores pre-sorted descending, with row weights; ties grouped like sklearn."""
    pos_w = np.add.reduceat(w * y_s, starts)
    all_w = np.add.reduceat(w, starts)
    tp, n = np.cumsum(pos_w), np.cumsum(all_w)
    if tp[-1] <= 0:
        return np.nan
    prec = np.divide(tp, n, out=np.zeros_like(tp), where=n > 0)
    return float(np.sum(prec * pos_w) / tp[-1])


def paired_bootstrap(y, p_new, p_old, block, n_boot: int = 200, seed: int = 622) -> dict:
    """Point estimates and 95% CIs for ΔBrier and ΔPR-AUC (new − old), resampling whole blocks
    (e.g. station-days) with the same draws for both models."""
    from sklearn.metrics import average_precision_score, brier_score_loss
    y = np.asarray(y, float); p_new = np.asarray(p_new, float); p_old = np.asarray(p_old, float)
    b = pd.factorize(np.asarray(block))[0]; nb = b.max() + 1
    r = np.random.default_rng(seed)
    counts = np.stack([np.bincount(r.integers(0, nb, nb), minlength=nb) for _ in range(n_boot)]).astype(float)
    se_d = np.bincount(b, (p_new - y) ** 2 - (p_old - y) ** 2, nb)
    n_b = np.bincount(b, minlength=nb)
    d_brier = (counts @ se_d) / (counts @ n_b)
    prepared = []
    for p in (p_new, p_old):
        o = np.argsort(-p, kind="stable"); ps = p[o]
        prepared.append((y[o], b[o], np.r_[0, np.flatnonzero(np.diff(ps)) + 1]))
    d_ap = np.array([_weighted_ap(prepared[0][0], c[prepared[0][1]], prepared[0][2])
                     - _weighted_ap(prepared[1][0], c[prepared[1][1]], prepared[1][2]) for c in counts])
    q = lambda v: (float(np.nanpercentile(v, 2.5)), float(np.nanpercentile(v, 97.5)))
    return {"d_brier": float(brier_score_loss(y, p_new) - brier_score_loss(y, p_old)), "d_brier_ci": q(d_brier),
            "d_pr_auc": float(average_precision_score(y, p_new) - average_precision_score(y, p_old)),
            "d_pr_auc_ci": q(d_ap)}


def bootstrap_verdict(bs: dict) -> str:
    """'better' / 'worse' / 'mixed' / 'no clear difference' from paired_bootstrap output."""
    better = bs["d_brier_ci"][1] < 0 or bs["d_pr_auc_ci"][0] > 0
    worse = bs["d_brier_ci"][0] > 0 or bs["d_pr_auc_ci"][1] < 0
    if better and not worse:
        return "better"
    if worse and not better:
        return "worse"
    return "mixed" if better else "no clear difference"


def compute_split(times: pd.Series, cfg=C) -> dict:
    tmax = pd.Timestamp(times.max())
    test_start = pd.Timestamp(cfg.TEST_START_UTC) if cfg.TEST_START_UTC else (tmax - pd.Timedelta(days=cfg.TEST_DAYS)).floor("D")
    val_start = pd.Timestamp(cfg.VAL_START_UTC) if cfg.VAL_START_UTC else test_start - pd.Timedelta(days=cfg.VAL_DAYS)
    if not (pd.Timestamp(times.min()) < val_start < test_start <= tmax):
        raise ValueError(f"Invalid split: min={times.min()} val_start={val_start} test_start={test_start} max={tmax}. "
                         "Not enough history for VAL_DAYS + TEST_DAYS; shorten them in config.py.")
    return {"val_start_utc": val_start, "test_start_utc": test_start, "embargo_min": cfg.EMBARGO_MIN}


def assign_split(t: pd.Series, split: dict) -> pd.Series:
    """train / val / test with an embargo before each boundary (rows inside it -> 'embargo')."""
    emb = pd.Timedelta(minutes=split["embargo_min"])
    vs, ts = split["val_start_utc"], split["test_start_utc"]
    out = np.where(t >= ts, "test", np.where(t >= vs, "val", "train"))
    in_emb = ((t >= vs - emb) & (t < vs)) | ((t >= ts - emb) & (t < ts))
    return pd.Series(np.where(in_emb, "embargo", out), index=t.index)


def fit_priors(train: pd.DataFrame, m: float) -> pd.DataFrame:
    """Smoothed P(empty), P(full) by station x local hour x weekend, from TRAIN rows only."""
    g_empty, g_full = train["empty_label"].mean(), train["full_label"].mean()
    agg = (train.groupby(["station_id", "hour_local", "is_weekend"])
                .agg(n=("empty_label", "size"), e=("empty_label", "sum"), f=("full_label", "sum"))
                .reset_index())
    agg["prior_empty"] = (agg["e"] + m * g_empty) / (agg["n"] + m)
    agg["prior_full"] = (agg["f"] + m * g_full) / (agg["n"] + m)
    agg["global_empty"], agg["global_full"] = g_empty, g_full
    return agg[["station_id", "hour_local", "is_weekend", "n", "prior_empty", "prior_full", "global_empty", "global_full"]]


def fit_priors_oof(train: pd.DataFrame, m: float, fold_days: int = 7) -> tuple[np.ndarray, np.ndarray]:
    """Out-of-fold station x hour priors for TRAINING rows.

    Joining priors fit on all training rows back onto those same rows is in-sample
    target encoding: every row's own label is inside its prior, so a flexible model
    learns to over-trust the prior and fails to generalize.  Here training time is
    cut into consecutive `fold_days` blocks, and each block's priors are fit only on
    the OTHER blocks.  Validation, test, and live rows keep using priors fit on all
    training rows (fit_priors), which is leak-free for them.

    Returns (prior_empty, prior_full) as arrays aligned to `train`'s row order.
    """
    t = pd.to_datetime(train["prediction_time_utc"]).to_numpy()
    fold = ((t - t.min()) // np.timedelta64(fold_days, "D")).astype(int)
    keys = ["station_id", "hour_local", "is_weekend"]
    pe = np.full(len(train), np.nan)
    pf = np.full(len(train), np.nan)
    for k in np.unique(fold):
        inside = fold == k
        if (~inside).sum() == 0:
            raise ValueError("fit_priors_oof needs at least two folds; shorten fold_days")
        pri = fit_priors(train.loc[~inside], m)
        joined = join_priors(train.loc[inside, keys].reset_index(drop=True), pri)   # left merge keeps row order
        pe[inside] = joined["prior_empty"].to_numpy()
        pf[inside] = joined["prior_full"].to_numpy()
    return pe, pf


def join_priors(df: pd.DataFrame, priors: pd.DataFrame) -> pd.DataFrame:
    out = df.merge(priors[["station_id", "hour_local", "is_weekend", "prior_empty", "prior_full"]],
                   on=["station_id", "hour_local", "is_weekend"], how="left")
    g_e = priors["global_empty"].iloc[0] if len(priors) else 0.0
    g_f = priors["global_full"].iloc[0] if len(priors) else 0.0
    out["prior_empty"] = out["prior_empty"].fillna(g_e)
    out["prior_full"] = out["prior_full"].fillna(g_f)
    return out


def persistence_rates(train: pd.DataFrame, target: str) -> dict:
    """Calibrated persistence: P(y=1 at t+h | current state indicator) from train."""
    now = "is_empty_now" if target == "empty" else "is_full_now"
    y = f"{target}_label"
    r = train.groupby(now)[y].mean().to_dict()
    return {0: float(r.get(0, 0.0)), 1: float(r.get(1, 1.0))}


def classification_metrics(y: np.ndarray, p: np.ndarray, threshold: float) -> dict:
    from sklearn.metrics import (average_precision_score, brier_score_loss, f1_score,
                                 precision_score, recall_score, roc_auc_score)
    y = np.asarray(y).astype(int)
    p = np.clip(np.asarray(p, dtype=float), 0, 1)
    yhat = (p >= threshold).astype(int)
    pos = y.sum()
    return {
        "n": int(len(y)), "positives": int(pos), "prevalence": float(y.mean()) if len(y) else float("nan"),
        "pr_auc": float(average_precision_score(y, p)) if 0 < pos < len(y) else float("nan"),
        "roc_auc": float(roc_auc_score(y, p)) if 0 < pos < len(y) else float("nan"),
        "brier": float(brier_score_loss(y, p)),
        "precision": float(precision_score(y, yhat, zero_division=0)),
        "recall": float(recall_score(y, yhat, zero_division=0)),
        "f1": float(f1_score(y, yhat, zero_division=0)),
        "threshold": float(threshold),
    }


def best_f1_threshold(y: np.ndarray, p: np.ndarray) -> float:
    from sklearn.metrics import precision_recall_curve
    prec, rec, thr = precision_recall_curve(y, p)
    if len(thr) == 0:
        return 0.5
    f1 = 2 * prec[:-1] * rec[:-1] / np.clip(prec[:-1] + rec[:-1], 1e-12, None)
    return float(thr[int(np.nanargmax(f1))])


def calibration_table(y: np.ndarray, p: np.ndarray, n_bins: int = 10) -> pd.DataFrame:
    """Quantile-free fixed bins; includes counts so sparse bins are visible."""
    bins = np.linspace(0, 1, n_bins + 1)
    idx = np.clip(np.digitize(p, bins[1:-1], right=False), 0, n_bins - 1)
    df = pd.DataFrame({"bin": idx, "y": y, "p": p})
    out = df.groupby("bin").agg(n=("y", "size"), mean_pred=("p", "mean"), obs_rate=("y", "mean")).reset_index()
    out["bin_lo"], out["bin_hi"] = bins[out["bin"]], bins[out["bin"] + 1]
    return out


def make_models(random_state: int):
    """Logistic regression (scaled, imputed) and histogram GBM (native NaN handling)."""
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler

    lr = Pipeline([
        ("impute", SimpleImputer(strategy="median", add_indicator=True)),
        ("scale", StandardScaler()),
        ("clf", LogisticRegression(max_iter=2000, C=1.0)),
    ])
    gbm = HistGradientBoostingClassifier(
        learning_rate=0.06, max_iter=400, max_leaf_nodes=31, min_samples_leaf=200,
        l2_regularization=1.0, early_stopping=True, validation_fraction=0.1,
        n_iter_no_change=25, random_state=random_state)
    return {"logreg": lr, "hgb": gbm}


def to_pandas_features(df: pd.DataFrame) -> pd.DataFrame:
    """Coerce feature dtypes to float64 for a stable MLflow signature."""
    X = df[MODEL_FEATURES].copy()
    for c in MODEL_FEATURES:
        X[c] = pd.to_numeric(X[c], errors="coerce").astype("float64")
    return X


def runtime_info() -> str:
    import sklearn
    return json.dumps({"sklearn": sklearn.__version__, "pandas": pd.__version__, "numpy": np.__version__})

def add_weather(bike_features: DataFrame, cfg=C) -> DataFrame:
    """Attach forecasts available by each row's prediction time."""

    spark = bike_features.sparkSession
    bike_features.createOrReplaceTempView("bike_features_for_weather")

    return spark.sql(f"""
        WITH weather_matches AS (
            SELECT
                b.*,
                m.forecast_location_id,
                w.valid_at_utc AS weather_valid_at_utc,
                w.retrieved_at_utc AS weather_retrieved_at_utc,
                w.model AS weather_model,
                w.temperature_2m,
                w.apparent_temperature,
                w.relative_humidity_2m,
                w.precipitation,
                w.snowfall,
                w.wind_speed_10m,
                w.wind_gusts_10m,
                w.cloud_cover,
                w.visibility,
                ROW_NUMBER() OVER (
                    PARTITION BY b.station_id, b.prediction_time_utc
                    ORDER BY w.retrieved_at_utc DESC
                ) AS weather_match_rank
            FROM bike_features_for_weather AS b
            LEFT JOIN {cfg.WEATHER_MAPPING_TABLE} AS m
                ON b.station_id = m.station_id
            LEFT JOIN {cfg.WEATHER_FORECAST_TABLE} AS w
                ON m.forecast_location_id = w.forecast_location_id
                AND w.retrieved_at_utc <= b.prediction_time_utc
                AND w.valid_at_utc = date_trunc(
                    'HOUR',
                    b.prediction_time_utc
                        + INTERVAL {cfg.HORIZON_MIN} MINUTES
                )
                AND w.model = 'gfs_seamless'
        )
        SELECT * EXCEPT (weather_match_rank)
        FROM weather_matches
        WHERE weather_match_rank = 1
    """)


# ===========================================================================
# Forecast weather features (Maxfield's area-level Open-Meteo forecasts)
# ===========================================================================
# Every value comes from ONE forecast snapshot per (area, t): the newest snapshot
# retrieved at or before t (what we would actually have at prediction time), and
# no older than WEATHER_MAX_FORECAST_AGE_H.  Open-Meteo's hourly precipitation at
# valid time H is the total over the hour ending at H, so:
#   hour containing t   (h0 .. h0+1)  -> valid_at = h0 + 1 h   -> wx_precip_now_mm
#   the hour after that (h0+1 .. h0+2) -> valid_at = h0 + 2 h   -> wx_precip_next_mm
# Temperature / wind are instantaneous: taken at the hour nearest the target time t + HORIZON_MIN.
# Rows with no forecast (e.g. before collection began) keep NULL weather; never fill with zeros.
WEATHER_FEATURES = [
    "wx_temp_c", "wx_wind_kmh", "wx_gust_kmh",
    "wx_precip_now_mm", "wx_precip_next_mm", "wx_rain_intensity_mm",
    "wx_rain_now", "wx_rain_next", "wx_rain_starting", "wx_rain_stopping",
    "wx_rain_x_tod_sin", "wx_rain_x_tod_cos", "wx_rain_x_peak",
    "wx_forecast_age_min",
]
WEATHER_RAIN_MM = 0.1            # an hour with at least this much precipitation counts as rainy
WEATHER_MAX_FORECAST_AGE_H = 6   # ignore snapshots older than this (collector outage -> NULL weather)
WEATHER_MODEL = "gfs_seamless"


def add_forecast_features(df: DataFrame, cfg=C, model: str = WEATHER_MODEL,
                          max_age_h: int = WEATHER_MAX_FORECAST_AGE_H) -> DataFrame:
    """Attach WEATHER_FEATURES to rows keyed on (station_id, prediction_time_utc).

    Uses only forecasts with retrieved_at_utc <= prediction_time_utc (no look-ahead).
    Needs columns station_id, prediction_time_utc, hour_local, is_weekend, tod_sin, tod_cos
    (all produced by build_features_labels).  Returns every input row exactly once.
    """
    spark = df.sparkSession
    t = "prediction_time_utc"
    mapping = (spark.table(cfg.WEATHER_MAPPING_TABLE)
                    .select(F.col("station_id").cast("string").alias("station_id"), "forecast_location_id")
                    .dropDuplicates(["station_id"]))
    fc = (spark.table(cfg.WEATHER_FORECAST_TABLE)
               .where(F.col("model") == model)
               .select("forecast_location_id",
                       F.col("retrieved_at_utc").cast("timestamp").alias("wx_retrieved_at_utc"),
                       F.col("valid_at_utc").cast("timestamp").alias("valid_at_utc"),
                       F.col("temperature_2m").cast("double").alias("temp"),
                       F.col("precipitation").cast("double").alias("precip"),
                       F.col("wind_speed_10m").cast("double").alias("wind"),
                       F.col("wind_gusts_10m").cast("double").alias("gust")))

    # 1) which (area, t) pairs we need, and the newest snapshot retrieved at or before t
    need = (df.select("station_id", t).distinct()
              .join(F.broadcast(mapping), "station_id")
              .select("forecast_location_id", t).distinct())
    runs = fc.select("forecast_location_id", "wx_retrieved_at_utc").distinct()
    snap = (need.join(runs, "forecast_location_id")
                .where((F.col("wx_retrieved_at_utc") <= F.col(t))
                       & (F.col("wx_retrieved_at_utc") > F.col(t) - F.expr(f"INTERVAL {max_age_h} HOURS")))
                .groupBy("forecast_location_id", t)
                .agg(F.max("wx_retrieved_at_utc").alias("wx_retrieved_at_utc")))

    # 2) read the hours we need from that one snapshot
    h0 = F.date_trunc("hour", F.col(t))
    v_now = h0 + F.expr("INTERVAL 1 HOUR")
    v_next = h0 + F.expr("INTERVAL 2 HOURS")
    v_target = F.date_trunc("hour", F.col(t) + F.expr(f"INTERVAL {cfg.HORIZON_MIN + 30} MINUTES"))   # nearest hour to t+h
    wx = (snap.join(fc, ["forecast_location_id", "wx_retrieved_at_utc"])
              .groupBy("forecast_location_id", t, "wx_retrieved_at_utc")
              .agg(F.max(F.when(F.col("valid_at_utc") == v_now, F.col("precip"))).alias("wx_precip_now_mm"),
                   F.max(F.when(F.col("valid_at_utc") == v_next, F.col("precip"))).alias("wx_precip_next_mm"),
                   F.max(F.when(F.col("valid_at_utc") == v_target, F.col("temp"))).alias("wx_temp_c"),
                   F.max(F.when(F.col("valid_at_utc") == v_target, F.col("wind"))).alias("wx_wind_kmh"),
                   F.max(F.when(F.col("valid_at_utc") == v_target, F.col("gust"))).alias("wx_gust_kmh")))

    # 3) back onto every input row, then derived features
    out = (df.join(F.broadcast(mapping), "station_id", "left")
             .join(wx, ["forecast_location_id", t], "left")
             .drop("forecast_location_id"))
    rain_now = (F.col("wx_precip_now_mm") >= WEATHER_RAIN_MM).cast("int")
    rain_next = (F.col("wx_precip_next_mm") >= WEATHER_RAIN_MM).cast("int")
    peak = ((F.col("is_weekend") == 0)
            & (F.col("hour_local").between(7, 9) | F.col("hour_local").between(16, 19))).cast("int")
    return (out
            .withColumn("wx_rain_now", rain_now)
            .withColumn("wx_rain_next", rain_next)
            .withColumn("wx_rain_starting", ((F.col("wx_rain_now") == 0) & (F.col("wx_rain_next") == 1)).cast("int"))
            .withColumn("wx_rain_stopping", ((F.col("wx_rain_now") == 1) & (F.col("wx_rain_next") == 0)).cast("int"))
            .withColumn("wx_rain_intensity_mm", F.greatest("wx_precip_now_mm", "wx_precip_next_mm"))
            .withColumn("wx_rain_x_tod_sin", F.col("wx_rain_now") * F.col("tod_sin"))
            .withColumn("wx_rain_x_tod_cos", F.col("wx_rain_now") * F.col("tod_cos"))
            .withColumn("wx_rain_x_peak", F.col("wx_rain_now") * peak)
            .withColumn("wx_forecast_age_min",
                        (F.unix_timestamp(t) - F.unix_timestamp("wx_retrieved_at_utc")) / 60.0))


def weather_coverage(df: DataFrame) -> dict:
    """Share of rows with a forecast, and a hard leakage check (must be 0)."""
    r = df.agg(F.count("*").alias("rows"),
               F.count("wx_retrieved_at_utc").alias("rows_with_forecast"),
               F.sum(F.when(F.col("wx_retrieved_at_utc") > F.col("prediction_time_utc"), 1).otherwise(0))
                .alias("forecast_after_t")).first().asDict()
    r["forecast_after_t"] = int(r["forecast_after_t"] or 0)
    r["share_with_forecast"] = r["rows_with_forecast"] / r["rows"] if r["rows"] else float("nan")
    return r
