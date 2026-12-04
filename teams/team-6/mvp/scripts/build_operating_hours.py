"""Build conservative hour labels and pre-issue features from the raw GBFS archive."""

import argparse
import hashlib
import json
from datetime import date, timedelta
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

MAX_POLL_GAP = 300
MAX_FEED_AGE = 300
MAX_STATION_AGE = 900
MAX_RELOCATION_METERS = 25
ISSUE_LEAD = 65 * 60
HOUR = 60 * 60
STATUS_COLUMNS = [
    "station_id", "polled_at", "ts", "last_reported", "is_installed", "is_renting",
    "num_bikes_available", "num_docks_available",
]
HOUR_KEY = ["station_id", "target_hour_utc"]
OPERATION_COLUMNS = [*HOUR_KEY, "operation_verified_at_utc"]
INVENTORY_COLUMNS = [
    *HOUR_KEY, "issue_cutoff_utc", "observed_at_utc", "last_reported_utc",
    "num_bikes_available", "num_docks_available", "capacity",
]
STOCK_COLUMNS = ["num_bikes_available", "num_docks_available"]
INVENTORY_FRACTIONS = ["bike_fraction", "dock_fraction"]
INVENTORY_LAGS = (5, 30)
INVENTORY_RATES = [f"{stock}_change_per_min_{lag}m" for lag in INVENTORY_LAGS for stock in ("bike", "dock")]


def checked_archive(path):
    if not path.exists():
        return False
    receipt = json.loads(path.with_name(path.name + ".json").read_text())
    with path.open("rb") as source:
        checksum = hashlib.file_digest(source, "sha256").hexdigest()
    if receipt["bytes"] != path.stat().st_size or receipt["sha256"] != checksum:
        raise ValueError(f"Archive checksum mismatch: {path}.")
    return True


def distance_meters(lat1, lon1, lat2, lon2):
    latitude_scale = np.cos(np.radians((lat1 + lat2) / 2))
    return 111_195 * np.hypot(lat2 - lat1, (lon2 - lon1) * latitude_scale)


def read_identity(path, candidates):
    payload = json.loads(path.read_text())
    stations = pd.DataFrame(payload["data"]["stations"]).rename(
        columns={"station_id": "station_uuid", "short_name": "station_id"}
    )
    stations = stations[
        ~stations.duplicated("station_uuid", keep=False)
        & ~stations.duplicated("station_id", keep=False)
    ]
    joined = candidates.merge(stations, on=["station_id", "station_uuid"], validate="one_to_one")
    close = distance_meters(
        joined.station_latitude, joined.station_longitude, joined.lat, joined.lon
    ).le(MAX_RELOCATION_METERS)
    return joined.loc[close, ["station_uuid", "station_id", "lat", "lon", "capacity"]].assign(
        info_reported_at=payload["last_updated"]
    )


def fresh_inventory(polls, positions, cutoffs, good):
    """Index the latest valid snapshot at or before each cutoff, with -1 for unknown."""
    preceding = np.flatnonzero(positions >= 0)
    indices = positions[preceding]
    selected = polls.iloc[indices]
    ages = cutoffs[preceding]
    eligible = (
        good[indices]
        & (ages - selected.polled_at.to_numpy() <= MAX_POLL_GAP)
        & (ages - selected.ts.to_numpy() <= MAX_FEED_AGE)
        & (ages - selected.last_reported.to_numpy() <= MAX_STATION_AGE)
        & selected[STOCK_COLUMNS].ge(0).fillna(False).all(axis=1).to_numpy()
    )
    result = np.full(len(cutoffs), -1, dtype=int)
    result[preceding[eligible]] = indices[eligible]
    return result


def inventory_history(polls, selected, cutoffs, good, bad_prefix):
    times = polls.polled_at.to_numpy()
    capacity = polls.capacity.to_numpy(dtype=float, na_value=np.nan)
    stocks = polls[STOCK_COLUMNS].to_numpy(dtype=float, na_value=np.nan)
    # Capacity can be lower than bikes plus docks on some GBFS reports. Keep
    # the measured ratios and expose this condition in the verified artifact.
    current_capacity = capacity[selected]
    fractions = stocks[selected] / np.where(current_capacity > 0, current_capacity, np.nan)[:, None]
    fields = dict(zip(INVENTORY_FRACTIONS, fractions.T))
    fields["stock_exceeds_capacity"] = (current_capacity > 0) & (stocks[selected].sum(axis=1) > current_capacity)
    for lag in INVENTORY_LAGS:
        before = cutoffs - 60 * lag
        candidates = np.searchsorted(times, before, side="right") - 1
        prior = fresh_inventory(polls, candidates, before, good)
        gap = times[selected] - times[prior]
        eligible = (
            (prior >= 0) & (gap > 0)
            & (bad_prefix[selected] == bad_prefix[prior])
            & (capacity[prior] == current_capacity)
        )
        rate = (stocks[selected] - stocks[prior]) / np.where(eligible, gap / 60, np.nan)[:, None]
        fields.update({f"{stock}_change_per_min_{lag}m": values for stock, values in zip(("bike", "dock"), rate.T)})
    return fields


def station_hours(polls, starts, *, extended_inventory=False):
    ordered = polls.sort_values("polled_at").drop_duplicates()
    times = ordered.polled_at.to_numpy()
    gap = np.diff(times)
    good = (
        ordered.is_installed.eq(1) & ordered.is_renting.eq(1)
        & ordered.polled_at.sub(ordered.ts).between(0, MAX_FEED_AGE)
        & ordered.polled_at.sub(ordered.last_reported).between(0, MAX_STATION_AGE)
        & ordered.last_reported.le(ordered.ts)
        & ordered.info_reported_at.le(ordered.polled_at)
        & ~ordered.polled_at.duplicated(keep=False)
    ).fillna(False).to_numpy()
    lat, lon = ordered.lat.to_numpy(), ordered.lon.to_numpy()
    stationary = distance_meters(lat[:-1], lon[:-1], lat[1:], lon[1:]) <= MAX_RELOCATION_METERS
    supported = good[:-1] & good[1:] & (gap > 0) & (gap <= MAX_POLL_GAP) & stationary
    bad_prefix = np.r_[0, np.cumsum(~supported)]
    opening = np.searchsorted(times, starts, side="right") - 1
    closing = np.searchsorted(times, starts + HOUR, side="left")
    bounded = (opening >= 0) & (closing < len(times))
    valid_hours = np.flatnonzero(bounded)
    valid_hours = valid_hours[bad_prefix[opening[valid_hours]] == bad_prefix[closing[valid_hours]]]
    operating = pd.DataFrame({
        "target_hour_utc": starts[valid_hours], "operation_verified_at_utc": times[closing[valid_hours]],
    })

    cutoffs = starts - ISSUE_LEAD
    positions = np.searchsorted(times, cutoffs, side="right") - 1
    positions = fresh_inventory(ordered, positions, cutoffs, good)
    eligible = positions >= 0
    selected = positions[eligible]
    inventory = ordered.iloc[selected][[
        "polled_at", "last_reported", *STOCK_COLUMNS, "capacity",
    ]].rename(columns={"polled_at": "observed_at_utc", "last_reported": "last_reported_utc"})
    history = inventory_history(ordered, selected, cutoffs[eligible], good, bad_prefix) if extended_inventory else {}
    return operating, inventory.assign(
        target_hour_utc=starts[eligible], issue_cutoff_utc=cutoffs[eligible], **history,
    )


def write_parquet(table, path):
    output = path.with_suffix(".tmp")
    table.to_parquet(output, index=False)
    output.replace(path)


def build(raw_root, candidate_path, output, start, end, *, extended_inventory=False):
    candidates = pd.read_csv(candidate_path, dtype={"station_id": str, "station_uuid": str})
    if candidates.empty or candidates[["station_id", "station_uuid"]].isna().any().any() or any(
        candidates[key].duplicated().any() for key in ("station_id", "station_uuid")
    ):
        raise ValueError("Expected one nonempty pinned station UUID per unique trip station ID.")
    uuids = candidates.station_uuid.tolist()
    used_files = set()

    @lru_cache(maxsize=5)
    def read_status(day):
        path = raw_root / f"status-{day}.parquet"
        if not checked_archive(path):
            return pd.DataFrame()
        used_files.add(path.name)
        source = ds.dataset(path, format="parquet")
        return source.to_table(
            columns=STATUS_COLUMNS, filter=ds.field("station_id").isin(uuids)
        ).rename_columns(["station_uuid", *STATUS_COLUMNS[1:]]).to_pandas()

    @lru_cache(maxsize=5)
    def read_info(day):
        path = raw_root / f"info-{day}.json"
        if not checked_archive(path):
            return pd.DataFrame()
        used_files.add(path.name)
        return read_identity(path, candidates)

    output.mkdir(parents=True, exist_ok=True)
    op_parts, inventory_parts = [], []
    one_day = timedelta(days=1)
    for target_day in pd.date_range(start, end, freq="D"):
        day = target_day.date()
        date_window = [day - one_day, day, day + one_day]
        statuses = [read_status(source_day) for source_day in date_window]
        if all(part.empty for part in statuses):
            continue
        polls = pd.concat(statuses, ignore_index=True).dropna(subset=["polled_at"])
        polls["poll_day"] = pd.to_datetime(polls.polled_at, unit="s", utc=True).dt.date
        identities = [
            read_info(source_day).assign(poll_day=source_day) for source_day in date_window
        ]
        if all(part.empty for part in identities):
            continue
        polls = polls.merge(pd.concat(identities, ignore_index=True), on=["station_uuid", "poll_day"])
        midnight = int(target_day.tz_localize("UTC").timestamp())
        starts = midnight + HOUR * np.arange(24)
        for station, frame in polls.groupby("station_id"):
            operation, inventory = station_hours(frame, starts, extended_inventory=extended_inventory)
            op_parts.append(operation.assign(station_id=station))
            inventory_parts.append(inventory.assign(station_id=station))

    evidence = combine(op_parts, OPERATION_COLUMNS)
    inventory = combine(inventory_parts, INVENTORY_COLUMNS)
    if extended_inventory:
        extended = combine(inventory_parts, [
            *INVENTORY_COLUMNS, *INVENTORY_FRACTIONS, "stock_exceeds_capacity", *INVENTORY_RATES,
        ])
        write_parquet(extended, output / "inventory_extended.parquet")
    coverage = candidates[["station_id", "station_name"]].copy()
    coverage["requested_hours"] = (end - start).days * 24 + 24
    for key, table in (("supported_hours", evidence), ("inventory_hours", inventory)):
        coverage[key] = coverage.station_id.map(table.station_id.value_counts()).fillna(0).astype(int)
    coverage["unknown_hours"] = coverage.requested_hours - coverage.supported_hours
    for month, table in evidence.groupby(evidence.target_hour_utc.dt.strftime("%Y-%m")):
        write_parquet(table, output / f"operating_hours-{month}.parquet")
    for month, table in inventory.groupby(inventory.target_hour_utc.dt.strftime("%Y-%m")):
        write_parquet(table, output / f"inventory_features-{month}.parquet")
    write_parquet(evidence, output / "operating_hours.parquet")
    write_parquet(inventory, output / "inventory_features.parquet")
    coverage.to_csv(output / "coverage.csv", index=False)
    report = {
        "utc_dates": [str(start), str(end)],
        "stations": len(candidates),
        "supported_hours": len(evidence),
        "inventory_hours": len(inventory),
        "unknown_hours": int(coverage.unknown_hours.sum()),
        "maximum_poll_gap_seconds": MAX_POLL_GAP,
        "maximum_feed_age_seconds": MAX_FEED_AGE,
        "maximum_station_report_age_seconds": MAX_STATION_AGE,
        "maximum_coordinate_difference_meters": MAX_RELOCATION_METERS,
        "inventory_cutoff_before_target_seconds": ISSUE_LEAD,
        "archive_files": sorted(used_files),
    }
    (output / "operating_audit.json").write_text(json.dumps(report, indent=2) + "\n")
    print({key: value for key, value in report.items() if key != "archive_files"}, flush=True)


def combine(parts, columns):
    table = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=columns)
    table = table[columns].sort_values(HOUR_KEY, ignore_index=True)
    if table.duplicated(HOUR_KEY).any():
        raise ValueError("Each station and hour must have one archived record.")
    for column in columns:
        if column.endswith("_utc"):
            table[column] = pd.to_datetime(table[column], unit="s", utc=True)
    for column in ("num_bikes_available", "num_docks_available", "capacity"):
        if column in table:
            table[column] = table[column].astype("Int64")
    return table


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw_root", type=Path)
    parser.add_argument("candidates", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--extended-inventory", action="store_true")
    args = parser.parse_args()
    if args.end < args.start:
        parser.error("--end must be on or after --start")
    build(args.raw_root, args.candidates, args.output, args.start, args.end,
          extended_inventory=args.extended_inventory)
