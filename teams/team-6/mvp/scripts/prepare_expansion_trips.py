"""Build departure counts and release evidence from official Citi Bike archives."""

import argparse
from collections import Counter
from hashlib import file_digest
import json
from pathlib import Path
import re
from xml.etree import ElementTree
from zipfile import ZipFile

import pandas as pd
import pyarrow.parquet as pq

from fetch_trips import to_utc
from mvp_data import ZONE


OFFICIAL_INDEX = "https://s3.amazonaws.com/tripdata/?list-type=2&prefix=2026"
RAW_FIELDS = ["ride_id", "started_at", "ended_at", "start_station_id", "end_station_id"]
CANONICAL_FIELDS = ["ride_id", "started_at_local", "ended_at_local", "start_station_id", "end_station_id"]
HOURLY_KEYS = ["station_id", "target_hour_utc"]


def sha256(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def official_releases(index):
    xml = ElementTree.parse(index).getroot()
    if xml.findtext("{*}Name") != "tripdata" or xml.findtext("{*}IsTruncated") != "false":
        raise ValueError("Expected a complete listing from the Citi Bike tripdata bucket.")
    releases = {}
    for record in xml.findall("{*}Contents"):
        key = record.findtext("{*}Key")
        name = re.fullmatch(r"(\d{4})(0[1-9]|1[0-2])-citibike-tripdata(?:\.csv)?\.zip", key)
        if name:
            month = f"{name[1]}-{name[2]}"
            if month in releases:
                raise ValueError(f"Multiple official NYC whole-month archives for {month}.")
            releases[month] = {
                "key": key,
                "available_at_utc": pd.Timestamp(record.findtext("{*}LastModified")),
                "etag": record.findtext("{*}ETag").strip('"'),
                "bytes": int(record.findtext("{*}Size")),
            }
    return releases


def known_spill_days(hourly):
    local_day = hourly.target_hour_utc.dt.tz_convert(ZONE).dt.strftime("%Y-%m-%d")
    spills = hourly.loc[hourly.nominal_release.ne(local_day.str[:7]), ["nominal_release", "departures"]]
    return (
        spills.assign(target_date_local=local_day.loc[spills.index])
        .groupby(["target_date_local", "nominal_release"]).departures.sum()
    )


def previous_ride_keys(published, ledger, rides):
    """Read only published ledger files that can contain an older duplicate."""
    ride_ids = rides.ride_id.dropna().unique().tolist()
    if not ride_ids:
        return pd.DataFrame(columns=CANONICAL_FIELDS)
    partitions = set(rides.started_at_local.dt.strftime("%Y-%m-01"))
    tables = []
    for item in ledger:
        if item["partition"] not in partitions or item["status"] != "selected":
            continue
        path = (published / item["path"]).resolve()
        if not path.is_relative_to(published.resolve()) or path.stat().st_size != item["bytes"]:
            raise ValueError(f"Published source metadata mismatch for {path}")
        table = pq.read_table(path, columns=CANONICAL_FIELDS, filters=[("ride_id", "in", ride_ids)])
        if table.num_rows:
            tables.append(table.to_pandas())
    return pd.concat(tables, ignore_index=True) if tables else pd.DataFrame(columns=CANONICAL_FIELDS)


def read_archive_cohort(path, stations):
    cohort = []
    days = Counter()
    members = []
    with ZipFile(path) as archive:
        for entry in archive.infolist():
            if entry.is_dir() or entry.filename.startswith("__MACOSX/"):
                continue
            if not entry.filename.lower().endswith(".csv"):
                raise ValueError(f"Unexpected member in official archive: {entry.filename}")
            members.append({"name": entry.filename, "crc32": f"{entry.CRC:08x}"})
            with archive.open(entry) as stream:
                for chunk in pd.read_csv(stream, usecols=RAW_FIELDS, dtype=str, chunksize=500_000):
                    days.update(chunk.started_at.str[:10].dropna().value_counts().to_dict())
                    matched = chunk.loc[chunk.start_station_id.str.strip().isin(stations)]
                    if len(matched):
                        cohort.append(matched)
    if not members or not cohort:
        raise ValueError(f"No candidate departures found in {path}")
    if any(not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day) for day in days):
        raise ValueError(f"Malformed calendar dates in {path}")
    rides = pd.concat(cohort, ignore_index=True)
    rides["start_station_id"] = rides.start_station_id.str.strip()
    rides["end_station_id"] = rides.end_station_id.str.strip()
    rides["target_hour_utc"] = to_utc(rides.started_at).dt.floor("h")
    rides["started_at_local"] = pd.to_datetime(rides.pop("started_at"), format="mixed", errors="coerce")
    rides["ended_at_local"] = pd.to_datetime(rides.pop("ended_at"), format="mixed", errors="coerce")
    return rides, days, members


def count_new_archive(path, month, stations, first_month, published=None, ledger=(), *, previous_keys=None):
    rides, days, members = read_archive_cohort(path, stations)
    month_days = pd.date_range(f"{month}-01", periods=pd.Period(month).days_in_month)
    if not all(day in days for day in month_days.strftime("%Y-%m-%d")):
        raise ValueError(f"Archive {path} does not have starts on every expected date")

    uncertain = int(rides.target_hour_utc.isna().sum())
    rides = rides.loc[rides.target_hour_utc.notna()].copy()
    target_month = rides.started_at_local.dt.strftime("%Y-%m")
    rides = rides.loc[target_month.ge(first_month)].copy()
    spilling = rides.loc[target_month.ne(month)]
    previous = (
        previous_ride_keys(published, ledger, spilling) if previous_keys is None
        else previous_keys.loc[previous_keys.ride_id.isin(spilling.ride_id), CANONICAL_FIELDS].copy()
    )
    removed = 0
    if not previous.empty:
        previous["ride_id"] = previous.ride_id.astype(str)
        previous["in_earlier_archive"] = True
        matches = spilling.merge(previous.drop_duplicates(CANONICAL_FIELDS), how="left", on=CANONICAL_FIELDS)
        duplicate_spills = matches.loc[matches.in_earlier_archive.eq(True), CANONICAL_FIELDS]
        marked = rides.merge(duplicate_spills.assign(duplicate=True), how="left", on=CANONICAL_FIELDS)
        removed = int(marked.duplicate.eq(True).sum())
        rides = marked.loc[marked.duplicate.ne(True).fillna(True)]
    hourly = (
        rides.rename(columns={"start_station_id": "station_id"})
        .groupby(HOURLY_KEYS).size().rename("departures").reset_index()
        .assign(nominal_release=month)
    )
    month_spills = {day: rows for day, rows in days.items() if not day.startswith(month)}
    return hourly, {
        "csv_members": members,
        "first_local_start_date": min(days),
        "last_local_start_date": max(days),
        "raw_rows_by_start_date": dict(sorted(days.items())),
        "raw_spill_rows_by_start_date": dict(sorted(month_spills.items())),
        "cohort_ambiguous_or_invalid_start_rows_excluded": uncertain,
        "cohort_exact_earlier_duplicates_excluded": removed,
    }


def build(args):
    latest = official_releases(args.release_index)
    cohort_data = json.loads(args.candidate_ids.read_text())
    stations = sorted(set(cohort_data))
    if not stations or any(not isinstance(station, str) for station in stations):
        raise ValueError("Expected a JSON array of string station IDs.")
    manifest_path = args.observed_root / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    ledger = manifest["input_files"]
    windows = {}
    facts = []
    for item in manifest["artifacts"]:
        path = args.observed_root / item["path"]
        month = path.stem
        if item["table"] != "hourly_release" or month < args.first_month:
            continue
        if sha256(path) != item["sha256"]:
            raise ValueError(f"Hourly release checksum mismatch: {path}")
        release = pd.read_parquet(path, columns=["station_id", "id_scheme", "hour_utc", "nominal_release", "departures"])
        release = release.rename(columns={"hour_utc": "target_hour_utc"})
        release.target_hour_utc = pd.to_datetime(release.target_hour_utc, utc=True)
        if len(release) != item["rows"]:
            raise ValueError(f"Hourly release row count mismatch: {path}")
        windows[month] = known_spill_days(release)
        facts.append(release.loc[release.id_scheme.eq("short_name") & release.station_id.isin(stations),
                                 HOURLY_KEYS + ["nominal_release", "departures"]])
    canonical_months = sorted(windows)
    archive_receipts = json.loads(args.archive_checksums.read_text())
    raw_audit = {}
    raw_spills = []
    for path in sorted(args.archive):
        month = path.name[:4] + "-" + path.name[4:6]
        receipt = latest[month]
        if (path.name != receipt["key"] or path.stat().st_size != receipt["bytes"]
                or sha256(path) != archive_receipts[path.name]["sha256"]):
            raise ValueError(f"Archive integrity mismatch: {path}")
        if month in canonical_months:
            raise ValueError(f"Archive already represented by hourly observations: {month}")
        hourly, audit = count_new_archive(path, month, stations, args.first_month, args.published_root, ledger)
        facts.append(hourly)
        for day, count in audit["raw_spill_rows_by_start_date"].items():
            if day[:7] >= args.first_month:
                raw_spills.append((day, month, count))
        raw_audit[month] = dict(audit, **archive_receipts[path.name])
    data_months = sorted(set(canonical_months) | set(raw_audit))

    spill_days = pd.concat(windows.values()).reset_index()
    spill_days = pd.concat([spill_days, pd.DataFrame(
        raw_spills, columns=["target_date_local", "nominal_release", "departures"]
    )], ignore_index=True)
    date_release = spill_days.groupby("target_date_local").nominal_release.agg(set).to_dict()
    daily = []
    monthly = []
    for month in data_months:
        following = str(pd.Period(month) + 1)
        if following not in data_months:
            continue
        days = pd.date_range(f"{month}-01", periods=pd.Period(month).days_in_month)
        dates = days.strftime("%Y-%m-%d")
        suppliers = {month}
        for day in dates:
            contributing = {month} | date_release.get(day, set())
            suppliers.update(contributing)
            daily.append({
                "target_date_local": day,
                "label_available_at_utc": max(latest[m]["available_at_utc"] for m in contributing),
                "supplying_releases": ",".join(sorted(contributing)),
            })
        monthly.append({
            "target_month": month,
            "label_available_at_utc": max(latest[m]["available_at_utc"] for m in suppliers),
            "supplying_releases": ",".join(sorted(suppliers)),
        })

    detail = pd.concat(facts, ignore_index=True)
    counts = detail.groupby(HOURLY_KEYS).departures.sum().reset_index()
    counts["station_id"] = counts.station_id.astype("string")
    if counts.empty or counts.duplicated(HOURLY_KEYS).any() or counts.departures.le(0).any():
        raise ValueError("Expected unique, positive station departure counts.")
    args.output.mkdir(parents=True, exist_ok=True)
    counts.to_parquet(args.output / "observed_departures.parquet", index=False)
    pd.DataFrame(monthly).to_csv(args.output / "release_receipts.csv", index=False)
    pd.DataFrame(daily).to_parquet(args.output / "daily_release_receipts.parquet", index=False)
    counts_by_month = detail.target_hour_utc.dt.tz_convert(ZONE).dt.strftime("%Y-%m")
    report = {
        "official_index_url": OFFICIAL_INDEX,
        "official_index_sha256": sha256(args.release_index),
        "observed_manifest_sha256": sha256(manifest_path),
        "station_ids": stations,
        "latest_published_nyc_month": max(latest),
        "observed_positive_rows": len(counts),
        "observed_departures_by_target_month": detail.groupby(counts_by_month).departures.sum().to_dict(),
        "complete_target_month_receipts": monthly,
        "archive_metadata": latest,
        "new_archives": raw_audit,
        "spill_days": spill_days.to_dict("records"),
        "label_policy": "Only positive departures. Dates without a closed target month require later release checks.",
        "release_policy": (
            "Reconstruct availability from current S3 LastModified of the exact supplying archives. "
            "A target month is closed here only after processing its following nominal release. "
            "Date-specific receipts use the latest archive actually contributing starts to that date; "
            "month-level receipts use the latest supplier across the full month. "
            "The latest published month's positive counts are provisional. No zero counts are inferred."
        ),
    }
    (args.output / "trip_source_audit.json").write_text(json.dumps(report, default=str, indent=2) + "\n")
    print(f"{len(counts):,} positive station-hours, complete target months {monthly[0]['target_month']}–{monthly[-1]['target_month']}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("candidate-ids", "release-index", "archive-checksums", "observed-root", "published-root", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--archive", type=Path, action="append", default=[])
    parser.add_argument("--first-month", default="2026-04")
    build(parser.parse_args())
