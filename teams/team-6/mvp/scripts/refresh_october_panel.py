"""Close the frozen October 2026 evaluation after verifying the following NYC ZIP."""

import argparse
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

import pandas as pd

from build_expansion_panel import station_month_coverage, with_verified_counts
from mvp_data import TARGET, ZONE
from prepare_expansion_trips import CANONICAL_FIELDS, HOURLY_KEYS, count_new_archive, read_archive_cohort, sha256

TARGET_MONTH = "2026-10"
FOLLOWING_MONTH = "2026-11"


def month_rows(rows):
    return rows.loc[rows.target_hour_utc.dt.tz_convert(ZONE).dt.strftime("%Y-%m").eq(TARGET_MONTH)]


def october_seed(archive, prior_source, prepared_panel, output):
    """Extract the compact October identity keys and reconcile provisional counts."""
    audit = json.loads((prior_source / "trip_source_audit.json").read_text())
    october = audit["archive_metadata"][TARGET_MONTH]
    expected_hash = audit["new_archives"][TARGET_MONTH]["sha256"]
    lookup = pd.read_parquet(prepared_panel / "station_map.parquet", columns=["station_id"])
    if archive.name != october["key"] or archive.stat().st_size != october["bytes"] or sha256(archive) != expected_hash:
        raise ValueError("The October ZIP does not match the previously audited trip source.")
    if any(entry["target_date_local"].startswith(TARGET_MONTH) for entry in audit["spill_days"]):
        raise ValueError("The prior audit includes October starts from an earlier supplying archive.")
    rides, _, _ = read_archive_cohort(archive, lookup.station_id.astype(str).tolist())
    rides = month_rows(rides)
    counts = rides.rename(columns={"start_station_id": "station_id"}).groupby(HOURLY_KEYS).size()
    confirmed = month_rows(pd.read_parquet(prior_source / "observed_departures.parquet"))
    expected = confirmed.assign(station_id=confirmed.station_id.astype(str)).set_index(HOURLY_KEYS)[TARGET].sort_index()
    pd.testing.assert_series_equal(counts, expected, check_names=False, check_index_type=False, check_dtype=False)
    output.mkdir(parents=True, exist_ok=False)
    confirmed.to_parquet(output / "october_positive_counts.parquet", index=False)
    rides[CANONICAL_FIELDS].drop_duplicates().to_parquet(output / "october_ride_keys.parquet", index=False)
    files = sorted(output.glob("*.parquet"))
    (output / "seed.json").write_text(json.dumps({
        "target_month": TARGET_MONTH, "october_archive_sha256": expected_hash,
        "available_at_utc": pd.Timestamp(october["available_at_utc"]).isoformat(),
        "station_count": len(lookup), "files": {file.name: sha256(file) for file in files},
    }, indent=2) + "\n")


def apply_october_release(frame, positive, november, verified_at):
    october = month_rows(frame).drop(columns=[
        TARGET, "label_eligible", "supported_zero", "label_available_at_utc", "supplying_releases",
    ])
    if october.empty or month_rows(frame).label_eligible.any():
        raise ValueError("The baseline must have the complete, as-yet unreleased October grid.")
    counts = pd.concat([positive, month_rows(november)], ignore_index=True)
    counts["station_id"] = counts.station_id.astype(str)
    counts = counts.groupby(HOURLY_KEYS, as_index=False)[TARGET].sum()
    receipts = pd.DataFrame({
        "target_date_local": sorted(october.target_date_local.unique()),
        "label_available_at_utc": verified_at, "supplying_releases": f"{TARGET_MONTH},{FOLLOWING_MONTH}",
    })
    october = with_verified_counts(october, counts, receipts)
    october["supported_zero"] = october[TARGET].eq(0).fillna(False)
    october["matched"] = october.label_eligible & october.weather_eligible
    october["matched_inventory"] = october.matched & october.inventory_eligible
    dates = frame.target_hour_utc.dt.tz_convert(ZONE).dt.strftime("%Y-%m")
    return pd.concat([frame.loc[dates.ne(TARGET_MONTH)], october[frame.columns]], ignore_index=True), october


def prepare_october_panel(base, seed_directory, archive, output):
    """Publish the new prepared manifest only after all released rows are written."""
    seed = json.loads((seed_directory / "seed.json").read_text())
    for name, expected in seed["files"].items():
        if sha256(seed_directory / name) != expected:
            raise ValueError(f"Frozen October seed checksum mismatch in {name}.")
    base_manifest = json.loads((base / "manifest.json").read_text())
    stations = pd.read_parquet(base / "station_map.parquet")
    if seed["station_count"] != len(stations) or sorted(base_manifest["stations"]) != sorted(stations.station_id):
        raise ValueError("The seeded October cohort does not match the pinned panel.")
    receipt_time = max(pd.Timestamp(seed["available_at_utc"]), pd.Timestamp(archive["release_at_utc"]))
    if archive["target_month"] != FOLLOWING_MONTH or receipt_time.tzinfo is None:
        raise ValueError("October maturity requires the official November archive and UTC provenance.")
    frame = pd.read_parquet(base / "prepared_frame.parquet")
    positive = pd.read_parquet(seed_directory / "october_positive_counts.parquet")
    prior = pd.read_parquet(seed_directory / "october_ride_keys.parquet")
    with TemporaryDirectory() as scratch:
        local = Path(scratch) / archive["key"]
        shutil.copyfile(archive["archive_path"], local)
        if sha256(local) != archive["sha256"]:
            raise ValueError("The staged November ZIP failed checksum readback.")
        november, audit = count_new_archive(
            local, FOLLOWING_MONTH, stations.station_id.tolist(), TARGET_MONTH, previous_keys=prior,
        )
    frame, october = apply_october_release(frame, positive, november, receipt_time)
    if not october.matched.any() or october.loc[october.matched, "station_id"].nunique() != len(stations):
        raise ValueError("October needs released weather-matched labels for the complete pinned cohort.")
    coverage = station_month_coverage(frame).assign(selected=True)
    output.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(output / "prepared_frame.parquet", index=False)
    shutil.copyfile(base / "station_map.parquet", output / "station_map.parquet")
    coverage.to_csv(output / "coverage.csv", index=False)
    (output / "manifest.json").write_text(json.dumps({
        **base_manifest, "weekly_refresh": TARGET_MONTH, "released_labels": int(frame.label_eligible.sum()),
        "released_zeros": int(frame.supported_zero.sum()), "matched_rows": int(frame.matched.sum()),
        "inventory_matched_rows": int(frame.matched_inventory.sum()),
        "october_matched_rows": int(october.matched.sum()), "october_label_receipt_utc": receipt_time.isoformat(),
        "november_archive_sha256": archive["sha256"], "november_source_audit": audit,
    }, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("archive", "prior_source", "prepared_panel", "output"):
        parser.add_argument(name, type=Path)
    october_seed(**vars(parser.parse_args()))
