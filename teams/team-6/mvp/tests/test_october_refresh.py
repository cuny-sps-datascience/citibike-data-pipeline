import sys
from pathlib import Path
from zipfile import ZipFile

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from prepare_expansion_trips import count_new_archive
from refresh_october_panel import apply_october_release


def test_following_zip_deduplicates_spills_and_keeps_unsupported_counts_unknown(tmp_path):
    fields = ["ride_id", "started_at", "ended_at", "start_station_id", "end_station_id"]
    dates = pd.date_range("2026-11-01", "2026-11-30").strftime("%Y-%m-%d")
    duplicates = ["duplicate", "2026-10-31 12:07:00", "2026-10-31 12:12:00", "5137.11", "0002"]
    unique = ["new", "2026-10-31 12:09:00", "2026-10-31 12:15:00", "5137.11", "0002"]
    canonical = pd.DataFrame([duplicates], columns=fields).rename(columns={
        "started_at": "started_at_local", "ended_at": "ended_at_local",
    })
    for column in ("started_at_local", "ended_at_local"):
        canonical[column] = pd.to_datetime(canonical[column])
    archive = tmp_path / "202611-citibike-tripdata.zip"
    november = [[str(i), f"{day} 12:05:00", f"{day} 12:10:00", "5137.11", "0002"]
                for i, day in enumerate(dates)]
    with ZipFile(archive, "w") as output:
        output.writestr("trips.csv", pd.DataFrame([*november, duplicates, unique], columns=fields).to_csv(index=False))
    counts, audit = count_new_archive(archive, "2026-11", ["5137.11"], "2026-10", previous_keys=canonical)
    assert audit["raw_spill_rows_by_start_date"] == {"2026-10-31": 2}
    assert audit["cohort_exact_earlier_duplicates_excluded"] == 1

    targets = pd.date_range("2026-10-31T16:00:00Z", periods=3, freq="h")
    frame = pd.DataFrame({
        "station_id": "5137.11", "target_hour_utc": targets, "target_date_local": "2026-10-31",
        "departures": pd.NA, "label_eligible": False, "supported_zero": False,
        "label_available_at_utc": pd.Series(pd.NaT, index=range(3), dtype="datetime64[ns, UTC]"),
        "supplying_releases": pd.NA, "operation_verified_at_utc": [targets[1], targets[2], pd.NaT],
        "weather_eligible": True, "inventory_eligible": False, "matched": False, "matched_inventory": False,
    })
    positive = pd.DataFrame({"station_id": ["5137.11"], "target_hour_utc": targets[:1], "departures": [1]})
    released = pd.Timestamp("2026-12-07T00:00:00Z")
    _, october = apply_october_release(frame, positive, counts, released)
    assert october.departures.tolist() == [2, 0, pd.NA]
    assert october.matched.tolist() == [True, True, False]
    assert october.label_available_at_utc.eq(released).all()
