"""Extend the station-expansion weather panel with archived ECMWF forecasts."""

import argparse
import hashlib
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from live_weather import FIELDS
from mvp_data import ISSUE_CUTOFF, MVP_ROOT, WEATHER_FEATURES, ZONE

ENDPOINT = "https://single-runs-api.open-meteo.com/v1/forecast"
HANDOFF_MANIFEST_SHA = "724e79d8651716ba8049a16405d46ab047bf567e8d374331945d3e28000f7f49"
RUN_DELAY = pd.Timedelta(hours=7)
SOURCE_LEAD = pd.Timedelta(hours=2)
RUN_PERIOD = pd.Timedelta(hours=6)
KEY = ["weather_request_class", "target_hour_utc"]
UNITS = {field: unit for field, (_, unit) in FIELDS.items()}
REQUEST_INTERVAL_SECONDS = 0.8


def day_start_utc(day):
    return pd.Timestamp(day).tz_localize(ZONE).tz_convert("UTC")


def read_handoff(root, grids, start):
    manifest_file = root / "transfer_manifest.json"
    if hashlib.sha256(manifest_file.read_bytes()).hexdigest() != HANDOFF_MANIFEST_SHA:
        raise ValueError("The weather handoff manifest does not match Team 6's verified release.")
    manifest = json.loads(manifest_file.read_text())
    folder = manifest["datasets"]["weather_classes"]["path"]
    records = [entry for entry in manifest["files"] if entry["path"].startswith(folder + "/")]
    if not records:
        raise ValueError("The weather handoff has no weather-class files.")
    paths = []
    for record in records:
        path = root / record["path"]
        with path.open("rb") as source:
            if hashlib.file_digest(source, "sha256").hexdigest() != record["sha256"]:
                raise ValueError(f"Weather handoff checksum mismatch: {path.name}")
        paths.append(str(path))
    frame = ds.dataset(paths, format="parquet").to_table(
        columns=[*KEY, "forecast_origin_utc", "selected_model_run_utc", "selected_run_available_utc",
                 "weather_forecast_has_missing", "selected_weather_source", *WEATHER_FEATURES],
        filter=(ds.field("forecast_horizon") == 2)
        & ds.field("weather_request_class").isin(grids.weather_request_class.tolist())
        & (ds.field("target_hour_utc") >= start.tz_localize(None).to_pydatetime()),
    ).to_pandas()
    frame = frame.rename(columns={"forecast_origin_utc": "weather_source_origin_utc"})
    for field in ("target_hour_utc", "weather_source_origin_utc", "selected_model_run_utc", "selected_run_available_utc"):
        frame[field] = pd.to_datetime(frame[field], utc=True)
    if frame.duplicated(KEY).any():
        raise ValueError("The Team 6 handoff has duplicate weather class and target-hour keys.")
    if not frame.selected_run_available_utc.sub(frame.selected_model_run_utc).dropna().eq(RUN_DELAY).all():
        raise ValueError("The weather handoff uses an unexpected availability delay.")
    return frame.assign(weather_source="team6_weather_handoff", weather_retrieved_at_utc=pd.NaT)


def parse_run(response, run, ids, retrieved):
    if not isinstance(response, list) or len(response) != len(ids):
        raise ValueError(f"Unexpected location count from Open-Meteo for {run}.")
    by_grid = []
    for position, (location, weather_class) in enumerate(zip(response, ids)):
        if (location.get("location_id", 0) != position or location["utc_offset_seconds"] != 0
                or any(location["hourly_units"].get(field) != unit for field, unit in UNITS.items())):
            raise ValueError(f"Unexpected grid ordering, units or timezone for {run}.")
        hourly = location["hourly"]
        targets = pd.to_datetime(hourly["time"], utc=True)
        if not targets.equals(pd.date_range(start=run, periods=len(targets), freq="h")):
            raise ValueError(f"Unexpected hourly forecast timestamps for {run}.")
        by_grid.append(pd.DataFrame({
            "weather_request_class": weather_class,
            "target_hour_utc": targets,
            **{field: hourly[name] for name, (field, _) in FIELDS.items()},
        }))
    return pd.concat(by_grid, ignore_index=True).assign(
        selected_model_run_utc=run,
        selected_run_available_utc=run + RUN_DELAY,
        weather_source="open_meteo_ecmwf_ifs_single_runs",
        weather_retrieved_at_utc=retrieved,
    )


def fetch_runs(grids, runs, cache):
    cache.mkdir(exist_ok=True)
    ids = grids.weather_request_class.tolist()
    options = {
        "latitude": ",".join(grids.request_latitude.astype(str)),
        "longitude": ",".join(grids.request_longitude.astype(str)),
        "models": "ecmwf_ifs",
        "hourly": ",".join(UNITS),
        "timezone": "GMT",
        "temperature_unit": "fahrenheit",
        "wind_speed_unit": "mph",
        "precipitation_unit": "inch",
        "forecast_days": 2,
    }
    lock = threading.Lock()
    next_request = time.monotonic()

    def fetch(run):
        nonlocal next_request
        query = urlencode({**options, "run": run.strftime("%Y-%m-%dT%H:%M")})
        query_id = hashlib.sha256(query.encode()).hexdigest()[:12]
        path = cache / f"{run:%Y%m%dT%H%MZ}-{query_id}.json"
        if path.exists():
            stored = json.loads(path.read_text())
            return parse_run(stored["response"], run, ids, pd.Timestamp(stored["retrieved_at"]))
        for attempt in range(3):
            with lock:
                time.sleep(max(0, next_request - time.monotonic()))
                next_request = time.monotonic() + REQUEST_INTERVAL_SECONDS
            try:
                with urlopen(f"{ENDPOINT}?{query}", timeout=20) as source:
                    response = json.load(source)
                break
            except HTTPError as exc:
                if exc.code < 500 or attempt == 2:
                    raise
            except (URLError, TimeoutError):
                if attempt == 2:
                    raise
            time.sleep(2 ** attempt)
        retrieved = pd.Timestamp.now(tz="UTC")
        parsed = parse_run(response, run, ids, retrieved)
        partial = path.with_suffix(".tmp")
        partial.write_text(json.dumps({"retrieved_at": retrieved.isoformat(), "response": response}))
        partial.replace(path)
        return parsed

    frames = []
    problems = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        for index in range(0, len(runs), 4):
            batch = runs[index:index + 4]
            futures = [pool.submit(fetch, run) for run in batch]
            throttled = False
            for run, result in zip(batch, futures):
                try:
                    frames.append(result.result())
                except (URLError, TimeoutError, ValueError, KeyError) as exc:
                    problems.append({"model_run_utc": run.isoformat(), "error": str(exc)})
                    throttled |= getattr(exc, "code", None) in {401, 403, 429}
            if throttled:
                break
            if (index + len(batch)) % 40 == 0:
                print(f"Parsed {len(frames)} of {len(runs)} archived ECMWF runs ({len(problems)} failed).", flush=True)
    return frames, problems


def select_extension(frames, start, end):
    forecast = pd.concat(frames, ignore_index=True)
    forecast["weather_source_origin_utc"] = forecast.target_hour_utc - SOURCE_LEAD
    forecast = forecast.loc[
        forecast.target_hour_utc.ge(start) & forecast.target_hour_utc.lt(end)
        & forecast.selected_run_available_utc.le(forecast.weather_source_origin_utc)
        & np.isfinite(forecast[WEATHER_FEATURES].astype(float)).all(axis=1)
    ].sort_values("selected_model_run_utc").drop_duplicates(KEY, keep="last")
    fallback = forecast.selected_model_run_utc.lt((forecast.weather_source_origin_utc - RUN_DELAY).dt.floor("6h"))
    forecast["selected_weather_source"] = np.where(fallback, "older_archived_run", "latest_available_archived_run")
    return forecast.assign(weather_forecast_has_missing=False)


def build_weather(handoff_root, grids_path, output, start, end):
    grids = pd.read_csv(grids_path).sort_values("weather_request_class")
    if grids.weather_request_class.duplicated().any():
        raise ValueError("Weather request classes must be unique.")
    output.mkdir(parents=True, exist_ok=True)
    frame = read_handoff(handoff_root, grids, start)
    first_new = max(start, frame.target_hour_utc.max() + pd.Timedelta(hours=1)) if len(frame) else start
    problems = []
    overlap = {"matching_run_class_hours": 0}
    if first_new < end:
        runs = pd.date_range(
            (first_new - SOURCE_LEAD - RUN_DELAY).floor("6h") - RUN_PERIOD,
            (end - SOURCE_LEAD - RUN_DELAY).floor("6h"),
            freq="6h",
        )
        extension, problems = fetch_runs(grids, runs, output / "open_meteo_single_runs")
        if extension:
            forecasts = select_extension(extension, first_new - 2 * RUN_PERIOD, end)
            common = frame.loc[~frame.weather_forecast_has_missing].merge(
                forecasts, on=[*KEY, "selected_model_run_utc"], suffixes=("_handoff", "_api"),
            )
            if len(common):
                differences = {
                    name: float(common[f"{name}_handoff"].sub(common[f"{name}_api"]).abs().max())
                    for name in WEATHER_FEATURES
                }
                if not all(np.isfinite(value) and value <= 0.0001 for value in differences.values()):
                    raise ValueError("The weather handoff and API disagree on overlapping model runs.")
                overlap = {"matching_run_class_hours": len(common), "maximum_absolute_differences": differences}
            new_rows = forecasts.loc[forecasts.target_hour_utc.ge(first_new)]
            if frame.empty:
                frame = new_rows
            else:
                frame = pd.concat([frame, new_rows], ignore_index=True)
    index = pd.MultiIndex.from_product(
        [grids.weather_request_class, pd.date_range(start, end, freq="h", inclusive="left")], names=KEY,
    )
    frame = frame.set_index(KEY).reindex(index).reset_index()
    frame["weather_eligible"] = (
        frame.selected_run_available_utc.lt(frame.target_hour_utc - pd.Timedelta(hours=1) - ISSUE_CUTOFF)
        & frame.weather_source_origin_utc.eq(frame.target_hour_utc - SOURCE_LEAD)
        & frame.weather_forecast_has_missing.eq(False)
        & np.isfinite(frame[WEATHER_FEATURES].astype(float)).all(axis=1)
    )
    frame["weather_availability_assumed"] = frame.selected_run_available_utc.notna()
    frame["weather_retrieved_at_utc"] = pd.to_datetime(frame.weather_retrieved_at_utc, utc=True)
    coverage = frame.assign(month=frame.target_hour_utc.dt.tz_convert(ZONE).dt.strftime("%Y-%m")).groupby("month").agg(
        grid_hours=("weather_eligible", "size"), eligible_grid_hours=("weather_eligible", "sum"),
        source_rows=("weather_source", "count"),
    ).reset_index()
    report = {
        "panel_start_utc": start.isoformat(), "panel_end_utc_exclusive": end.isoformat(),
        "availability_lag_hours_assumed": RUN_DELAY.total_seconds() / 3600,
        "source_forecast_horizon_hours": 2, "team6_weather_handoff_sha256": HANDOFF_MANIFEST_SHA,
        "request_grid_sha256": hashlib.sha256(grids_path.read_bytes()).hexdigest(),
        "open_meteo_attribution": "Open-Meteo Single Runs API, ECMWF IFS HRES, CC BY 4.0",
        "open_meteo_documentation": "https://open-meteo.com/en/docs/single-runs-api",
        "handoff_api_overlap": overlap,
        "coverage_by_target_local_month": coverage.to_dict(orient="records"),
        "sources": {name: int(count) for name, count in frame.weather_source.value_counts().items()},
        "run_download_errors": problems,
    }
    intermediate = output / "forecast_weather.tmp"
    frame.to_parquet(intermediate, index=False)
    intermediate.replace(output / "forecast_weather.parquet")
    (output / "weather_audit.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    if problems:
        raise SystemExit("Weather archive requests failed. Available rows and audit were saved for inspection.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("handoff_root", type=Path, help="Extracted verified Team 6 weather handoff")
    parser.add_argument("output", type=Path)
    parser.add_argument("--grids", type=Path, default=MVP_ROOT / "data" / "weather_request_locations.csv")
    parser.add_argument("--start", default="2026-04-07", help="First New York date")
    parser.add_argument("--end-exclusive", required=True, help="Exclusive New York date")
    args = parser.parse_args()
    start, end = day_start_utc(args.start), day_start_utc(args.end_exclusive)
    if start >= end:
        parser.error("--start must precede --end-exclusive")
    build_weather(args.handoff_root, args.grids, args.output, start, end)


if __name__ == "__main__":
    main()
