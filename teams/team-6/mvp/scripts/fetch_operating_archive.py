"""Download and checksum raw Citi Bike GBFS archives for the operating-hour audit."""

import argparse
import hashlib
import json
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ARCHIVE = "https://data.ctbk.dev/gbfs"


def archive_dates(start, end):
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]


def download(url, path):
    receipt = path.with_name(path.name + ".json")
    if path.exists() and receipt.exists():
        return True
    temp = path.with_name(path.name + ".part")
    for attempt in range(3):
        try:
            request = Request(url, headers={"User-Agent": "CUNY-DATA622 Team 6 station-coverage research"})
            with urlopen(request, timeout=40) as response, temp.open("wb") as output:
                shutil.copyfileobj(response, output)
                details = {
                    "url": url,
                    "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
                    "etag": response.headers.get("ETag"),
                    "last_modified": response.headers.get("Last-Modified"),
                    "bytes": output.tell(),
                }
                expected = response.headers.get("Content-Length")
                if expected is not None and int(expected) != details["bytes"]:
                    raise ValueError(f"Incomplete response for {url}.")
            with temp.open("rb") as source:
                details["sha256"] = hashlib.file_digest(source, "sha256").hexdigest()
            temp.replace(path)
            receipt.write_text(json.dumps(details, indent=2) + "\n")
            return True
        except HTTPError as error:
            if error.code == 404:
                print(f"Missing archive object {url}", flush=True)
                return False
            if error.code < 500 and error.code != 429:
                raise
            if attempt == 2:
                raise
            retry_after = error.headers.get("Retry-After", "")
            time.sleep(int(retry_after) if retry_after.isdigit() else 2 ** (attempt + 1))
        except (OSError, URLError, ValueError):
            if attempt == 2:
                raise
            time.sleep(2 ** (attempt + 1))
    return False


def fetch_day(day, output):
    status = download(f"{ARCHIVE}/status/{day}.parquet", output / f"status-{day}.parquet")
    info = download(f"{ARCHIVE}/info/{day}.json", output / f"info-{day}.json")
    return day, status and info


def fetch_archive(output, start, end, workers):
    output.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for day, complete in pool.map(lambda target: fetch_day(target, output), archive_dates(start, end)):
            print(f"{day} {'complete' if complete else 'missing'}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    fetch = subcommands.add_parser("fetch", help="Download and checksum raw status and information partitions")
    fetch.add_argument("raw_root", type=Path)
    fetch.add_argument("--start", type=date.fromisoformat, required=True)
    fetch.add_argument("--end", type=date.fromisoformat, required=True)
    fetch.add_argument("--workers", type=int, default=3)
    args = parser.parse_args()
    if args.end < args.start:
        parser.error("--end must be on or after --start")
    fetch_archive(args.raw_root, args.start, args.end, args.workers)


if __name__ == "__main__":
    main()
