"""Watch one official NYC trip month and stage the archive after integrity checks."""

import argparse
from base64 import b64encode
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from hashlib import sha256 as digest
from http.client import IncompleteRead
import json
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from uuid import uuid4
from zipfile import ZipFile

from fetch_trips import BASE
from prepare_expansion_trips import official_releases, sha256


BLOCK_BYTES = 4 * 1024 * 1024
USER_AGENT = "CUNY-DATA622 Team 6 monthly release archive"


def retry(action):
    for attempt in range(3):
        try:
            return action()
        except HTTPError as error:
            if error.code != 429 and error.code < 500:
                raise
            if attempt == 2:
                raise
        except (URLError, TimeoutError, ConnectionError, IncompleteRead):
            if attempt == 2:
                raise
        time.sleep(2 ** attempt)


def retrieve_listing(url):
    request = Request(url, headers={"User-Agent": USER_AGENT})
    with urlopen(request, timeout=30) as response:
        return response.read()


def download_checked(url, expected, local_file):
    try:
        from awscrt.checksums import crc64nvme
    except ImportError as error:
        raise RuntimeError("Install awscrt to verify the official archive's CRC64NVME checksum.") from error

    request = Request(url, headers={
        "User-Agent": USER_AGENT,
        "If-Match": f'"{expected["etag"]}"',
        "x-amz-checksum-mode": "ENABLED",
    })
    checksum = digest()
    crc = length = 0
    with urlopen(request, timeout=60) as response:
        headers = response.headers
        expected_crc = headers.get("x-amz-checksum-crc64nvme")
        if not expected_crc or headers.get("x-amz-checksum-type") != "FULL_OBJECT":
            raise ValueError("The official archive response lacks a full-object CRC64NVME checksum.")
        modified = headers.get("Last-Modified")
        if (
            headers.get("ETag", "").strip('"') != expected["etag"]
            or int(headers.get("Content-Length", "-1")) != expected["bytes"]
            or modified is None
            or parsedate_to_datetime(modified) != datetime.fromisoformat(expected["release_at_utc"])
        ):
            raise ValueError("The official archive no longer matches the observed listing.")
        with local_file.open("wb") as output:
            while block := response.read(BLOCK_BYTES):
                output.write(block)
                length += len(block)
                checksum.update(block)
                crc = crc64nvme(block, crc)
    if length != expected["bytes"]:
        raise IncompleteRead(b"", expected["bytes"] - length)
    if b64encode(crc.to_bytes(8, "big")).decode() != expected_crc:
        raise ValueError("The downloaded bytes did not match Citi Bike's published CRC64NVME.")
    with ZipFile(local_file) as archive:
        csv_members = [
            entry.filename for entry in archive.infolist()
            if entry.filename.lower().endswith(".csv") and not entry.filename.startswith("__MACOSX/")
        ]
        if not csv_members:
            raise ValueError("The official ZIP does not contain any trip CSVs.")
    return {"sha256": checksum.hexdigest(), "crc64nvme_s3": expected_crc, "csv_members": csv_members}


def completed_archive(directory, expected):
    for receipt_path in sorted(directory.glob("*/archive_receipt.json")):
        try:
            receipt = json.loads(receipt_path.read_text())
        except (json.JSONDecodeError, UnicodeDecodeError):
            # An interrupted Volume copy has no usable receipt.
            continue
        if (
            not isinstance(receipt, dict)
            or any(receipt.get(key) != value for key, value in expected.items())
            or not receipt.get("sha256")
            or not receipt.get("crc64nvme_s3")
        ):
            raise ValueError(f"Invalid archive receipt: {receipt_path}")
        archive_path = receipt_path.with_name(expected["key"])
        if not archive_path.is_file() or archive_path.stat().st_size != expected["bytes"]:
            raise ValueError(f"The previously staged archive is missing or incomplete: {archive_path}")
        return receipt | {"archive_path": str(archive_path), "archive_receipt_path": str(receipt_path)}
    return None


def stage_archive(output_root, month, *, scratch_root=None):
    """Return waiting or a committed archive receipt. This does not qualify trip labels."""
    if not re.fullmatch(r"20\d{2}-(0[1-9]|1[0-2])", month):
        raise ValueError("Specify one NYC nominal archive month as YYYY-MM.")
    now = datetime.now(timezone.utc)
    output_root = Path(output_root)
    observation = output_root / "observations" / f"{now:%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}"
    observation.mkdir(parents=True)
    listing_url = f"{BASE}?{urlencode({'list-type': 2, 'prefix': month[:4]})}"
    index_path = observation / "official_release_index.xml"
    raw = retry(lambda: retrieve_listing(listing_url))
    index_path.write_bytes(raw)
    sources = official_releases(index_path)
    result = {
        "status": "waiting",
        "target_month": month,
        "checked_at_utc": now.isoformat(),
        "index_url": listing_url,
        "index_path": str(index_path),
        "index_sha256": digest(raw).hexdigest(),
        "latest_published_month": max(sources, default=None),
    }
    if month in sources:
        source = sources[month]
        expected = {
            "key": source["key"],
            "etag": source["etag"],
            "bytes": source["bytes"],
            "release_at_utc": source["available_at_utc"].isoformat(),
        }
        identity = digest(json.dumps(expected, sort_keys=True).encode()).hexdigest()[:20]
        directory = output_root / "archives" / month / identity
        reused = completed_archive(directory, expected)
        if reused is None:
            scratch = scratch_root
            if scratch is None and Path("/local_disk0").is_dir():
                scratch = "/local_disk0"
            with TemporaryDirectory(dir=scratch) as tmp:
                local_archive = Path(tmp) / expected["key"]
                url = BASE + quote(expected["key"], safe="")
                integrity = retry(lambda: download_checked(url, expected, local_archive))
                staged = directory / uuid4().hex
                staged.mkdir(parents=True)
                archive_path = staged / expected["key"]
                shutil.copyfile(local_archive, archive_path)
                if archive_path.stat().st_size != expected["bytes"] or sha256(archive_path) != integrity["sha256"]:
                    raise ValueError(f"The staged archive copy failed its SHA-256 check: {archive_path}")
                receipt = expected | integrity | {"staged_at_utc": datetime.now(timezone.utc).isoformat()}
                receipt_path = staged / "archive_receipt.json"
                receipt_path.write_text(json.dumps(receipt, indent=2) + "\n")
                reused = receipt | {"archive_path": str(archive_path), "archive_receipt_path": str(receipt_path)}
        result.update(reused, status="staged")
    (observation / "check.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_root", type=Path)
    parser.add_argument("--month", required=True)
    parser.add_argument("--scratch-root", type=Path)
    arguments = parser.parse_args()
    print(json.dumps(stage_archive(arguments.output_root, arguments.month, scratch_root=arguments.scratch_root), indent=2))
