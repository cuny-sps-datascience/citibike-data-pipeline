from base64 import b64encode
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import sys
from types import ModuleType
from zipfile import ZipFile

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import stage_expansion_release as stage


def listing(*keys):
    objects = [
        (
            f"<Contents><Key>{key}</Key><LastModified>2026-12-03T20:00:00.000Z</LastModified>"
            f"<ETag>&quot;d41d8cd98f00b204e9800998ecf8427e-2&quot;</ETag><Size>{size}</Size></Contents>"
        )
        for key, size in keys
    ]
    return (
        "<ListBucketResult><Name>tripdata</Name><IsTruncated>false</IsTruncated>"
        + "".join(objects)
        + "</ListBucketResult>"
    ).encode()


@pytest.fixture
def published_archive(monkeypatch):
    body = BytesIO()
    with ZipFile(body, "w") as archive:
        archive.writestr("202611-citibike-tripdata.csv", "ride_id,started_at,start_station_id\n")
    payload = body.getvalue()
    checksum_module = ModuleType("awscrt.checksums")
    # Stand in for the optional native checksum extension so these tests are portable.
    checksum_module.crc64nvme = lambda block, previous: previous + sum(block)
    monkeypatch.setitem(sys.modules, "awscrt.checksums", checksum_module)
    checksum = b64encode(sum(payload).to_bytes(8, "big")).decode()
    month_key = "202611-citibike-tripdata.csv.zip"
    monkeypatch.setattr(stage, "retrieve_listing", lambda _: listing((month_key, len(payload))))
    return month_key, payload, checksum


def test_unpublished_release_is_waiting_and_records_listing(tmp_path, monkeypatch):
    monkeypatch.setattr(
        stage,
        "retrieve_listing",
        lambda _: listing(("202610-citibike-tripdata.zip", 10), ("JC-202611-citibike-tripdata.zip", 12)),
    )
    report = stage.stage_archive(tmp_path, "2026-11")
    assert report["status"] == "waiting"
    assert report["latest_published_month"] == "2026-10"
    assert Path(report["index_path"]).exists()
    assert not (tmp_path / "archives").exists()


def test_multiple_official_nyc_archives_for_same_month_fail_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(
        stage,
        "retrieve_listing",
        lambda _: listing(("202611-citibike-tripdata.zip", 10), ("202611-citibike-tripdata.csv.zip", 12)),
    )
    with pytest.raises(ValueError, match="Multiple official NYC"):
        stage.stage_archive(tmp_path, "2026-11")


def test_valid_archive_is_verified_and_reused(tmp_path, monkeypatch, published_archive):
    key, payload, checksum = published_archive
    calls = []

    def urlopen(request, timeout):
        calls.append(request)
        response = BytesIO(payload)
        response.headers = {
            "ETag": '"d41d8cd98f00b204e9800998ecf8427e-2"',
            "Content-Length": str(len(payload)),
            "Last-Modified": "Thu, 03 Dec 2026 20:00:00 GMT",
            "x-amz-checksum-crc64nvme": checksum,
            "x-amz-checksum-type": "FULL_OBJECT",
        }
        return response

    monkeypatch.setattr(stage, "urlopen", urlopen)
    first = stage.stage_archive(tmp_path, "2026-11", scratch_root=tmp_path)
    second = stage.stage_archive(tmp_path, "2026-11", scratch_root=tmp_path)
    assert len(calls) == 1
    assert calls[0].get_header("If-match") == f'"{first["etag"]}"'
    assert first["status"] == second["status"] == "staged"
    assert first["archive_path"] == second["archive_path"]
    assert Path(first["archive_path"]).name == key
    assert Path(first["archive_path"]).read_bytes() == payload
    assert first["release_at_utc"] == "2026-12-03T20:00:00+00:00"
    assert first["sha256"] == sha256(payload).hexdigest()
    assert json.loads(Path(first["archive_receipt_path"]).read_text())["crc64nvme_s3"] == checksum


def test_checksum_failure_leaves_no_published_archive(tmp_path, monkeypatch, published_archive):
    _, payload, _ = published_archive

    def urlopen(request, timeout):
        response = BytesIO(payload)
        response.headers = {
            "ETag": '"d41d8cd98f00b204e9800998ecf8427e-2"',
            "Content-Length": str(len(payload)),
            "Last-Modified": "Thu, 03 Dec 2026 20:00:00 GMT",
            "x-amz-checksum-crc64nvme": "AAAAAAAAAAA=",
            "x-amz-checksum-type": "FULL_OBJECT",
        }
        return response

    monkeypatch.setattr(stage, "urlopen", urlopen)
    with pytest.raises(ValueError, match="did not match Citi Bike"):
        stage.stage_archive(tmp_path, "2026-11", scratch_root=tmp_path)
    assert not (tmp_path / "archives").exists()
