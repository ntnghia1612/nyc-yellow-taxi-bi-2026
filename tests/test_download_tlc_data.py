from __future__ import annotations

import gzip
import hashlib
import io
import json
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from script.download_tlc_data import (
    DownloadTarget,
    build_download_targets,
    download_target,
    load_manifest,
    sync_tlc_data,
)


def _parquet_bytes(columns: dict[str, list[object]]) -> bytes:
    table = pa.table(columns)
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _mock_client_factory(
    payload_by_url: dict[str, tuple[int, bytes, dict[str, str]]]
):
    def handler(request: httpx.Request) -> httpx.Response:
        status, body, headers = payload_by_url[str(request.url)]
        return httpx.Response(status_code=status, content=body, headers=headers)

    transport = httpx.MockTransport(handler)
    return lambda: httpx.Client(transport=transport, follow_redirects=True)


def test_build_download_targets_2024_2025() -> None:
    targets = build_download_targets([2024, 2025])
    assert len(targets) == 26
    trip_targets = [t for t in targets if t.file_type == "yellow_trip"]
    assert len(trip_targets) == 24
    assert trip_targets[0].file_name == "yellow_tripdata_2024-01.parquet"
    assert trip_targets[-1].file_name == "yellow_tripdata_2025-12.parquet"
    assert trip_targets[0].source_url == (
        "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
    )
    ref_names = {t.file_name for t in targets if t.file_type != "yellow_trip"}
    assert ref_names == {"taxi_zone_lookup.csv", "taxi_zones.zip"}


def test_download_target_streams_parquet_metadata_and_sha256(tmp_path: Path) -> None:
    body = _parquet_bytes({"VendorID": [1, 2, 1], "Airport_fee": [1.75, 0.0, None]})
    target = DownloadTarget(
        file_name="yellow_tripdata_2024-01.parquet",
        file_type="yellow_trip",
        year_month="2024-01",
        source_url="https://example.test/yellow_tripdata_2024-01.parquet",
    )
    factory = _mock_client_factory(
        {
            target.source_url: (
                200,
                body,
                {"Content-Length": str(len(body)), "ETag": '"abc123"'},
            )
        }
    )

    result = download_target(target, tmp_path, client_factory=factory)

    assert result.status == "downloaded"
    assert result.sha256_changed is False
    assert (tmp_path / target.file_name).exists()
    assert not (tmp_path / f"{target.file_name}.part").exists()
    assert result.entry["byte_size"] == len(body)
    assert result.entry["etag"] == "abc123"
    assert result.entry["row_count"] == 3
    assert result.entry["column_names"] == ["VendorID", "Airport_fee"]
    assert result.entry["sha256"] == hashlib.sha256(body).hexdigest()


def test_download_target_rejects_content_length_mismatch_and_cleans_part(tmp_path: Path) -> None:
    body = b"partial-data"
    target = DownloadTarget(
        file_name="taxi_zone_lookup.csv",
        file_type="taxi_zone_lookup",
        year_month=None,
        source_url="https://example.test/taxi_zone_lookup.csv",
    )
    factory = _mock_client_factory(
        {target.source_url: (200, body, {"Content-Length": str(len(body) + 10)})}
    )
    sleeps: list[float] = []

    with pytest.raises(RuntimeError, match="Content-Length mismatch"):
        download_target(
            target,
            tmp_path,
            max_retries=2,
            backoff_seconds=0.5,
            client_factory=factory,
            sleep_fn=sleeps.append,
        )

    assert sleeps == [0.5]
    assert not (tmp_path / target.file_name).exists()
    assert not (tmp_path / f"{target.file_name}.part").exists()


def test_download_target_retries_then_succeeds(tmp_path: Path) -> None:
    csv_body = (
        b"LocationID,Borough,Zone,service_zone\n"
        b"1,EWR,Newark Airport,EWR\n"
        b"265,N/A,Outside NYC,N/A\n"
    )
    target = DownloadTarget(
        file_name="taxi_zone_lookup.csv",
        file_type="taxi_zone_lookup",
        year_month=None,
        source_url="https://example.test/taxi_zone_lookup.csv",
    )
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503, content=b"temporary outage")
        return httpx.Response(200, content=csv_body, headers={"Content-Length": str(len(csv_body))})

    transport = httpx.MockTransport(handler)
    sleeps: list[float] = []

    result = download_target(
        target,
        tmp_path,
        max_retries=3,
        backoff_seconds=1.0,
        client_factory=lambda: httpx.Client(transport=transport),
        sleep_fn=sleeps.append,
    )

    assert calls == 2
    assert sleeps == [1.0]
    assert result.entry["row_count"] == 2
    assert result.entry["column_names"] == ["LocationID", "Borough", "Zone", "service_zone"]


def test_download_target_skips_idempotently_and_detects_sha_change_on_force(
    tmp_path: Path,
) -> None:
    body_v1 = b"LocationID,Borough,Zone,service_zone\n1,EWR,Newark Airport,EWR\n"
    body_v2 = b"LocationID,Borough,Zone,service_zone\n1,EWR,Newark Liberty Airport,EWR\n"
    target = DownloadTarget(
        file_name="taxi_zone_lookup.csv",
        file_type="taxi_zone_lookup",
        year_month=None,
        source_url="https://example.test/taxi_zone_lookup.csv",
    )
    http_calls = 0

    def handler_v1(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return httpx.Response(200, content=body_v1, headers={"Content-Length": str(len(body_v1))})

    first = download_target(
        target,
        tmp_path,
        client_factory=lambda: httpx.Client(transport=httpx.MockTransport(handler_v1)),
    )
    skipped = download_target(
        target,
        tmp_path,
        existing_entry=first.entry,
        client_factory=lambda: httpx.Client(transport=httpx.MockTransport(handler_v1)),
    )
    assert http_calls == 1
    assert skipped.status == "skipped"
    assert skipped.entry == first.entry

    forced = download_target(
        target,
        tmp_path,
        existing_entry=first.entry,
        force=True,
        client_factory=lambda: httpx.Client(
            transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200, content=body_v2, headers={"Content-Length": str(len(body_v2))}
                )
            )
        ),
    )
    assert forced.status == "redownloaded"
    assert forced.sha256_changed is True
    assert forced.entry["sha256"] == hashlib.sha256(body_v2).hexdigest()


def test_sync_tlc_data_writes_manifest_and_audit_copy(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    manifest_path = landing / "source_manifest.json"
    snapshot_path = tmp_path / "docs" / "metadata" / "source_manifest_snapshot.json"
    targets = build_download_targets([2024])
    pq_body = _parquet_bytes({"VendorID": [1], "total_amount": [12.5]})
    csv_body = b"LocationID,Borough,Zone,service_zone\n1,EWR,Newark,EWR\n"
    zip_body = b"PK\x03\x04dummy-zip"

    payload_map = {}
    for t in targets:
        raw = pq_body if t.file_type == "yellow_trip" else (
            csv_body if t.file_type == "taxi_zone_lookup" else zip_body
        )
        payload_map[t.source_url] = (200, raw, {"Content-Length": str(len(raw))})

    results = sync_tlc_data(
        years=[2024],
        landing_dir=landing,
        manifest_path=manifest_path,
        copy_manifest_to=snapshot_path,
        max_workers=2,
        client_factory=_mock_client_factory(payload_map),
    )

    assert len(results) == 14
    loaded = load_manifest(manifest_path)
    assert len(loaded) == 14
    assert snapshot_path.exists()
    assert json.loads(snapshot_path.read_text(encoding="utf-8"))["file_count"] == 14
    assert loaded["taxi_zones.zip"]["row_count"] is None
    assert loaded["yellow_tripdata_2024-01.parquet"]["row_count"] == 1


def test_download_target_skips_content_length_check_when_gzip_encoded(tmp_path: Path) -> None:
    body = b"LocationID,Borough,Zone,service_zone\n1,EWR,Newark,EWR\n"
    compressed = gzip.compress(body)
    target = DownloadTarget(
        file_name="taxi_zone_lookup.csv",
        file_type="taxi_zone_lookup",
        year_month=None,
        source_url="https://example.test/taxi_zone_lookup.csv",
    )
    factory = _mock_client_factory(
        {
            target.source_url: (
                200,
                compressed,
                {"Content-Length": str(len(compressed)), "Content-Encoding": "gzip"},
            )
        }
    )

    result = download_target(target, tmp_path, client_factory=factory)

    assert result.status == "downloaded"
    assert result.entry["byte_size"] == len(body)
    assert result.entry["row_count"] == 1
