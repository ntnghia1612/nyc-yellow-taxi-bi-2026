"""Automated NYC TLC Yellow Taxi & Zone reference downloader with local SHA-256 manifest.

Note: NYC TLC CloudFront does NOT publish official remote SHA-256 checksum files.
This script validates download integrity via Content-Length (and records ETag when
provided), then computes and stores SHA-256 locally to detect re-published files
in subsequent runs or with ``--force``.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
import time
import zipfile
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pyarrow.parquet as pq

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
CHUNK_SIZE = 1024 * 1024  # 1 MiB streaming chunks
REPO_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class DownloadTarget:
    file_name: str
    file_type: str
    year_month: str | None
    source_url: str


@dataclass(frozen=True)
class DownloadResult:
    entry: dict[str, Any]
    status: str  # "downloaded" | "skipped" | "redownloaded"
    sha256_changed: bool = False


def build_download_targets(years: Sequence[int]) -> list[DownloadTarget]:
    """Build official NYC TLC CloudFront targets for requested years plus 2 reference files."""
    targets: list[DownloadTarget] = []
    for year in sorted(set(years)):
        if year < 2009 or year > 2100:
            raise ValueError(f"Unsupported year: {year}")
        for month in range(1, 13):
            ym = f"{year}-{month:02d}"
            file_name = f"yellow_tripdata_{ym}.parquet"
            targets.append(
                DownloadTarget(
                    file_name=file_name,
                    file_type="yellow_trip",
                    year_month=ym,
                    source_url=f"{TLC_BASE_URL}/trip-data/{file_name}",
                )
            )
    targets.extend(
        [
            DownloadTarget(
                file_name="taxi_zone_lookup.csv",
                file_type="taxi_zone_lookup",
                year_month=None,
                source_url=f"{TLC_BASE_URL}/misc/taxi_zone_lookup.csv",
            ),
            DownloadTarget(
                file_name="taxi_zones.zip",
                file_type="taxi_zones_boundary",
                year_month=None,
                source_url=f"{TLC_BASE_URL}/misc/taxi_zones.zip",
            ),
        ]
    )
    return targets


def compute_file_sha256(path: Path) -> str:
    """Stream-compute hex SHA-256 of a local file without loading it into RAM."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(CHUNK_SIZE):
            digest.update(chunk)
    return digest.hexdigest()


def inspect_file_metadata(path: Path, file_type: str) -> tuple[int | None, list[str] | None]:
    """Extract row count and raw column names without loading full trip datasets into RAM."""
    if file_type == "yellow_trip":
        with path.open("rb") as fh, pq.ParquetFile(fh) as pf:
            return int(pf.metadata.num_rows), list(pf.schema_arrow.names)
    if file_type == "taxi_zone_lookup":
        with path.open("r", encoding="utf-8-sig", newline="") as fh:
            reader = csv.reader(fh)
            header = next(reader, None)
            if header is None:
                return 0, []
            row_count = sum(1 for row in reader if row)
            return row_count, header
    if file_type == "taxi_zones_boundary":
        if not zipfile.is_zipfile(path):
            raise ValueError(f"Invalid ZIP archive: {path}")
        with zipfile.ZipFile(path) as zf:
            bad_member = zf.testzip()
            if bad_member is not None:
                raise ValueError(f"Corrupt ZIP member '{bad_member}' in {path}")
        return None, None
    return None, None


def _normalize_etag(raw_etag: str | None) -> str | None:
    if raw_etag is None:
        return None
    cleaned = raw_etag.strip().strip('"')
    return cleaned or None


def _parse_content_length(raw_length: str | None) -> int | None:
    if raw_length is None:
        return None
    try:
        value = int(raw_length.strip())
    except ValueError:
        return None
    return value if value >= 0 else None


def _utc_now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def load_manifest(manifest_path: Path) -> dict[str, dict[str, Any]]:
    """Load an existing manifest JSON into a file_name -> entry mapping."""
    if not manifest_path.exists():
        return {}
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    if isinstance(payload, dict) and isinstance(payload.get("files"), list):
        items = payload["files"]
    elif isinstance(payload, list):
        items = payload
    else:
        raise ValueError(f"Unexpected manifest structure in {manifest_path}")
    return {item["file_name"]: item for item in items if "file_name" in item}


def write_manifest_atomic(
    manifest_path: Path,
    entries: Iterable[dict[str, Any]],
    copy_to: Path | None = None,
) -> None:
    """Persist manifest JSON atomically so interrupted runs never corrupt it."""
    sorted_entries = sorted(entries, key=lambda item: item["file_name"])
    payload = {
        "schema_version": 1,
        "generated_at": _utc_now_iso(),
        "checksum_note": (
            "SHA-256 digests are computed locally for change/re-publish detection; "
            "NYC TLC CloudFront does not publish official SHA-256 checksum files."
        ),
        "file_count": len(sorted_entries),
        "files": sorted_entries,
    }
    serialized = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"

    for destination in (manifest_path, copy_to):
        if destination is None:
            continue
        destination.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = destination.with_name(f"{destination.name}.part")
        try:
            tmp_path.write_text(serialized, encoding="utf-8", newline="\n")
            os.replace(tmp_path, destination)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise


def download_target(
    target: DownloadTarget,
    landing_dir: Path,
    existing_entry: dict[str, Any] | None = None,
    *,
    force: bool = False,
    max_retries: int = 3,
    backoff_seconds: float = 1.0,
    timeout_seconds: float = 120.0,
    client_factory: Callable[[], httpx.Client] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> DownloadResult:
    """Download one TLC file atomically with streaming SHA-256 and footer inspection."""
    if max_retries < 1:
        raise ValueError("--max-retries must be >= 1")
    if timeout_seconds <= 0:
        raise ValueError("--timeout must be > 0")
    if backoff_seconds < 0:
        raise ValueError("backoff_seconds must be >= 0")

    landing_dir.mkdir(parents=True, exist_ok=True)
    dest_path = landing_dir / target.file_name
    part_path = landing_dir / f"{target.file_name}.part"

    if not force and dest_path.exists() and dest_path.stat().st_size > 0:
        local_size = dest_path.stat().st_size
        size_matches_entry = (
            existing_entry is not None and existing_entry.get("byte_size") == local_size
        )
        if (
            size_matches_entry
            and existing_entry.get("sha256")
            and "column_names" in existing_entry
            and "row_count" in existing_entry
        ):
            return DownloadResult(entry=existing_entry, status="skipped")

        if existing_entry is None or size_matches_entry:
            try:
                row_count, column_names = inspect_file_metadata(dest_path, target.file_type)
            except Exception as exc:
                print(
                    f"[WARN] Existing {target.file_name} failed validation ({exc}); "
                    "re-downloading.",
                    file=sys.stderr,
                )
            else:
                entry = {
                    "file_name": target.file_name,
                    "file_type": target.file_type,
                    "year_month": target.year_month,
                    "source_url": target.source_url,
                    "etag": existing_entry.get("etag") if size_matches_entry else None,
                    "byte_size": local_size,
                    "row_count": row_count,
                    "column_names": column_names,
                    "sha256": compute_file_sha256(dest_path),
                    "downloaded_at": (
                        (existing_entry.get("downloaded_at") if size_matches_entry else None)
                        or _utc_now_iso()
                    ),
                }
                return DownloadResult(entry=entry, status="skipped")
        else:
            print(
                f"[WARN] Local size mismatch for {target.file_name} "
                f"(local={local_size}, manifest={existing_entry.get('byte_size')}); "
                "re-downloading.",
                file=sys.stderr,
            )

    factory = client_factory or (
        lambda: httpx.Client(follow_redirects=True, timeout=timeout_seconds)
    )
    previous_sha = existing_entry.get("sha256") if existing_entry else None
    had_existing_file = dest_path.exists()

    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        digest = hashlib.sha256()
        bytes_written = 0
        etag: str | None = None
        try:
            with (
                factory() as client,
                client.stream("GET", target.source_url) as response,
            ):
                response.raise_for_status()
                content_encoding = response.headers.get("content-encoding", "").strip().lower()
                expected_length = (
                    _parse_content_length(response.headers.get("content-length"))
                    if content_encoding in ("", "identity")
                    else None
                )
                etag = _normalize_etag(response.headers.get("etag"))
                with part_path.open("wb") as fh:
                    for chunk in response.iter_bytes(chunk_size=CHUNK_SIZE):
                        if not chunk:
                            continue
                        fh.write(chunk)
                        digest.update(chunk)
                        bytes_written += len(chunk)

            if expected_length is not None and bytes_written != expected_length:
                raise ValueError(
                    f"Content-Length mismatch for {target.file_name}: "
                    f"expected {expected_length} bytes, received {bytes_written} bytes"
                )
            if bytes_written == 0:
                raise ValueError(f"Empty download received for {target.file_name}")

            row_count, column_names = inspect_file_metadata(part_path, target.file_type)
            os.replace(part_path, dest_path)
            new_sha = digest.hexdigest()
            entry = {
                "file_name": target.file_name,
                "file_type": target.file_type,
                "year_month": target.year_month,
                "source_url": target.source_url,
                "etag": etag,
                "byte_size": bytes_written,
                "row_count": row_count,
                "column_names": column_names,
                "sha256": new_sha,
                "downloaded_at": _utc_now_iso(),
            }
            sha_changed = previous_sha is not None and previous_sha != new_sha
            status = "redownloaded" if had_existing_file else "downloaded"
            return DownloadResult(entry=entry, status=status, sha256_changed=sha_changed)
        except httpx.HTTPStatusError as exc:
            part_path.unlink(missing_ok=True)
            status_code = exc.response.status_code
            if 400 <= status_code < 500 and status_code not in (408, 429):
                raise
            last_error = exc
            if attempt < max_retries:
                sleep_fn(backoff_seconds * (2 ** (attempt - 1)))
        except Exception as exc:
            part_path.unlink(missing_ok=True)
            last_error = exc
            if attempt < max_retries:
                sleep_fn(backoff_seconds * (2 ** (attempt - 1)))

    raise RuntimeError(
        f"Failed to download {target.file_name} after {max_retries} attempt(s): {last_error}"
    ) from last_error


def sync_tlc_data(
    *,
    years: Sequence[int],
    landing_dir: Path,
    manifest_path: Path,
    copy_manifest_to: Path | None = None,
    max_workers: int = 4,
    force: bool = False,
    dry_run: bool = False,
    max_retries: int = 3,
    backoff_seconds: float = 1.0,
    timeout_seconds: float = 120.0,
    client_factory: Callable[[], httpx.Client] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> list[DownloadResult]:
    """Synchronize all requested NYC TLC files and persist the manifest atomically."""
    targets = build_download_targets(years)
    if dry_run:
        print(f"[DRY-RUN] {len(targets)} target(s) -> {landing_dir}")
        for target in targets:
            print(f"  - [{target.file_type}] {target.file_name} <- {target.source_url}")
        return []

    if max_workers < 1:
        raise ValueError("--max-workers must be >= 1")
    if max_retries < 1:
        raise ValueError("--max-retries must be >= 1")
    if timeout_seconds <= 0:
        raise ValueError("--timeout must be > 0")
    if backoff_seconds < 0:
        raise ValueError("backoff_seconds must be >= 0")

    existing_manifest = load_manifest(manifest_path)
    results: list[DownloadResult] = []
    errors: list[tuple[str, Exception]] = []

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_map = {
            executor.submit(
                download_target,
                target,
                landing_dir,
                existing_manifest.get(target.file_name),
                force=force,
                max_retries=max_retries,
                backoff_seconds=backoff_seconds,
                timeout_seconds=timeout_seconds,
                client_factory=client_factory,
                sleep_fn=sleep_fn,
            ): target
            for target in targets
        }
        for future in as_completed(future_map):
            target = future_map[future]
            try:
                res = future.result()
            except Exception as exc:
                errors.append((target.file_name, exc))
                print(f"[ERROR] {target.file_name}: {exc}", file=sys.stderr)
            else:
                results.append(res)
                existing_manifest[target.file_name] = res.entry
                write_manifest_atomic(
                    manifest_path, existing_manifest.values(), copy_to=copy_manifest_to
                )
                changed_note = " (SHA-256 CHANGED)" if res.sha256_changed else ""
                print(
                    f"[{res.status.upper()}] {target.file_name} "
                    f"({res.entry['byte_size']:,} B){changed_note}"
                )

    if errors:
        failed_names = ", ".join(name for name, _ in errors)
        raise RuntimeError(f"Download failed for {len(errors)} file(s): {failed_names}")

    return sorted(results, key=lambda item: item.entry["file_name"])


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    default_landing = REPO_ROOT / "data" / "landing"
    parser = argparse.ArgumentParser(
        description="Download NYC TLC Yellow Taxi Parquet files and Zone reference files."
    )
    parser.add_argument(
        "--years",
        nargs="+",
        type=int,
        default=[2024, 2025],
        help="Calendar years to download (default: 2024 2025).",
    )
    parser.add_argument(
        "--landing-dir",
        type=Path,
        default=default_landing,
        help="Destination directory for raw files (default: data/landing).",
    )
    parser.add_argument(
        "--manifest-path",
        type=Path,
        default=None,
        help="Manifest JSON output path (default: <landing-dir>/source_manifest.json).",
    )
    parser.add_argument(
        "--copy-manifest-to",
        type=Path,
        default=None,
        help=(
            "Optional lightweight audit copy path "
            "(e.g. docs/metadata/source_manifest_snapshot.json)."
        ),
    )
    parser.add_argument("--max-workers", type=int, default=4, help="Concurrent downloads.")
    parser.add_argument("--max-retries", type=int, default=3, help="Retries per file.")
    parser.add_argument("--timeout", type=float, default=120.0, help="HTTP timeout (seconds).")
    parser.add_argument("--force", action="store_true", help="Re-download existing files.")
    parser.add_argument("--dry-run", action="store_true", help="Print planned targets and exit.")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    manifest_path = args.manifest_path or (args.landing_dir / "source_manifest.json")
    sync_tlc_data(
        years=args.years,
        landing_dir=args.landing_dir,
        manifest_path=manifest_path,
        copy_manifest_to=args.copy_manifest_to,
        max_workers=args.max_workers,
        force=args.force,
        dry_run=args.dry_run,
        max_retries=args.max_retries,
        timeout_seconds=args.timeout,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
