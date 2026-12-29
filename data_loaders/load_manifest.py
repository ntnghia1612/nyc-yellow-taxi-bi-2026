"""Upsert data/landing/source_manifest.json into audit.source_manifest and sync checkpoints."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from custom.dw_config import (
    connect_duckdb,
    get_settings,
    parse_timestamp_value,
    safe_rollback,
    utc_now_naive,
    year_month_to_file_id,
)

if "data_loader" not in globals():
    try:
        from mage_ai.data_preparation.decorators import data_loader
    except ImportError:  # Option A: mage-ai runs in Docker, omitted from Windows uv env.
        def data_loader(func: Any) -> Any:
            return func


def sync_manifest(
    manifest_path: Path | str | None = None,
    *,
    db_path: Path | str | None = None,
    temp_dir: Path | str | None = None,
    memory_limit: str | None = None,
) -> dict[str, Any]:
    """Upsert source_manifest.json into audit.source_manifest and refresh file_checkpoint."""
    settings = get_settings()
    resolved_manifest = (
        Path(manifest_path)
        if manifest_path is not None
        else (settings.landing_dir / "source_manifest.json")
    )
    if not resolved_manifest.exists():
        raise FileNotFoundError(f"source_manifest.json not found: {resolved_manifest}")

    payload = json.loads(resolved_manifest.read_text(encoding="utf-8"))
    files = payload.get("files")
    if not isinstance(files, list):
        raise ValueError(f"Invalid manifest payload in {resolved_manifest}: 'files' must be a list")

    now_ts = utc_now_naive()
    manifest_count = 0
    trip_file_count = 0
    pending_or_changed = 0
    unchanged_completed = 0

    con = connect_duckdb(db_path, temp_dir=temp_dir, memory_limit=memory_limit)
    try:
        con.execute("BEGIN TRANSACTION;")
        try:
            for entry in files:
                file_name = str(entry["file_name"])
                file_type = str(entry["file_type"])
                year_month = entry.get("year_month")
                source_url = str(entry.get("source_url", ""))
                etag = entry.get("etag")
                byte_size = int(entry["byte_size"]) if entry.get("byte_size") is not None else None
                row_count = int(entry["row_count"]) if entry.get("row_count") is not None else None
                col_names = entry.get("column_names")
                if col_names is None:
                    col_names_json = None
                elif isinstance(col_names, str):
                    try:
                        json.loads(col_names)
                    except json.JSONDecodeError:
                        col_names_json = json.dumps(col_names)
                    else:
                        col_names_json = col_names
                else:
                    col_names_json = json.dumps(col_names)
                sha256 = str(entry["sha256"]).strip().lower()
                downloaded_at = parse_timestamp_value(entry.get("downloaded_at"))

                con.execute(
                    """
                    INSERT INTO audit.source_manifest (
                        file_name,
                        file_type,
                        year_month,
                        source_url,
                        etag,
                        byte_size,
                        row_count,
                        column_names,
                        sha256,
                        downloaded_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (file_name) DO UPDATE SET
                        file_type = EXCLUDED.file_type,
                        year_month = EXCLUDED.year_month,
                        source_url = EXCLUDED.source_url,
                        etag = EXCLUDED.etag,
                        byte_size = EXCLUDED.byte_size,
                        row_count = EXCLUDED.row_count,
                        column_names = EXCLUDED.column_names,
                        sha256 = EXCLUDED.sha256,
                        downloaded_at = EXCLUDED.downloaded_at
                    """,
                    [
                        file_name,
                        file_type,
                        year_month,
                        source_url,
                        etag,
                        byte_size,
                        row_count,
                        col_names_json,
                        sha256,
                        downloaded_at,
                    ],
                )
                manifest_count += 1

                if file_type == "yellow_trip" and year_month:
                    trip_file_count += 1
                    source_file_id = year_month_to_file_id(str(year_month))
                    existing = con.execute(
                        """
                        SELECT sha256, status
                        FROM audit.file_checkpoint
                        WHERE source_file_id = ?
                        """,
                        [source_file_id],
                    ).fetchone()
                    if existing is None:
                        con.execute(
                            """
                            INSERT INTO audit.file_checkpoint (
                                source_file_id, file_name, sha256, status, batch_id, updated_at
                            )
                            VALUES (?, ?, ?, 'PENDING', 'MANIFEST_SYNC', ?)
                            """,
                            [source_file_id, file_name, sha256, now_ts],
                        )
                        pending_or_changed += 1
                    elif str(existing[0]) != sha256:
                        # TLC re-publish detected: reset to PENDING so downstream reloads cleanly.
                        con.execute(
                            """
                            UPDATE audit.file_checkpoint
                            SET file_name = ?,
                                sha256 = ?,
                                status = 'PENDING',
                                batch_id = 'MANIFEST_SYNC',
                                updated_at = ?
                            WHERE source_file_id = ?
                            """,
                            [file_name, sha256, now_ts, source_file_id],
                        )
                        pending_or_changed += 1
                    elif str(existing[1]) == "COMPLETED":
                        unchanged_completed += 1
                    else:
                        pending_or_changed += 1
            dup_yms = con.execute(
                """
                SELECT year_month, COUNT(*) AS cnt
                FROM audit.source_manifest
                WHERE file_type = 'yellow_trip' AND year_month IS NOT NULL
                GROUP BY 1
                HAVING COUNT(*) > 1
                ORDER BY 1
                """
            ).fetchall()
            if dup_yms:
                print(
                    f"[WARN] Duplicate yellow_trip year_month rows in audit.source_manifest: "
                    f"{dup_yms}",
                    file=sys.stderr,
                )
            con.execute("COMMIT;")
        except Exception:
            safe_rollback(con)
            raise
    finally:
        con.close()

    return {
        "manifest_path": str(resolved_manifest),
        "manifest_file_count": manifest_count,
        "trip_file_count": trip_file_count,
        "pending_or_changed": pending_or_changed,
        "unchanged_completed": unchanged_completed,
    }


@data_loader
def load_manifest(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Mage AI data_loader block entrypoint for manifest sync."""
    return sync_manifest(
        manifest_path=kwargs.get("manifest_path"),
        db_path=kwargs.get("db_path"),
        temp_dir=kwargs.get("temp_dir"),
        memory_limit=kwargs.get("memory_limit"),
    )
