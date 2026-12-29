"""Load taxi_zone_lookup.csv and taxi_zones.zip boundaries into stage reference tables."""

from __future__ import annotations

import zipfile
from pathlib import Path
from typing import Any

import geopandas as gpd
import pandas as pd
import shapely
from shapely.geometry import GeometryCollection, MultiPolygon, Polygon

from custom.dw_config import (
    connect_duckdb,
    find_upstream_dict,
    get_settings,
    log_etl_step,
    mark_batch_failed,
    safe_rollback,
    utc_now_naive,
)

if "data_loader" not in globals():
    try:
        from mage_ai.data_preparation.decorators import data_loader
    except ImportError:  # Option A: mage-ai runs in Docker, omitted from Windows uv env.
        def data_loader(func: Any) -> Any:
            return func

REQUIRED_LOOKUP_COLS = ("LocationID", "Borough", "Zone", "service_zone")
PROJECTED_CRS = "EPSG:2263"
GEOGRAPHIC_CRS = "EPSG:4326"


def _read_zones_shapefile(zones_zip: Path) -> gpd.GeoDataFrame:
    """Read the .shp layer inside a TLC zip archive (handles nested subdirectories)."""
    with zipfile.ZipFile(zones_zip) as zf:
        shp_members = sorted(
            name
            for name in zf.namelist()
            if name.lower().endswith(".shp") and not name.startswith("__MACOSX/")
        )
    if not shp_members:
        raise FileNotFoundError(f"No .shp file found inside {zones_zip}")
    uri = f"zip://{zones_zip.resolve().as_posix()}!{shp_members[0]}"
    return gpd.read_file(uri)


def _extract_polygonal(geom: Any) -> Polygon | MultiPolygon:
    """Keep only non-empty polygonal parts if make_valid() emits a GeometryCollection."""
    if isinstance(geom, (Polygon, MultiPolygon)):
        if geom.is_empty:
            raise ValueError("Empty polygonal geometry after repair")
        return geom
    if isinstance(geom, GeometryCollection):
        polys = [
            part
            for part in geom.geoms
            if isinstance(part, (Polygon, MultiPolygon)) and not part.is_empty
        ]
        if len(polys) == 1:
            return polys[0]
        if polys:
            flattened: list[Polygon] = []
            for part in polys:
                if isinstance(part, Polygon):
                    flattened.append(part)
                else:
                    flattened.extend(p for p in part.geoms if not p.is_empty)
            if flattened:
                return MultiPolygon(flattened)
    raise ValueError(f"Expected polygonal geometry after repair, got {type(geom).__name__}")


def load_lookup_frame(lookup_csv: Path) -> pd.DataFrame:
    """Read taxi_zone_lookup.csv preserving literal 'N/A' and 'Unknown' strings."""
    df = pd.read_csv(lookup_csv, encoding="utf-8-sig", keep_default_na=False, dtype=str)
    missing = [col for col in REQUIRED_LOOKUP_COLS if col not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns in {lookup_csv}: {missing}")
    clean = df[list(REQUIRED_LOOKUP_COLS)].copy()
    clean["LocationID"] = clean["LocationID"].str.strip().astype(int)
    if clean["LocationID"].duplicated().any():
        dup_ids = sorted(clean.loc[clean["LocationID"].duplicated(), "LocationID"].tolist())
        raise ValueError(f"Duplicate LocationID values in {lookup_csv}: {dup_ids}")
    return clean.sort_values("LocationID").reset_index(drop=True)


def build_zone_shapes(zones_zip: Path) -> tuple[list[tuple[Any, ...]], int]:
    """Repair polygons in EPSG:2263, compute centroids in EPSG:2263, export WKT in EPSG:4326."""
    gdf = _read_zones_shapefile(zones_zip)
    loc_col = "LocationID" if "LocationID" in gdf.columns else "location_id"
    if loc_col not in gdf.columns:
        raise ValueError(f"Missing LocationID column in shapefile {zones_zip}")
    if gdf.crs is None:
        raise ValueError(f"Shapefile in {zones_zip} is missing CRS metadata")

    work = gdf[[loc_col, "geometry"]].copy()
    work = work.rename(columns={loc_col: "LocationID"})
    work = work[work["geometry"].notna() & ~work["geometry"].is_empty].copy()
    work["LocationID"] = work["LocationID"].astype(int)
    if work["LocationID"].duplicated().any():
        dup_ids = sorted(work.loc[work["LocationID"].duplicated(), "LocationID"].tolist())
        raise ValueError(f"Duplicate LocationID values in {zones_zip}: {dup_ids}")

    if work.crs.to_epsg() != 2263:
        work = work.to_crs(PROJECTED_CRS)

    invalid_mask = ~work.geometry.is_valid
    repaired_count = int(invalid_mask.sum())
    if repaired_count > 0:
        work.loc[invalid_mask, "geometry"] = work.loc[invalid_mask, "geometry"].apply(
            lambda g: _extract_polygonal(shapely.make_valid(g))
        )

    centroids_4326 = work.geometry.centroid.to_crs(GEOGRAPHIC_CRS)
    polys_4326 = work.geometry.to_crs(GEOGRAPHIC_CRS)

    work = work.assign(
        poly_4326=polys_4326,
        centroid_lat=centroids_4326.y.astype(float),
        centroid_lon=centroids_4326.x.astype(float),
    ).sort_values("LocationID")

    rows: list[tuple[Any, ...]] = []
    for row in work.itertuples(index=False):
        wkt = shapely.to_wkt(row.poly_4326, rounding_precision=6)
        rows.append(
            (
                int(row.LocationID),
                wkt,
                str(row.poly_4326.geom_type),
                float(row.centroid_lat),
                float(row.centroid_lon),
            )
        )
    return rows, repaired_count


def load_reference_tables(
    *,
    landing_dir: Path | str | None = None,
    db_path: Path | str | None = None,
    temp_dir: Path | str | None = None,
    memory_limit: str | None = None,
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Replace stage.taxi_zone and stage.taxi_zone_shape transactionally."""
    started_at = utc_now_naive()
    settings = get_settings()
    resolved_landing = Path(landing_dir) if landing_dir is not None else settings.landing_dir
    lookup_csv = resolved_landing / "taxi_zone_lookup.csv"
    zones_zip = resolved_landing / "taxi_zones.zip"

    if not lookup_csv.exists():
        raise FileNotFoundError(f"Missing taxi_zone_lookup.csv: {lookup_csv}")
    if not zones_zip.exists():
        raise FileNotFoundError(f"Missing taxi_zones.zip: {zones_zip}")

    lookup_df = load_lookup_frame(lookup_csv)
    shape_rows, repaired_count = build_zone_shapes(zones_zip)

    lookup_rows = [
        (int(r.LocationID), str(r.Borough), str(r.Zone), str(r.service_zone))
        for r in lookup_df.itertuples(index=False)
    ]
    lookup_ids = {r[0] for r in lookup_rows}
    shape_ids = {r[0] for r in shape_rows}
    missing_geometry_ids = sorted(lookup_ids - shape_ids)
    orphan_geometry_ids = sorted(shape_ids - lookup_ids)

    con = connect_duckdb(db_path, temp_dir=temp_dir, memory_limit=memory_limit)
    try:
        con.execute("BEGIN TRANSACTION;")
        try:
            con.execute("DELETE FROM stage.taxi_zone;")
            con.executemany(
                """
                INSERT INTO stage.taxi_zone (LocationID, Borough, Zone, service_zone)
                VALUES (?, ?, ?, ?)
                """,
                lookup_rows,
            )
            con.execute("DELETE FROM stage.taxi_zone_shape;")
            con.executemany(
                """
                INSERT INTO stage.taxi_zone_shape (
                    LocationID, wkt_epsg4326, geometry_type, centroid_lat, centroid_lon
                )
                VALUES (?, ?, ?, ?, ?)
                """,
                shape_rows,
            )
            log_etl_step(
                con,
                batch_id,
                "load_reference_data",
                "SUCCESS",
                row_count=len(lookup_rows) + len(shape_rows),
                started_at=started_at,
            )
            con.execute("COMMIT;")
        except Exception as exc:
            safe_rollback(con)
            log_etl_step(
                con,
                batch_id,
                "load_reference_data",
                "FAILED",
                error_message=str(exc),
                started_at=started_at,
            )
            mark_batch_failed(con, batch_id)
            raise
    finally:
        con.close()

    return {
        "taxi_zone_rows": len(lookup_rows),
        "taxi_zone_shape_rows": len(shape_rows),
        "repaired_geometry_count": repaired_count,
        "missing_geometry_ids": missing_geometry_ids,
        "orphan_geometry_ids": orphan_geometry_ids,
    }


@data_loader
def load_reference_data(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Mage AI data_loader block entrypoint for TLC reference CSV + shapefile."""
    upstream = find_upstream_dict(
        args, "batch_id", fallback={}, label="load_reference_data"
    )
    return load_reference_tables(
        landing_dir=kwargs.get("landing_dir"),
        db_path=kwargs.get("db_path"),
        temp_dir=kwargs.get("temp_dir"),
        memory_limit=kwargs.get("memory_limit"),
        batch_id=kwargs.get("batch_id") or upstream.get("batch_id"),
    )
