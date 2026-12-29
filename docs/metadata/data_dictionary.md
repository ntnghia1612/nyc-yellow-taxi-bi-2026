# Data Dictionary & Architecture Decisions — NYC Yellow Taxi BI 2024–2025

## 1. Attribution & Relationship to `project_Demo`
This project follows the official course lab scaffolding from instructor **Tiết Gia Hồng** (`project_Demo` & Topic 3 DuckDB Guide: `dbt_transformer/{model,snapshot}`, Mage AI orchestration on `localhost:6789`, DuckDB with `extensions: [parquet]`, `etl.metadata`, and `ROLLUP`+`CUBE` pattern). All NYC Taxi rules (`DQ01–DQ16`), requirement codes (`AR-B1..B8`, `AR-A1..A5`, `AR-DQ`), empirical threshold justifications (Phase 1A), SCD2 snapshot, and 10 Power BI marts are independently designed by our team.

### Intentional Upgrades Over `project_Demo`
| Area | `project_Demo` Baseline | Our Upgrade (`nyc-yellow-taxi-bi-2026`) | Why It Matters at ~90M Rows |
| :--- | :--- | :--- | :--- |
| Paths & Runtime | Hardcoded `C:/TGHONG/...` paths | `pathlib.Path` + env vars (`DUCKDB_PATH`, `DUCKDB_TEMP_DIR`, `DUCKDB_MEMORY_LIMIT`); Option A (`uv` Windows + Docker Mage AI) | Portable across teammates and Windows/Linux container without `numpy<2` conflicts |
| DuckDB Schemas | `stage`, `dds`, `etl` + dbt default `main_stage`/`main_dds`/`main_olap` prefixes | Clean `stage`, `dds`, `olap`, `etl`, `audit` enforced via `dbt_transformer/macros/generate_schema_name.sql` | Eliminates schema prefix drift across SQL, dbt, Mage exporters, and docs |
| Watermark Atomicity | `duckdbloader.py` updates `etl.metadata.lset = CURRENT_TIMESTAMP` right after staging | `duckdbloader.py` sets `file_checkpoint.status = 'STAGED'` only; `custom/commit_watermark.py` commits `lset = cet` strictly after `dbt snapshot`, `dbt run`, and `dbt test` pass | Prevents advancing watermark on broken or failed DW builds |
| Loading & Dedup | Pandas `con.register(...)` + `TRUNCATE TABLE` | DuckDB SQL streaming (`read_parquet(..., union_by_name=true)`) + transactional `DELETE + INSERT` per `source_file_id` (incl. `audit.duplicate_log`) | Avoids OOM on `89,892,322` rows and makes TLC re-publish reloads idempotent |
| OLAP Cube | `date_level` (DuckDB guide) OR `grouping_id` (Postgres guide) | Includes **both** `date_level` and `grouping_id` bitmask + additive sums/counts only (no pre-averaged ratios) | Prevents `'ALL'` double-counting and average-of-averages bias |

## 2. Four Data Warehouse Characteristics (CLO `G3.2`)
| Characteristic | How Realized in Our Warehouse |
| :--- | :--- |
| **Subject-Oriented** | Centered on NYC Yellow Taxi trip operations: volume, passengers, revenue, payment mix, spatial flows, speed/tip behavior, and data quality |
| **Integrated** | Combines 3 heterogeneous sources (24 monthly Parquet files, CSV lookup, Shapefile ZIP) into unified keys via `LocationID` (`keep_default_na=False`) and reconciles 2024 (19-col) vs. 2025 (20-col, `cbd_congestion_fee`) schemas |
| **Time-Variant** | Stores 24 months (`2024-01-01..2025-12-31`, `89,892,258` Fact rows) with dual pickup/dropoff date & minute-level time keys, enabling MoM, YoY, and leap-year-normalized comparisons |
| **Nonvolatile** | Read-only analytical schemas (`dds`, `olap`); historical months change only on explicit TLC re-publish (`sha256` change detection with transactional per-file reload), while `snap_taxi_zone` preserves zone revision history via SCD Type 2 |

## 3. Multidimensional Modeling Rationale (CLO `G3.3`)
- **Star Schema over Snowflake:** All 7 primary dimensions join directly to `dds.fact_taxi_trip` (1-hop joins), keeping DuckDB analytical queries and Power BI relationships fast and intuitive. Hierarchies (`Year -> Quarter -> Month -> Day`, `Time Period -> Hour -> Minute`, `Location Group -> Borough -> Zone`) live denormalized inside their respective dimension tables.
- **Why Single Fact Table (`dds.fact_taxi_trip`):** Every source record already represents one complete trip event with pickup/dropoff timestamps, locations, passenger count, distance, rate code, payment type, and all fare components. There are no separate passenger-level or multi-payment child tables; splitting would duplicate keys and complicate financial reconciliation. Role-playing dimensions (`dim_date`, `dim_time`, `dim_location`) distinguish pickup vs. drop-off cleanly.
- **Why `dim_location_geometry` Is an Outrigger:** Polygon WKT strings for 263 zones are large (~hundreds of KB); storing them once keyed by `location_key` (1:0..1 from `dim_location`) avoids duplicating geometry across `89,892,258` fact rows.
- **Why `snap_taxi_zone` Uses SCD Type 2:** Activates `dbt_transformer/snapshot/` meaningfully with `strategy='check'` on (`zone_name`, `borough_name`, `service_zone`) keyed by `LocationID`. Currently TLC provides only a single snapshot revision, so `dim_location` serves SCD1 current labels while `snap_taxi_zone` captures historical zone dictionary changes automatically if TLC publishes revisions in the future.

## 4. Five DuckDB Schemas & Table Catalog

### 4.1 `stage` Schema
| Table | Grain | Load Pattern | Notes |
| :--- | :--- | :--- | :--- |
| `stage.yellow_trip` | 1 raw row per monthly Parquet file | Transactional `DELETE + INSERT` by `source_file_id` | Unified 20 canonical columns (`cbd_congestion_fee = NULL` for 2024 schema-level missing) + `source_file_id`, `source_row_number`, `source_batch_id` |
| `stage.taxi_zone` | 1 row per `LocationID` (`265` rows) | Full replace | Read via `pd.read_csv(..., keep_default_na=False, dtype=str)` to preserve literal `'N/A'` (IDs `264`, `265`) and `'Unknown'` (`264`) |
| `stage.taxi_zone_shape` | 1 polygon per `LocationID` (`263` rows) | Full replace | Read from `taxi_zones.zip` nested member `taxi_zones/taxi_zones.shp`; repair invalid geometries in `EPSG:2263` -> compute centroids in `EPSG:2263` -> reproject WKT & centroids to `EPSG:4326` |
| `stage.clean_trip` | 1 row per deduplicated in-window trip in current batch | Full replace per batch | Runs `DQ01` (20-col NULL-safe dedup) first, then `DQ03` (Analysis Window), then computes derived measures, residuals, flags, and `primary_dq_reason` |

### 4.2 `dds` Schema (Star Schema + SCD2 Snapshot)

#### `dds.fact_taxi_trip` (Expected `89,892,258` rows for 2024–2025)
- **Grain:** One deduplicated NYC Yellow Taxi trip record with `tpep_pickup_datetime` inside `[2024-01-01 00:00:00, 2026-01-01 00:00:00)` after removing exact 20-column within-file duplicates (`DQ01`: `5` rows) and out-of-window pickups (`DQ03`: `59` rows).

| Group | Column | DuckDB Type | Nullable | Rule / Definition |
| :--- | :--- | :--- | :--- | :--- |
| Keys (11) | `trip_key` (PK) | `VARCHAR` | No | Deterministic hash of length-prefixed/JSON `[source_file_id, source_row_number]` |
| Keys | `pickup_date_key`, `dropoff_date_key` (FK) | `INTEGER` | No | `YYYYMMDD` -> `dim_date.date_key`; drop-off wrapped in `COALESCE(dd.date_key, 0)` (handles `2026-01-05` etc.) |
| Keys | `pickup_time_key`, `dropoff_time_key` (FK) | `INTEGER` | No | `minute_of_day + 1` -> `dim_time.time_key` (`0` reserved for Missing) |
| Keys | `pickup_location_key`, `dropoff_location_key` (FK) | `INTEGER` | No | Equals `LocationID` -> `dim_location.location_key` (`0` reserved for Missing/orphan) |
| Keys | `vendor_key` (FK) | `INTEGER` | No | `1->1(CMT)`, `2->2(VTS)`, `6->3(Myle)`, `7->4(Helix)`, missing -> `0` |
| Keys | `rate_code_key` (FK) | `INTEGER` | No | `1..6 -> 1..6`, `99 -> 7 (Null/Unknown)`, missing -> `0` (`DQ13`) |
| Keys | `payment_type_key` (FK) | `INTEGER` | No | `0..6 -> 1..7` (`0=Flex Fare` -> key `1`), missing -> `0` (`DQ13`) |
| Keys | `trip_profile_key` (FK) | `INTEGER` | No | Junk dim deterministic key (`4 × 6 × 3 = 72` combos + key `0`) |
| Raw Timestamps (2) | `pickup_ts`, `dropoff_ts` | `TIMESTAMP` | No | NYC local wall-clock timestamps as published by TLC |
| Lineage (7) | `source_file_id` | `INTEGER` | No | `YYYYMM` (e.g., `202401`) |
| Lineage | `source_row_number` | `BIGINT` | No | 1-based row position inside source Parquet file |
| Lineage | `record_hash` | `VARCHAR` | No | Deterministic hash of all 20 normalized columns with explicit NULL sentinel |
| Lineage | `source_batch_id` | `VARCHAR` | No | Batch identifier (`LOAD_yyyymmdd_hhmmss`) |
| Lineage | `rule_version` | `INTEGER` | No | Business rule version (`1`) |
| Lineage | `dw_created_at`, `dw_updated_at` | `TIMESTAMP` | No | Load/update audit timestamps |
| Operational (4) | `trip_distance` | `DOUBLE` | Yes | Miles reported by taximeter |
| Operational | `passenger_count` | `INTEGER` | Yes | Driver-entered passenger count (`NULL` on Flex Fare) |
| Operational | `trip_duration_sec` | `DOUBLE` | Yes | `EPOCH(dropoff_ts - pickup_ts)` |
| Operational | `avg_speed_mph` | `DOUBLE` | Yes | `trip_distance / (trip_duration_sec / 3600.0)` when `trip_duration_sec >= 60 AND trip_distance > 0` |
| Monetary (15) | `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `congestion_surcharge`, `airport_fee`, `cbd_congestion_fee`, `total_amount` | `DECIMAL(18, 2)` | `cbd`/fees Yes | Raw rounded values; `cbd_congestion_fee` NULL for 2024 schema-missing (`DQ15`) |
| Monetary | `total_amount_ex_cbd` | `DECIMAL(18, 2)` | Yes | `total_amount - COALESCE(cbd_congestion_fee, 0)` for YoY comparison (`AR-A4`) |
| Monetary | `known_component_sum` | `DECIMAL(18, 2)` | No | Sum of `COALESCE(component, 0)` across all 9 fare/tax/fee/tip/surcharge cols |
| Monetary | `amount_residual_known` | `DECIMAL(18, 2)` | Yes | `total_amount - known_component_sum` (populated even on Flex Fare) (`DQ09`) |
| Monetary | `amount_residual_strict` | `DECIMAL(18, 2)` | Yes | `NULL` if any non-CBD fee component or `total_amount` is `NULL`; else `amount_residual_known` (`DQ09`) |
| Monetary | `trip_tip_pct` | `DECIMAL(18, 4)` | Yes | `100.0 * tip_amount / fare_amount` when `tip_eligible_count = 1` (`DQ11`) |
| KPI Counts (8) | `recorded_trip_count`, `valid_trip_count`, `revenue_eligible_count`, `passenger_eligible_count`, `speed_eligible_count`, `tip_eligible_count`, `pickup_eligible_count`, `dropoff_eligible_count` | `TINYINT` (`0`/`1`) | No | Additive eligibility masks per `GEMINI.md` Section 5 |
| Descriptive Flags (4) | `is_flex_fare`, `is_cbd_applicable`, `is_pickup_mappable`, `is_dropoff_mappable` | `TINYINT` (`0`/`1`) | No | `is_cbd_applicable = 1` for pickup `>= 2025-01-05` per trip (`DQ15`) |
| Atomic Issue Flags (11) | `is_negative_fare`, `is_negative_total`, `is_amount_over_cap`, `is_distance_nonpositive`, `is_distance_outlier`, `is_duration_invalid`, `is_speed_outlier`, `is_passenger_unknown`, `is_total_inconsistent`, `is_fee_component_missing`, `is_suspected_duplicate` | `TINYINT` (`0`/`1`, `is_total_inconsistent` nullable) | `is_total_inconsistent` Yes | `is_total_inconsistent = NULL` when non-CBD component is missing (`DQ09`) |
| Summary DQ (3) | `is_invalid_trip` | `TINYINT` (`0`/`1`) | No | `1` when `valid_trip_count = 0` (distinct from `quality_issue_count > 0`) |
| Summary DQ | `quality_issue_count` | `TINYINT` | No | Sum of the 11 atomic issue flags currently `= 1` (`COALESCE(flag, 0)`) |
| Summary DQ | `primary_dq_reason` | `VARCHAR` | No | Strict first-match precedence: `DURATION_INVALID` -> `NEGATIVE_OR_ZERO_TOTAL` -> `NEGATIVE_FARE` -> `AMOUNT_OVER_CAP` -> `DISTANCE_NONPOSITIVE` -> `DISTANCE_OUTLIER` -> `SPEED_OUTLIER` -> `SUSPECTED_DUPLICATE` -> `PASSENGER_UNKNOWN` -> `FEE_COMPONENT_MISSING` -> `TOTAL_INCONSISTENT` -> `CLEAN` |

#### Dimension Tables, Outrigger & SCD2 Snapshot
| Table | PK | Rows (incl. key `0`) | SCD Type | Key Attributes & Hierarchy |
| :--- | :--- | ---: | :--- | :--- |
| `dds.dim_date` | `date_key` | `733` | Type 0 | `2024-01-01..2026-01-01` + key `0`; `Year -> Quarter -> Month -> Day`; `year_month`, `year_quarter`, `days_in_month`, `is_analysis_window` (`false` for `2026-01-01` & `0`), `is_weekend`, `is_holiday`, `holiday_name` (US federal) |
| `dds.dim_time` | `time_key` | `1,441` | Type 0 | `minute_of_day + 1` (`0..1439`) + key `0`; `Time Period -> Hour -> Minute`; 5 buckets (`Early Morning 00–05`, `Morning 06–11`, `Afternoon 12–16`, `Evening 17–20`, `Night 21–23`) |
| `dds.dim_location` | `location_key` | `266` | Type 1 | `LocationID` + key `0`; `Location Group -> Borough -> Zone` (all 5 NYC boroughs explicit: `Manhattan`, `Queens`, `Brooklyn`, `Bronx`, `Staten Island`; plus `EWR`, `Unknown`, `Outside NYC` [N/A], `Missing`); `service_zone`, `is_airport` (`1`, `132`, `138`), `has_geometry` (`0` for `264`, `265`, `0`) |
| `dds.snap_taxi_zone` | `dbt_scd_id` | `265+` | **Type 2** | Active `dbt snapshot` tracking changes to `zone_name`, `borough_name`, `service_zone` per `LocationID` (`dbt_valid_from`, `dbt_valid_to`) |
| `dds.dim_location_geometry` | `location_key` | `263` | Type 1 | Outrigger 1:0..1 for `dim_location`; `wkt_epsg4326`, `geometry_type`, `centroid_lat`, `centroid_lon` (computed in `EPSG:2263`, transformed to `EPSG:4326`) |
| `dds.dim_vendor` | `vendor_key` | `5` | Type 1 (seed) | `1=CMT`, `2=VTS`, `6=Myle`, `7=Helix`, key `0`; `is_core_vendor` (`1` for CMT & VTS) |
| `dds.dim_rate_code` | `rate_code_key` | `8` | Type 1 (seed) | `1..6`, `99=Null/Unknown` (key `7`), key `0`; `Rate Group -> Rate Code` |
| `dds.dim_payment_type` | `payment_type_key` | `8` | Type 1 (seed) | `0=Flex Fare` (key `1`), `1..6` (keys `2..7`), key `0`; `Payment Group -> Payment Type` |
| `dds.dim_trip_profile` | `trip_profile_key` | `73` | Type 0 | Junk dimension: `passenger_group` (4) × `distance_band` (6) × `store_and_fwd_flag` (`N`/`Y`/`Missing`, 3) + key `0` |

### 4.3 `olap` Schema (Cube + 10 Power BI Marts)
| Table | Grain | Requirement Codes | Key Contents |
| :--- | :--- | :--- | :--- |
| `olap.cube_taxi_trip` | `ROLLUP(year, quarter, month) × CUBE(borough, vendor, payment_type, rate_code)` | `AR-B8`, `AR-A2`, `G5.2` | Explicit `date_level` (`Year`/`Quarter`/`Month`/`All`) + `grouping_id` bitmask; additive sums & counts only |
| `olap.pbi_daily_kpi` | `pickup_date_key` | `AR-B1`, `AR-B8`, `AR-A4` | Daily trips, valid trips, passengers, revenue, revenue ex-CBD, negative total sum, `DQ16` coverage numerators/denominators |
| `olap.pbi_monthly_decomp` | `year_month × rate_code_key` (plus summary) | `AR-A2`, `AR-A3`, `AR-A4` | `days_in_month`, `daily_avg_*`, all 9 fee component sums, `amount_residual_known` sum, `cbd_congestion_fee`, revenue ex-CBD, `DQ16` coverage for May/June & YoY decompositions |
| `olap.pbi_zone_vendor_time` | `pickup_date_key × hour_number × pickup_location_key × vendor_key` *(benchmark size in Phase 3; split if > ~2–3M rows)* | `AR-B2`, `AR-B6`, `AR-B8`, `AR-A5b` | Zone × Vendor × Date × Hour revenue, trips, valid trips, passengers, duration/distance/speed numerators & denominators |
| `olap.pbi_payment_zone_month` | `year_month × pickup_location_key × payment_type_key` | `AR-B3` | Trips & revenue by Payment Type × Borough & Zone × Year-Month |
| `olap.pbi_pickup_dropoff_time` | `event_type ('pickup'\|'dropoff') × year_month × day_of_week × hour_number` | `AR-B4`, `AR-A5b` | Pickups strictly on **pickup ts**, drop-offs strictly on **dropoff ts**, plus pickup-side revenue/speed performance sums |
| `olap.pbi_trip_profile` | `year_month × trip_profile_key × rate_code_key` | `AR-B5` | `valid_trip_count` (primary) + `recorded_trip_count` (reference) by passenger group × rate code × distance band |
| `olap.pbi_top_routes` | `year_month × pickup_location_key × dropoff_location_key` | `AR-B7` | Directional `PU -> DO` valid trip counts & revenue; retains self-loops (`PU = DO`) and zones `264`/`265` with explicit flags |
| `olap.pbi_rate_code_perf` | `year_month × rate_code_key` | `AR-A1` | Additive numerators/denominators for Tip % (fare-weighted primary + trip-mean secondary) & Speed (distance-weighted primary + trip-mean secondary) + `is_low_sample` (`n < 100`) |
| `olap.pbi_zone_spatial` | `year_month × location_key` | `AR-A5a`, `AR-B6` | Dynamic monthly Pickup AND Drop-off volume + `has_geometry` + performance KPI sums for Choropleth Shape Map & `"Outside Map"` card |
| `olap.pbi_dq_audit` | `year_month × vendor_key × payment_type_key × borough × primary_dq_reason × is_invalid_trip` | `AR-DQ` | All flagged & invalid trips (retains valid trips with non-fatal flags) + `quality_issue_count` distribution |

### 4.4 `etl` and `audit` Schemas
| Table | Schema | Purpose |
| :--- | :--- | :--- |
| `etl.metadata` | `etl` | Watermark state `(source_name PK, lset TIMESTAMP, cet TIMESTAMP)`; `lset` advances ONLY via `custom/commit_watermark.py` post-`dbt test` |
| `audit.etl_batch` | `audit` | One row per pipeline run (`batch_id`, `started_at`, `finished_at`, `status`, `lset_before`, `cet`, `rule_version`) |
| `audit.etl_step_log` | `audit` | Per-block start/end timestamps, row counts, status, error trace |
| `audit.source_manifest` | `audit` | Upserted from `source_manifest.json` (`file_name`, `file_type`, `year_month`, `source_url`, `etag`, `byte_size`, `row_count`, `column_names`, `sha256`, `downloaded_at`) |
| `audit.file_checkpoint` | `audit` | Per-file status (`PENDING`/`STAGED`/`COMPLETED`/`FAILED`) & `sha256`; enables safe skip & TLC re-publish detection |
| `audit.test_log` | `audit` | Historical results of every `dbt test` per `batch_id` |
| `audit.duplicate_log` | `audit` | Exact 20-col duplicates removed by `DQ01` (deleted & re-inserted by `source_file_id` on reload) |

## 5. Seven Metadata Categories
| Category | Question Answered | Stored Where |
| :--- | :--- | :--- |
| Data Definition & Mapping | What does each column mean and how is it derived? | `docs/metadata/data_dictionary.md`, `source_to_target_mapping.csv`, SQL/Python comments |
| Data Structure | What schemas, tables, types, and keys exist? | `dbt_transformer/` models, `schema.yml`, `init_duckdb.py` |
| Source System | Which files were ingested, schemas, row counts, SHA-256? | `audit.source_manifest`, `docs/metadata/source_manifest_snapshot.json` |
| ETL Process | DAG order, watermark (`LSET`/`CET`), batch checkpoints? | `pipelines/nyc_taxi_bi_pipeline/metadata.yaml`, `etl.metadata`, `audit.file_checkpoint` |
| Data Quality | Which rules apply and which rows violated them? | `DQ01–DQ16`, `fact_taxi_trip` flags + `primary_dq_reason`, `audit.duplicate_log`, `pbi_dq_audit` |
| Audit / Operational | When did each batch run and did tests pass? | `audit.etl_batch`, `audit.etl_step_log`, `audit.test_log` |
| Usage Metadata | Who views the dashboard and when? | **Not yet implemented** (Power BI Desktop runs locally; requires Power BI Service workspace logs) |

## 6. Empirical Threshold Justifications (`rule_version = 1`, Phase 1A Grounded)
All quantiles below are DuckDB `approx_quantile` (T-Digest) across all `89,892,322` raw rows from `docs/profiling/profiling_report.md`.

| Rule / Metric | Cutoff (`v1`) | Empirical Quantiles / Min–Max | Flagged Rows (%) | Justification |
| :--- | :--- | :--- | ---: | :--- |
| `trip_duration_sec` | `60..86,400 sec` | min `-3,088,339`, p50 `795.5`, p95 `2,626.8`, p99 `4,274.4`, p99.9 `11,024.6`, max `892,846` | `1,593,446` (`1.7726%`) | Removes clock inversions (`3,810`), zero-duration Helix records (`536,131` of `556,004`), `<60s` aborted taps, and `>24h` stuck meters (`582`) |
| `trip_distance` | `(0, 100] mi` | min `0.0`, p50 `1.80`, p95 `13.41`, p99 `19.81`, p99.9 `37.07`, max `398,608.62` | `2,183,746` (`2.4293%`) | `p99.9` is `37.1 mi`; `100 mi` retains legitimate regional/airport rides while excluding `4,483` GPS/meter spikes (raw avg `5.99 mi` vs. valid `3.47 mi`); `distance=0` (`2,179,263`) excluded from Valid but **kept** in Revenue Eligible (`1,705,185` rows, `\$58.58M`) |
| `avg_speed_mph` | `(0, 80] mph` | min `0.0001`, p50 `9.39`, p95 `24.25`, p99 `34.47`, p99.9 `53.12`, max `5,379,164.6` | `8,745` (`0.0097%`) | `p99.9` is `53.1 mph`; `80 mph` captures highway runs while trimming `0.0097%` impossible speeds; does NOT drop from `dropoff_eligible` (`8,744` retained) |
| `fare_amount` | `[0, 1,000] USD` | min `-2,261.20`, p50 `13.77`, p95 `61.25`, p99 `79.64`, p99.9 `154.49`, max `863,372.12` | `3,579,735` (`3.9822%`) | `p99.9` is `\$154.49`; only `91` rows exceed `\$1,000`; negative fares reported separately, never labeled "refunds" |
| `total_amount` | `(0, 1,000] USD` | min `-2,265.45`, p50 `21.15`, p95 `79.93`, p99 `104.95`, p99.9 `185.97`, max `863,380.37` | `1,595,056` (`1.7744%`) | `p99.9` is `\$185.97`; only `128` rows exceed `\$1,000`; negative total sum `-\$41.83M` reported separately |
| `tip_fare_ratio_cc` | `<= 2.0 (200%)` | min `0.00`, p50 `0.2611`, p95 `0.4132`, p99 `0.5393`, p99.9 `1.3303`, max `133.4639` | `16,466` (`0.0183%`) | `p99.9` is `133%`; capping at `200%` trims only `0.0183%` extreme typos (up to `13,346%`) while keeping generous tips |
| `passenger_count` | `1..6 pax` | min `0`, p50 `1`, p95 `3`, p99 `4.67`, p99.9 `6`, max `9` | `16,364,972` (`18.2051%`) | Standard NYC Yellow Taxi max seating is 5–6; only `430` rows exceed `6`; `15,703,126` NULLs match Flex Fare (`payment_type=0`) 1-to-1 |
| `cbd_congestion_fee` (`DQ15`) | Active `>= 2025-01-05` | `2024` files: schema-missing; **21 rows dated 2024** (earliest `2007-12-05T18:45:00`) & **401 rows in 2025-01-01..04** sit inside 2025 Parquet files with non-null/`>0` CBD | Per-trip flag `is_cbd_applicable` | Confirms `is_cbd_applicable` MUST be stored per trip (not per file) and YoY comparisons need `total_amount_ex_cbd` |
| Low-Sample Badge | `n < 100` | `RatecodeID=6` has only `3` tip-eligible trips (`64.72%`); `payment_type=5` has only `7` total rows | Visual badge | Prevents misleading rankings from tiny sample sizes |

### Note on Reference File Profiling Quirk
- In Phase 1A, `taxi_zone_lookup.csv` was intentionally loaded with `dtype=str, keep_default_na=False`, so string `min/max` on `LocationID` displays lexicographically (`'1'`..`'99'`), while integer domain validation verified `265` unique IDs (`1..265`) and `0` orphan PU/DO references.

## 7. Key Business Metric Formulas & Decomposition Rules
- **Tip % (`AR-A1`):**
  - Primary (fare-weighted): `100.0 * SUM(tip_amount * tip_eligible_count) / NULLIF(SUM(fare_amount * tip_eligible_count), 0)` (`21.98%` overall on Phase 1A baseline).
  - Secondary (trip-mean): `SUM(trip_tip_pct * tip_eligible_count) / NULLIF(SUM(tip_eligible_count), 0)` (`24.86%` overall on Phase 1A baseline).
- **Speed (`AR-A1`):**
  - Primary (distance-weighted physical mean): `SUM(trip_distance * speed_eligible_count) / NULLIF(SUM((trip_duration_sec / 3600.0) * speed_eligible_count), 0)`.
  - Secondary (trip-mean): `SUM(avg_speed_mph * speed_eligible_count) / NULLIF(SUM(speed_eligible_count), 0)`.
- **Revenue-per-Trip Decomposition (`AR-A3`, accounting attribution — not causal proof):**
  - Step 1: `ΔR = E_volume + E_amount`, where `E_volume = (N1 - N0) * RPT0`, `E_amount = N1 * (RPT1 - RPT0)`.
  - Step 2a (by component): `ΔRPT = Σ Δ(component_i / N) + Δ(amount_residual_known / N)` (separating `cbd_congestion_fee` for YoY).
  - Step 2b (Rate Code mix vs. rate): `ΔRPT = Σ (w1_k - w0_k) * RPT0_k + Σ w1_k * (RPT1_k - RPT0_k)`.
- **Normalized YoY / MoM (`AR-A4`):** Always pair raw deltas with `daily_avg_revenue = R / days_in_month` (leap year `2024-02` = 29d vs. `2025-02` = 28d), `revenue_ex_cbd`, `passenger_coverage`, and `revenue_coverage`.

## 8. OLAP Operation Justification Matrix (CLO `G5.2`)
| Code | PDF Requirement | Target Mart / Cube | Dimensions Used | Primary OLAP Operations | Justification |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `AR-B1` | Basic #1: Trips & pax by Day -> Month -> Year | `pbi_daily_kpi` | `dim_date` | Roll-up, Drill-down | Navigates hierarchical `Year -> Quarter -> Month -> Day` totals without double-counting |
| `AR-B2` | Basic #2: Revenue by Borough/Zone × Vendor × Date/Hour/Month/Year | `pbi_zone_vendor_time` | `dim_location`, `dim_vendor`, `dim_date`, `dim_time` | Dice, Drill-down | Filters multi-dimensional slices (e.g., Manhattan × CMT/VTS × date & hour) and drills Borough -> Zone, Period -> Hour |
| `AR-B3` | Basic #3: Trips by Payment Type × Borough/Zone × Month | `pbi_payment_zone_month` | `dim_payment_type`, `dim_location`, `dim_date` | Pivot, Roll-up | Cross-tabulates payment shares against `year_month` and rolls Zone -> Borough & Payment -> Group |
| `AR-B4` | Basic #4: Pickups & drop-offs by Time Period / DOW / Month | `pbi_pickup_dropoff_time` | `dim_time`, `dim_date` | Pivot, Drill-down, Slice | Slices `pickup` vs `dropoff` (preventing double-count), pivots Period × DOW, drills Period -> Hour |
| `AR-B5` | Basic #5: Trips by Pax Group × Rate Code × Distance Band | `pbi_trip_profile` | `dim_trip_profile`, `dim_rate_code` | Dice, Pivot | Multi-dimensional cross-cut across junk-dim profile and rate code |
| `AR-B6` | Basic #6: Borough/Zone transport performance dashboard | `pbi_zone_spatial`, `pbi_zone_vendor_time`, `pbi_dq_audit` | `dim_location`, `dim_date` | Drill-down, Slice | Rolls Zone -> Borough KPIs (volume, pax, revenue, distance, speed, tip %, invalid rate) |
| `AR-B7` | Basic #7: Top N most popular routes | `pbi_top_routes` | `dim_location` (PU & DO), `dim_date` | Dice, Slice | Filters origin/destination zone pairs & `year_month`, ranks Top N dynamically |
| `AR-B8` | Basic #8: Total revenue | `cube_taxi_trip`, `pbi_daily_kpi` | `dim_date`, `dim_location` | Roll-up | Aggregates grand total Revenue Eligible, Recorded Gross Amount, RPT, and negative amounts separately |
| `AR-A1` | Adv #1: Tip % & speed by Rate Code | `pbi_rate_code_perf` | `dim_rate_code` | Slice, Roll-up | Compares tip/speed across rate codes and rolls up to rate groups using additive ratio components |
| `AR-A2` | Adv #2: May vs. June revenue & why | `pbi_monthly_decomp`, `cube_taxi_trip` | `dim_date`, `dim_vendor`, `dim_location`, `dim_rate_code` | Dice, Drill-down | Isolates May vs June per year, then drills into volume/RPT, vendor, borough, rate code, Flex Fare, residual, and days-in-month |
| `AR-A3` | Adv #3: Revenue up / trips flat drivers | `pbi_monthly_decomp`, `pbi_daily_kpi` | `dim_date`, `dim_rate_code` | Slice, Drill-down | Compares two consecutive/selected months and decomposes `ΔR` into volume, component deltas, residual, and rate-code mix |
| `AR-A4` | Adv #4: Same-period MoM & YoY | `pbi_daily_kpi`, `pbi_monthly_decomp` | `dim_date` | Slice, Roll-up | Compares `t` vs `t-1` and `t-12` normalized by `days_in_month`, ex-CBD, and `DQ16` coverage |
| `AR-A5a` | Adv #5a: Pickup & drop-off spatial map | `pbi_zone_spatial` + `nyc_taxi_zones.topojson` | `dim_location`, `dim_location_geometry`, `dim_date` | Slice, Drill-down | Switches pickup/drop-off Choropleth across `year_month` and highlights zones `264`/`265` outside map |
| `AR-A5b` | Adv #5b: Borough×Month table & time-of-day trends | `pbi_zone_vendor_time`, `pbi_pickup_dropoff_time` | `dim_location`, `dim_date`, `dim_time` | Pivot, Drill-down | Pivots all 5 NYC boroughs across `year_month` and plots hourly/period performance curves |
| `AR-DQ` | Bonus Transparency: Invalid/flagged trips & root cause | `pbi_dq_audit` | `dim_vendor`, `dim_payment_type`, `dim_location`, `dim_date` | Slice, Dice | Tracks Helix `duration=0`, Flex Fare missingness, and negative/zero fares across time |

## 9. CLO `G4.2` (Data Mining) Scope Note
`BI_PROJECT_LAB_2627.pdf` lists `G4.2` (Data Mining) under Section 2 CLOs, **not** inside Section 3 Analytical Requirements or Section 5 Grading Criteria (100% weight). Pending instructor confirmation, the report will briefly explain how Data Mining complements BI/OLAP (e.g., descriptive clustering / anomaly detection such as K-Means zone segmentation or Isolation Forest on trip anomalies) as a future extension beyond the core 100% BI/DW scope.

## 10. References
- FIT-HCMUS `BI_PROJECT_LAB_2627.pdf` (CSC12107 Practical Project specification, `2026_DATH`).
- Instructor Tiết Gia Hồng, `project_Demo` & *Topic 3: Hướng dẫn tạo Cube và khai thác sử dụng PowerBI (DuckDB)*.
- NYC Taxi & Limousine Commission (TLC) Trip Record Data Dictionary (`https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page`).
