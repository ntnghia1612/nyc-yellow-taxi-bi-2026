# GEMINI.md — Project Rules & Architecture Contract (CSC12107 BI Project 2026_DATH)

## 1. Project Context & Academic Integrity
- **Course:** CSC12107 – Information Systems for Business Intelligence (FIT-HCMUS, `2026_DATH`, Instructor: Tiết Gia Hồng).
- **Standalone Workspace:** `D:\nyc-yellow-taxi-bi-2026` (brand-new clean repository; do NOT modify `d:\nyc-yellow-taxi-dwh`).
- **Dataset Scope:** NYC TLC Yellow Taxi Trip Records for **2024 & 2025** (24 monthly Parquet files), Taxi Zones Lookup CSV (265 rows), and Taxi Zones Boundary Shapefile ZIP (263 polygons; Zones 264 & 265 have no geometry). Justify 2024–2025 selection clearly in the report (schema evolution via `cbd_congestion_fee` in 2025, YoY completeness, recent data, local compute constraints).
- **Core Stack (Confirmed via `project_Demo` & Topic 3 DuckDB Lab):** Python, **Mage AI** (`http://localhost:6789`, `Run@once` + native DBT model blocks), **DuckDB** (`extensions: [parquet]`, NOT PostgreSQL — Topic 3 Postgres PDF is the alternate track), **dbt Core (`dbt-duckdb`)**, GeoPandas, Shapely, TopoJSON, PyArrow, Power BI Desktop (Parquet import), `pytest`, `ruff`, `draw.io`.
- **Runtime Execution Mode (Confirmed — Option A):** **`uv` directly on Windows** (`Python 3.11`) for `script/`, profiling, `dbt-duckdb`, GeoPandas, `pytest`, and `ruff`; **Docker Compose** (`Dockerfile` + `docker-compose.yml`, port `6789`) for **Mage AI** orchestration (keeps `mage-ai` out of the Windows `uv` lockfile so there are zero Windows dependency conflicts).
- **Originality & Attribution Rule:** Following `project_Demo` (`dbt_transformer/{model,snapshot}`, `custom/init_duckdb.py`, `data_exporters/{duckdbloader,export_parquet}.py`, `etl.metadata(source_name, lset, cet)`, and `cube_*` `ROLLUP`+`CUBE` pattern) is **confirmed official instructor scaffolding** (Tiết Gia Hồng). All NYC Taxi rule IDs (`DQ01–DQ16`), requirement codes (`AR-B1..B8`, `AR-A1..A5`, `AR-DQ`), empirical thresholds (validated via Phase 1A quantiles), organic dbt test counts, schema upgrades, and prose remain 100% original to our team; cite `project_Demo` and Topic 3 DuckDB Guide transparently.
- **Pre-Flight Confirmations (Before Final Submission):**
  1. Confirm exact submission deadline on Course Moodle (spec states `12/2026`).
  2. Confirm with instructor whether CLO `G4.2` (Data Mining) is optional or expects a brief discussion/bonus section.

## 2. Mandatory Antigravity 3-Stage Workflow
Every task or phase MUST follow these three stages strictly in order — never combine `PLAN` and `CODE` in a single prompt:
1. **PLAN (Read-Only):** Inspect relevant files and output a concise architectural plan, file list, edge cases, and test plan. **Do NOT write, edit, or execute code during PLAN.** Wait for explicit user approval.
2. **CODE (Implementation):** Create/checkout a dedicated feature branch from `main` / `origin/main` (e.g., `feat/phase-0-setup`). Write modular code with TDD (`pytest` / `dbt test`). Run all automated checks and report exact command outputs before finishing.
3. **REVIEW (Line-by-Line Audit):** Audit the diff strictly using the format `L<line>: <problem>. <fix>.` Focus on data correctness, DuckDB memory safety, schema drift, surrogate key integrity, watermark atomicity, and compliance with `DQ01–DQ16` and `AR-B1..B8` / `AR-A1..A5` / `AR-DQ`.

## 3. Strict Directory Structure Contract (`project_Demo` Aligned)
Preserve the Mage AI + dbt Core root folders and explicitly configure dbt custom paths:

```text
D:\nyc-yellow-taxi-bi-2026\
├── GEMINI.md
├── PLAN.md
├── PROMPTS_PHASE_0_1.md
├── pyproject.toml                 # Dependencies finalized once runtime env is confirmed
├── metadata.yaml                  # Mage AI project config
├── io_config.yaml                 # Mage AI IO profiles (DuckDB path)
├── custom/                        # init_duckdb.py, commit_watermark.py, audit helpers
├── data_loaders/                  # load_manifest.py, get_lset_cet.py, load_reference_data.py, load_yellow_trips.py
├── transformers/                  # clean_stage.py
├── data_exporters/                # duckdbloader.py, export_parquet.py, export_topojson.py
├── pipelines/
│   └── nyc_taxi_bi_pipeline/
│       └── metadata.yaml          # Full Mage DAG (Stage -> dbt snapshot/run -> dbt test -> Commit -> Export)
├── dbt_transformer/
│   ├── dbt_project.yml            # Declares model-paths: ["model"], snapshot-paths: ["snapshot"], macro-paths: ["macros"]
│   ├── profiles.yml               # extensions: [parquet] + DuckDB settings (memory_limit, temp_directory) + relative/env path
│   ├── macros/
│   │   └── generate_schema_name.sql # Prevents dbt default main_stage / main_dds / main_olap prefixing!
│   ├── seeds/                     # dim_vendor, dim_rate_code, dim_payment_type
│   ├── model/                     # Non-default dbt path (matches project_Demo)
│   │   ├── mage_sources.yml
│   │   ├── staging/
│   │   ├── dds/                   # 7 Dimensions + dim_location_geometry + fact_taxi_trip
│   │   └── olap/                  # cube_taxi_trip + Power BI marts
│   ├── snapshot/                  # Active SCD2 path: snap_taxi_zone.sql
│   └── tests/                     # Custom singular dbt tests & reconciliation invariants
├── script/
│   ├── download_tlc_data.py       # Automated TLC downloader + local SHA-256 & footer schema manifest
│   └── profile_raw_data.py        # Per-column profiling + schema drift + DQ01–DQ16 profiling
├── data/
│   ├── landing/                   # Raw Parquet, CSV, Shapefile ZIP, source_manifest.json (gitignored)
│   ├── duckdb/
│   │   ├── warehouse.duckdb       # Main DuckDB database (gitignored)
│   │   └── tmp/                   # Auto-created temp spill directory (gitignored)
│   └── export_parquet/            # Power BI Parquet marts + TopoJSON (gitignored)
├── tests/                         # pytest unit & integration tests
└── docs/
    ├── profiling/                 # profiling_summary.json, profiling_report.md
    ├── design/                    # 3-tier arch, Star Schema ERD, ETL workflow, wireframe, test_suite_spec.md
    └── metadata/                  # data_dictionary.md, source_to_target_mapping.csv, source_manifest_snapshot.json
```

### Mandatory `dbt_project.yml` Path Override & Custom Schema Macro
Because `project_Demo` uses singular `model/` and `snapshot/` instead of dbt defaults (`models/`, `snapshots/`), `dbt_transformer/dbt_project.yml` MUST include:

```yaml
model-paths: ["model"]
snapshot-paths: ["snapshot"]
macro-paths: ["macros"]
seed-paths: ["seeds"]
test-paths: ["tests"]
```

**Critical `dbt-duckdb` Gotcha (Observed in `project_Demo`):** With `schema: main` in `profiles.yml` and `+schema: olap` in `dbt_project.yml`, dbt concatenates them into **`main_stage`, `main_dds`, `main_olap`** (seen in `project_Demo/data_exporters/export_parquet.py`). To keep clean, consistent schema names (`stage`, `dds`, `olap`) across `init_duckdb.py`, dbt, Mage exporters, and SQL docs, add `dbt_transformer/macros/generate_schema_name.sql`:

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```

In `dbt_transformer/profiles.yml`, configure `extensions: [parquet]` and DuckDB `settings` (`memory_limit`, `temp_directory`, `preserve_insertion_order: false`), using relative/env-var paths (NEVER hardcode `C:/TGHONG/...` or any absolute OS path like `project_Demo` does).

### Intentional Upgrades Over `project_Demo` (Scale & Correctness)
- **Paths:** Relative/`pathlib.Path` + env vars instead of hardcoded `C:/TGHONG/...`.
- **Schemas:** Clean `stage`, `dds`, `olap`, `etl`, `audit` (via `init_duckdb.py` + `generate_schema_name.sql`) instead of only `stage`/`dds`/`etl` + `main_*` prefixes.
- **Watermark Atomicity:** `duckdbloader.py` sets `file_checkpoint.status = 'STAGED'` only — fixes `project_Demo`'s premature `UPDATE etl.metadata SET lset = CURRENT_TIMESTAMP` inside `duckdbloader.py`! Only `custom/commit_watermark.py` (post-`dbt test`) advances `lset`.
- **Memory & Idempotency:** DuckDB streaming SQL + transactional `DELETE + INSERT` per `source_file_id` instead of Pandas `con.register(...)` + `TRUNCATE TABLE`.
- **OLAP Cube (`cube_taxi_trip`):** Follow Topic 3 DuckDB & Postgres guides by including **both `date_level` (`'Year'/'Quarter'/'Month'/'All'`) AND `grouping_id` bitmask** alongside `ROLLUP(...)` + `CUBE(...)` so grand-total and leaf-grain parity checks are trivial and unambiguous.

## 4. DuckDB 5-Schema Architecture, Watermark Atomicity & Memory Guardrails
All warehouse objects live inside `data/duckdb/warehouse.duckdb` across 5 schemas:

| Schema | Purpose | Core Tables / Views |
| :--- | :--- | :--- |
| `stage` | Raw landing & cleaned staging | `yellow_trip`, `taxi_zone`, `taxi_zone_shape`, `clean_trip` |
| `dds` | Dimensional Data Store (Star Schema + SCD2 snapshot) | `fact_taxi_trip`, `dim_date`, `dim_time`, `dim_location`, `dim_location_geometry`, `dim_vendor`, `dim_rate_code`, `dim_payment_type`, `dim_trip_profile`, `snap_taxi_zone` (SCD2) |
| `olap` | OLAP cube & Power BI marts | `cube_taxi_trip`, `pbi_daily_kpi`, `pbi_monthly_decomp`, `pbi_zone_vendor_time`, `pbi_payment_zone_month`, `pbi_pickup_dropoff_time`, `pbi_trip_profile`, `pbi_top_routes`, `pbi_rate_code_perf`, `pbi_zone_spatial`, `pbi_dq_audit` |
| `etl` | Watermark / incremental control | `metadata(source_name, lset, cet)` |
| `audit` | Lineage, observability & checkpoints | `etl_batch`, `etl_step_log`, `source_manifest`, `file_checkpoint`, `test_log`, `duplicate_log` |

### Watermark, Re-publish Idempotency & Checkpoint Atomicity Rules
- `data_loaders/load_manifest.py` MUST upsert `data/landing/source_manifest.json` (`file_name`, `file_type`, `year_month`, `source_url`, `etag`, `byte_size`, `row_count`, `column_names`, `sha256`, `downloaded_at`) into `audit.source_manifest` before staging.
- `data_exporters/duckdbloader.py` writes staged batches and marks `audit.file_checkpoint.status = 'STAGED'`. It MUST **NOT** update `etl.metadata.lset` or set `COMPLETED`.
- **Re-published File Idempotency:** When a file's `sha256` changes (or a batch retries), staging/loading MUST `DELETE FROM ... WHERE source_file_id = ?` across **all three** affected tables (`stage.yellow_trip`, `dds.fact_taxi_trip`, and `audit.duplicate_log`) before re-inserting, inside a transaction.
- Only `custom/commit_watermark.py`, wired **strictly downstream of `dbt snapshot`, `dbt run`, AND `dbt test` (100% pass)**, may update `etl.metadata.lset = cet` and transition `audit.file_checkpoint.status` from `'STAGED'` to `'COMPLETED'`.

### DuckDB Memory & Performance Rules (~90M Rows)
- **Never** load full 24-month Yellow Taxi Parquet files into Pandas DataFrames in RAM. Use DuckDB SQL streaming (`read_parquet(..., union_by_name=true)`) or month-by-month processing.
- Auto-create `data/duckdb/tmp` (`Path.mkdir(parents=True, exist_ok=True)`) before opening DuckDB.
- Configure DuckDB sessions explicitly: `SET memory_limit = '6GB'` (overridable via `DUCKDB_MEMORY_LIMIT`), `SET temp_directory = 'data/duckdb/tmp'`, and `SET preserve_insertion_order = false` for heavy aggregations.
- During profiling on ~90M rows, prefer `approx_quantile(col, [0.5, 0.95, 0.99, 0.999])` (clearly labeled approximate) and batch columns by year rather than running exact `PERCENTILE_CONT` across all 20 columns at once.
- Store monetary columns in `dds` and `olap` as `DECIMAL(18, 2)` (or `DECIMAL(18, 4)` for per-trip ratios) to avoid floating-point drift during reconciliation.
- Never hardcode absolute OS paths; resolve paths relative to repository root via `pathlib.Path`.

## 5. Dimensional Model Contract (`dds`) & Lineage/DQ Schema
- **Surrogate Key Rule:** Every dimension uses deterministic integer surrogate keys (never `ROW_NUMBER()`). Key `0` is strictly reserved for `Missing / N/A / Out-of-Range` (NULL, co-missing values, or out-of-range drop-off dates). Source-provided `"Unknown"` codes (RatecodeID `99`, Payment `5`, LocationID `264`) MUST retain their own dimension keys and NEVER collapse into key `0` (`DQ13`).
- **7 Dimensions + 1 Geometry Outrigger + 1 Active SCD2 Snapshot:**
  - `dim_date` (`2024-01-01`..`2026-01-01` + key `0`; SCD0; `date_key = YYYYMMDD`; MUST include `is_analysis_window` boolean = `true` for `2024-01-01..2025-12-31`, `false` for `2026-01-01` & key `0`, plus `days_in_month` and US federal holidays). In `fact_taxi_trip`, wrap drop-off lookup as `COALESCE(dd.date_key, 0)` so dates outside `[2024-01-01, 2026-01-01]` never create orphan FKs.
  - `dim_time` (`0..1439` + key `0`; SCD0; `time_key = minute_of_day + 1`; 5 `time_period` buckets: `Early Morning (00–05)`, `Morning (06–11)`, `Afternoon (12–16)`, `Evening (17–20)`, `Night (21–23)` — verify bucket boundaries make analytical sense against hourly profiling curve in Phase 1A).
  - `dim_location` (265 zones + key `0`; SCD1 current view; `location_key = LocationID`; MUST read CSV with `keep_default_na=False` so `"N/A"` is preserved; includes `has_geometry`, `is_airport`, `location_group` keeping all 5 NYC boroughs explicit — never fold `Staten Island` into `"Other"`).
  - `snap_taxi_zone` (`dbt_transformer/snapshot/snap_taxi_zone.sql`; **active SCD Type 2** using `strategy='check'` on `zone_name`, `borough_name`, `service_zone` keyed by `LocationID` — tracks historical zone dictionary updates whenever TLC publishes a new CSV revision).
  - `dim_location_geometry` (263 polygons; outrigger table for `dim_location` so WKT is never repeated across ~90M fact rows; repair invalid geometries in EPSG:2263 -> compute centroids in EPSG:2263 -> transform WKT & centroids to EPSG:4326). Always join by `LocationID`, never by zone name (`DQ14`).
  - `dim_vendor` (`1=CMT`, `2=VTS`, `6=Myle`, `7=Helix` + key `0`; SCD1 seed; includes `is_core_vendor` = `1` for `CMT` & `VTS`, `0` otherwise).
  - `dim_rate_code` (`1–6`, `99=Null/Unknown` + key `0`; SCD1 seed).
  - `dim_payment_type` (`0=Flex Fare`, `1–6` + key `0`; SCD1 seed).
  - `dim_trip_profile` (Junk Dimension: 4 `passenger_group` × 6 `distance_band` × 3 `store_and_fwd_flag` (`Y`, `N`, `Missing`) + key `0`; SCD0).

### Fact Table Lineage & Quality Flag Columns (`dds.fact_taxi_trip`)
- **Lineage Columns (8):**
  - `trip_key`: deterministic MD5/SHA hash of length-prefixed/JSON-encoded `[source_file_id, source_row_number]` (avoids delimiter collisions).
  - `source_file_id`: e.g., integer `202401..202512` (matches `year_month`).
  - `source_row_number`: 1-based row position inside the source Parquet file.
  - `record_hash`: deterministic hash of all 20 normalized source columns with explicit NULL sentinel (for audit inspection; dedup itself uses exact column equality / `IS NOT DISTINCT FROM`).
  - `source_batch_id`: e.g., `LOAD_yyyymmdd_hhmmss`.
  - `rule_version`: integer starting at `1` (bump whenever any threshold changes).
  - `dw_created_at`, `dw_updated_at`: load timestamps.
- **Descriptive Flags (4):** `is_flex_fare`, `is_cbd_applicable`, `is_pickup_mappable`, `is_dropoff_mappable`.
- **Atomic Issue Flags (11) — used to compute `quality_issue_count` (treating `NULL` as `0`):**
  1. `is_negative_fare` (`fare_amount < 0`)
  2. `is_negative_total` (`total_amount < 0`)
  3. `is_amount_over_cap` (`total_amount > 1000 OR fare_amount > 1000`)
  4. `is_distance_nonpositive` (`trip_distance <= 0 OR trip_distance IS NULL`)
  5. `is_distance_outlier` (`trip_distance > 100`)
  6. `is_duration_invalid` (`dropoff <= pickup OR trip_duration_sec < 60 OR trip_duration_sec > 86400 OR pickup/dropoff IS NULL`)
  7. `is_speed_outlier` (`avg_speed_mph > 80`)
  8. `is_passenger_unknown` (`passenger_count IS NULL OR passenger_count <= 0 OR passenger_count > 6`)
  9. `is_total_inconsistent` (`CASE WHEN is_non_cbd_component_missing = 1 OR total_amount IS NULL THEN NULL WHEN ABS(amount_residual_strict) > 0.01 THEN 1 ELSE 0 END`)
  10. `is_fee_component_missing` (any fee/tax/surcharge column is `NULL`; check `cbd_congestion_fee` ONLY when `is_cbd_applicable = 1`)
  11. `is_suspected_duplicate` (`DQ02` 7-column near-duplicate)
- **Aggregate Quality Columns:**
  - `quality_issue_count`: sum of the 11 atomic issue flags currently `= 1` (`COALESCE(flag, 0)`).
  - `is_invalid_trip`: `1` when `valid_trip_count = 0`, else `0` (clearly distinguished from `quality_issue_count > 0`, because a valid trip can still carry `is_passenger_unknown`, `is_fee_component_missing`, `is_total_inconsistent`, `is_speed_outlier`, or `is_suspected_duplicate`).
  - `primary_dq_reason`: **strict first-match precedence order** (mutually exclusive):
    1. `DURATION_INVALID` (`is_duration_invalid = 1`)
    2. `NEGATIVE_OR_ZERO_TOTAL` (`total_amount <= 0 OR total_amount IS NULL`)
    3. `NEGATIVE_FARE` (`fare_amount < 0 OR fare_amount IS NULL`)
    4. `AMOUNT_OVER_CAP` (`is_amount_over_cap = 1`)
    5. `DISTANCE_NONPOSITIVE` (`is_distance_nonpositive = 1`)
    6. `DISTANCE_OUTLIER` (`is_distance_outlier = 1`)
    7. `SPEED_OUTLIER` (`is_speed_outlier = 1`)
    8. `SUSPECTED_DUPLICATE` (`is_suspected_duplicate = 1`)
    9. `PASSENGER_UNKNOWN` (`is_passenger_unknown = 1`)
    10. `FEE_COMPONENT_MISSING` (`is_fee_component_missing = 1`)
    11. `TOTAL_INCONSISTENT` (`is_total_inconsistent = 1`)
    12. `CLEAN`

### Canonical Business Thresholds & KPI Formulas
> **Baseline Hypotheses Notice:** All numeric cutoffs below (`60..86400s`, `100 mi`, `80 mph`, `\$1,000`, `\$3.00`, `2.0x` tip ratio, `1..6` passengers) are **baseline hypotheses** for Phase 1A profiling. Phase 1A MUST validate every cutoff against empirical `p95/p99/p99.9` quantiles and NYC TLC specifications. If profiling reveals a better cutoff, log a formal Threshold Change Note in `docs/profiling/profiling_report.md` and bump `rule_version` before Phase 2/3.

| Concept | Exact Formula / Rule |
| :--- | :--- |
| **Analysis Window** | `tpep_pickup_datetime >= '2024-01-01 00:00:00' AND tpep_pickup_datetime < '2026-01-01 00:00:00'` |
| **Trip Duration (`trip_duration_sec`)** | `EPOCH(tpep_dropoff_datetime - tpep_pickup_datetime)` |
| **Trip Avg Speed (`avg_speed_mph`)** | `CASE WHEN trip_duration_sec >= 60 AND trip_distance > 0 THEN trip_distance / (trip_duration_sec / 3600.0) ELSE NULL END` |
| **Trip Tip % (`trip_tip_pct`)** | `CASE WHEN tip_eligible_count = 1 THEN 100.0 * tip_amount / fare_amount ELSE NULL END` |
| **Known Component Sum (`known_component_sum`)** | `COALESCE(fare_amount,0) + COALESCE(extra,0) + COALESCE(mta_tax,0) + COALESCE(tip_amount,0) + COALESCE(tolls_amount,0) + COALESCE(improvement_surcharge,0) + COALESCE(congestion_surcharge,0) + COALESCE(airport_fee,0) + COALESCE(cbd_congestion_fee,0)` |
| **Residual — Known (`amount_residual_known`)** | `CASE WHEN total_amount IS NULL THEN NULL ELSE total_amount - known_component_sum END` (always populated for Flex Fare & CMT analysis) |
| **Residual — Strict (`amount_residual_strict`)** | `CASE WHEN is_non_cbd_component_missing = 1 OR total_amount IS NULL THEN NULL ELSE amount_residual_known END` (`is_total_inconsistent` evaluates strictly against this) |
| **Revenue ex-CBD (`total_amount_ex_cbd`)** | `total_amount - COALESCE(cbd_congestion_fee, 0)` (for apples-to-apples YoY comparisons vs. 2024) |
| **Valid Trip (`valid_trip_count = 1`)** | In Analysis Window AND `tpep_dropoff_datetime > tpep_pickup_datetime` AND `trip_duration_sec BETWEEN 60 AND 86400` AND `trip_distance > 0 AND trip_distance <= 100` AND `fare_amount >= 0 AND fare_amount <= 1000` AND `total_amount > 0 AND total_amount <= 1000` |
| **Passenger Groups (`passenger_group`)** | `1` -> `'Solo (1)'`; `2..4` -> `'Group 2-4'`; `5..6` -> `'Group 5+'`; `NULL / <=0 / >6` -> `'Unknown / Invalid'` (justify `>6` via NYC TLC seating rule + profiling count) |
| **Distance Bands (`distance_band`)** | `<= 0 or NULL` -> `'Invalid (<= 0 mi)'`; `(0, 2]` -> `'Short (0-2 mi)'`; `(2, 5]` -> `'Medium (2-5 mi)'`; `(5, 10]` -> `'Long (5-10 mi)'`; `(10, 100]` -> `'Very Long (10-100 mi)'`; `> 100` -> `'Outlier (> 100 mi)'` |
| **Recorded Trip (`recorded_trip_count`)** | `1` for every row in `fact_taxi_trip` (after `DQ01` dedup and `DQ03` window filter) |
| **Revenue Eligible (`revenue_eligible_count`)** | In Analysis Window AND `0 < total_amount <= 1000` AND `0 <= fare_amount <= 1000` AND `payment_type NOT IN (3, 4)` (excludes No Charge & Dispute; retains `trip_distance <= 0` when fare/total valid) |
| **Passenger Eligible (`passenger_eligible_count`)** | `valid_trip_count = 1` AND `passenger_count BETWEEN 1 AND 6` |
| **Speed Eligible (`speed_eligible_count`)** | `valid_trip_count = 1` AND `avg_speed_mph > 0 AND avg_speed_mph <= 80` |
| **Tip Eligible (`tip_eligible_count`)** | `valid_trip_count = 1` AND `payment_type = 1` (Credit Card) AND `fare_amount >= 3.0` AND `tip_amount >= 0` AND `(tip_amount / fare_amount) <= 2.0` |
| **Pickup Eligible (`pickup_eligible_count`)** | In Analysis Window AND `PULocationID BETWEEN 1 AND 265` (grouped strictly by `pickup_date_key` / `pickup_time_key` / `pickup_location_key`) |
| **Dropoff Eligible (`dropoff_eligible_count`)** | In Analysis Window AND `tpep_dropoff_datetime > tpep_pickup_datetime` AND `DOLocationID BETWEEN 1 AND 265` (grouped strictly by `dropoff_date_key` / `dropoff_time_key` / `dropoff_location_key`; speed > 80 mph does NOT invalidate drop-off count) |
| **Aggregated Tip % — Primary (Fare-Weighted)** | `100.0 * SUM(tip_amount * tip_eligible_count) / NULLIF(SUM(fare_amount * tip_eligible_count), 0)` |
| **Aggregated Tip % — Secondary (Trip-Mean)** | `SUM(trip_tip_pct * tip_eligible_count) / NULLIF(SUM(tip_eligible_count), 0)` (report both transparently for comparison) |
| **Aggregated Speed — Primary (Distance-Weighted)** | `SUM(trip_distance * speed_eligible_count) / NULLIF(SUM((trip_duration_sec / 3600.0) * speed_eligible_count), 0)` |
| **Aggregated Speed — Secondary (Trip-Mean)** | `SUM(avg_speed_mph * speed_eligible_count) / NULLIF(SUM(speed_eligible_count), 0)` |
| **Revenue Decomposition (`AR-A3`)** | Step 1: `ΔR = E_volume + E_amount`, where `E_volume = (N1 - N0) * RPT0`, `E_amount = N1 * (RPT1 - RPT0)`, `N = SUM(revenue_eligible_count)`, `RPT = R / N`. Step 2a (component): `ΔRPT = Σ Δ(component_i / N) + Δ(amount_residual_known / N)`. Step 2b (Rate Code mix vs. rate): `ΔRPT = Σ (w1_k - w0_k) * RPT0_k + Σ w1_k * (RPT1_k - RPT0_k)`. Accounting attribution only — not causal proof. |
| **AR-B5 Base Count** | Primary count = `valid_trip_count` (also expose `recorded_trip_count` column in `pbi_trip_profile` for full transparency). |
| **AR-A4 Normalized Comparisons** | Always pair raw MoM/YoY with `daily_avg_revenue = R / days_in_month` (handles `2024-02` leap year 29d vs `2025-02` 28d), `revenue_ex_cbd`, `passenger_coverage`, and `revenue_coverage`. |
| **Low-Sample Warning Badge** | Flag any dimension slice with `n < 100` eligible trips (e.g., `RatecodeID = 6`, `payment_type = 5`) on visuals & tables. |

## 6. Team Data Quality Rules (`DQ01–DQ16`)
| Rule | Scope & Required Behavior |
| :--- | :--- |
| `DQ01` | Exact 20-column duplicates, **NULL-safe across ALL 20 columns** (`IS NOT DISTINCT FROM` / `ROW_NUMBER() OVER (PARTITION BY <20 cols> ORDER BY source_file_id, source_row_number)`). Executed **first (before `DQ03`)** within each file by default; Phase 1A also audits cross-file duplicates. Removed rows go to `audit.duplicate_log` (deleted & re-inserted per `source_file_id` on reload). |
| `DQ02` | 7-column near-duplicates (`VendorID, pickup_dt, dropoff_dt, PULocationID, DOLocationID, fare_amount, total_amount`) -> keep in Fact, flag `is_suspected_duplicate = 1`. |
| `DQ03` | Pickup outside Analysis Window (`2024-01-01..2025-12-31`), evaluated **after `DQ01`** so `DQ01` and `DQ03` are strictly mutually exclusive -> keep in `stage.yellow_trip`, exclude from `dds.fact_taxi_trip`. |
| `DQ04` | Invalid trips inside Analysis Window -> retain in `dds.fact_taxi_trip` with atomic flags + `is_invalid_trip` + `primary_dq_reason` + `quality_issue_count` (never silently drop). |
| `DQ05` | Monetary bounds: negative or `> \$1,000` `fare_amount` / `total_amount` -> flag `is_negative_fare` / `is_negative_total` / `is_amount_over_cap` and exclude from Revenue Eligible & Valid Trip. Negative amounts reported separately (never called "refunds"). |
| `DQ06` | Non-revenue payment types (`3=No Charge`, `4=Dispute`) -> exclude from Revenue Eligible, retain in Recorded & Payment Type analysis (`AR-B3`). |
| `DQ07` | Non-positive distance (`trip_distance <= 0` or `NULL`) -> flag `is_distance_nonpositive = 1`; invalid for Valid Trip & Speed, still allowed in Revenue Eligible if `DQ05`/`DQ06` pass. |
| `DQ08` | Extreme distance (`trip_distance > 100` mi) -> flag `is_distance_outlier = 1`; excluded from Valid Trip & Speed. |
| `DQ09` | Financial reconciliation residual: compute both `amount_residual_known` (`COALESCE` all 9 components) and `amount_residual_strict` (`NULL` if any non-CBD component is `NULL`). `is_total_inconsistent = 1` when `ABS(amount_residual_strict) > 0.01`, `NULL` when missing components. Always show residual share in `AR-A2`/`AR-A3`. |
| `DQ10` | Duration & Speed separation: `dropoff <= pickup` or duration outside `60..86400s` -> flag `is_duration_invalid = 1` (excludes from Valid Trip & Speed; `dropoff <= pickup` also excludes from Dropoff Eligible). Speed `> 80 mph` -> flag `is_speed_outlier = 1` (excludes ONLY from Speed Eligible, NOT from Dropoff Eligible). |
| `DQ11` | Credit Card Tip % validity: `tip_eligible_count = 1` requires `valid_trip_count = 1`, `payment_type = 1`, `fare_amount >= 3.0`, `tip_amount >= 0`, `tip_amount / fare_amount <= 2.0` (verify `>2.0` count in Phase 1A). |
| `DQ12` | Passenger validity: `passenger_eligible_count = 1` requires `valid_trip_count = 1` AND `passenger_count BETWEEN 1 AND 6`. |
| `DQ13` | Missing vs. Source Unknown: Flex Fare (`payment_type = 0`) co-missing columns map to key `0`; source `"Unknown"` codes (`99`, `5`, `264`) retain their own keys. |
| `DQ14` | Geospatial integrity: Zones `264` & `265` have `has_geometry = 0` (displayed as `"Outside Map"`); always join on `LocationID` (`keep_default_na=False` on CSV) because zone names are duplicated (e.g., verify duplicates in Phase 1A). |
| `DQ15` | Schema drift (`cbd_congestion_fee`): NULL (schema-level missing) in 2024 files; active from `2025-01-05` (`is_cbd_applicable = 1` per trip, NOT per file). Check `2025-01-01..04` values in Phase 1A. Separate CBD fee on YoY comparisons (`total_amount_ex_cbd`). |
| `DQ16` | Coverage transparency: always compute and display `passenger_coverage` (`passenger_eligible / valid_trip`) and `revenue_coverage` (`revenue_eligible / recorded_trip`) on YoY comparisons. |

## 7. Analytical Requirements Mapping (`BI_PROJECT_LAB_2627.pdf` Exact 1-to-1)
- **Basic Requirements (80% in Section 3 -> 35% Report/OLAP/Dashboard in Rubric):**
  - `AR-B1` (Basic #1): Trips & passenger count by Day -> Month -> Year (`pbi_daily_kpi`).
  - `AR-B2` (Basic #2): Revenue by Borough/Zone (**all 5 NYC boroughs explicit**) & Vendor (`CMT`, `VTS` core; retain `Myle`, `Helix`) by Date, Hour, Month, Year (`pbi_zone_vendor_time` — benchmark row count & ZSTD Parquet size!).
  - `AR-B3` (Basic #3): Trips by Payment Type in each **Borough & Zone** by Month of Year (`year_month`, keeping 2024 vs 2025 distinct) (`pbi_payment_zone_month`).
  - `AR-B4` (Basic #4): Pickups (**pickup ts**) & drop-offs (**dropoff ts**) by Time Period (time of day / day of week / month of year) (`pbi_pickup_dropoff_time`).
  - `AR-B5` (Basic #5): Trips (`valid_trip_count`, plus `recorded_trip_count` reference) by Passenger Group (`Solo (1)`, `Group 2-4`, `Group 5+`) × Rate Code × Distance Band (`pbi_trip_profile`).
  - `AR-B6` (Basic #6): Dashboard — Taxi transportation performance for each **Borough & Zone** (trips, passengers, revenue, RPT, avg distance, avg duration, avg speed, avg tip %, invalid rate) (`pbi_zone_spatial` + `pbi_zone_vendor_time` + `pbi_dq_audit`).
  - `AR-B7` (Basic #7): Top N most popular directional routes (`PU -> DO`, with `year_month` slicer, self-loop & 264/265 policy explicit) (`pbi_top_routes`).
  - `AR-B8` (Basic #8): Total revenue (Recorded Gross Amount, Revenue Eligible Total, RPT, Negative Amount separate) (`pbi_daily_kpi`, `cube_taxi_trip`).
- **Advanced Requirements (15%):**
  - `AR-A1` (Adv #1): Compare avg tip % (fare-weighted primary + trip-mean secondary) and avg trip speed (distance-weighted primary + trip-mean secondary) across each Rate Code (`pbi_rate_code_perf`, low-sample badge `n < 100`).
  - `AR-A2` (Adv #2): May vs. June revenue change & root-cause decomposition (`pbi_monthly_decomp` + `cube_taxi_trip` + `pbi_zone_vendor_time`, covering volume/RPT, vendor, borough, rate code, payment/Flex Fare, residual, CBD fee, days-in-month).
  - `AR-A3` (Adv #3): Revenue increased while trips stayed nearly flat — 2-step RPT driver decomposition (`pbi_monthly_decomp` + `pbi_daily_kpi`).
  - `AR-A4` (Adv #4): Same-period comparison (MoM & YoY) for revenue & trip volume with `daily_avg_*`, `revenue_ex_cbd` (`DQ15`), and `DQ16` coverage rates (`pbi_daily_kpi`, `pbi_monthly_decomp`).
  - `AR-A5a` (Adv #5a): Spatial **Choropleth Shape Map** of **pickup AND drop-off** volume by Zone (`pbi_zone_spatial` at **`LocationID × year_month`** grain + `nyc_taxi_zones.topojson`, `"Outside Map"` callout for zones 264/265).
  - `AR-A5b` (Adv #5b): Borough × Month revenue table (all 5 boroughs explicit) + time-of-day performance trend charts (trips, pickups, drop-offs, revenue, speed by hour / time period) (`pbi_zone_vendor_time`, `pbi_pickup_dropoff_time`).
- **Data Quality Audit (Transparency & Bonus Depth):**
  - `AR-DQ`: Invalid/flagged trips & root-cause breakdown by `primary_dq_reason`, `is_invalid_trip`, and `quality_issue_count` × Year/Month/Vendor/Payment/Borough (`pbi_dq_audit` — retains valid trips that carry non-fatal flags).
