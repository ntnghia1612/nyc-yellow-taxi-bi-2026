# PLAN.md — Master Execution Plan (CSC12107 NYC Yellow Taxi BI 2024–2025)

## 0. Critical Pre-Flight Checks (Do Immediately)
1. **Deadline Verification:** `BI_PROJECT_LAB_2627.pdf` states `Submission Deadline: 12/2026`. Verify exact date/time on Course Moodle and compress Phases if needed.
2. **Runtime Execution Mode (Confirmed — Option A):** **`uv` directly on Windows** (`Python 3.11`) for downloader, profiling, `dbt-duckdb`, GeoPandas, `pytest`, and `ruff`; **Docker Compose** for Mage AI (`http://localhost:6789`) to avoid `mage-ai` dependency conflicts on Windows.
3. **Instructor Confirmation:** Ask Tiết Gia Hồng whether CLO `G4.2` (Data Mining) expects any discussion/bonus section or is outside the 100% grading rubric. (`project_Demo` layout `dbt_transformer/{model,snapshot}` is now confirmed from the official Drive reference & Topic 3 DuckDB guide!)
4. **Academic Integrity:** Cite `project_Demo` and Topic 3 DuckDB Guide transparently as official course scaffolding. All NYC Taxi rule codes (`DQ01–DQ16`), empirical thresholds (validated against Phase 1A quantiles), organic dbt test counts, upgrades over `project_Demo`, and prose remain 100% original to our team.

## 1. Grading Rubric, CLOs & Full Deliverable Matrix (100%)
| Rubric Component / CLO | Weight | Required Deliverables (`BI_PROJECT_LAB_2627.pdf`) | Target Phase |
| :--- | :---: | :--- | :---: |
| Data profiling & survey analysis | 5% | Per-column source survey (types, `% null`, distinct, min/max, `approx_quantile` p50/p95/p99/p99.9, top-3 most frequent), pyarrow case-sensitive schema drift, duplicate `Zone` names, orphan `LocationID`, and `DQ01–DQ16` anomaly analysis (`script/profile_raw_data.py`, `docs/profiling/profiling_report.md`) | Phase 1A |
| Requirements analysis & DDS design (`G3.2`, `G3.3`, `G5.2`) | 15% | 3-tier architecture, Star Schema ERD (incl. `snap_taxi_zone` SCD2 + `dim_location_geometry`), ETL workflow diagram, Dashboard UI wireframe (`AR-B1..B8`, `AR-A1..A5`, `AR-DQ`), OLAP Operation Justification Matrix (`G5.2`), DW 4 characteristics & Star-vs-Snowflake rationale (`G3.2`/`G3.3`), Test Suite Design Spec, Data Dictionary (7 Metadata categories), Source-to-Target Mapping | Phase 1B |
| ETL implementation & data loading (`G5.1`) | 30% | Implemented Metadata (`etl.metadata`, `audit.*`, Data Dictionary), Mage AI DAG, DuckDB 5 schemas, `dbt snapshot` SCD2 (`snap_taxi_zone`), dbt DDS/OLAP models, idempotent re-publish reload (`DELETE + INSERT` incl. `audit.duplicate_log`), atomic post-test watermark commit, failure-injection recovery test, organic dbt test suite + `pytest` | Phase 2–3 |
| Report / OLAP / Dashboard — Basic (`G5.2`, `G5.3`) | 35% | `olap.cube_taxi_trip` + concrete SQL OLAP examples + Basic BI marts covering **`AR-B1..AR-B8`** (incl. Borough/Zone KPI dashboard `AR-B6`, Top N routes `AR-B7`, Total revenue `AR-B8`, all 5 NYC boroughs explicit) + Power BI DAX & role-playing PU/DO handling | Phase 4 |
| Advanced requirements (`G5.3`) | 15% | `AR-A1` (weighted + trip-mean Tip % & Speed by Rate Code, low-sample badge), `AR-A2` (May vs. June root-cause), `AR-A3` (2-step RPT driver decomposition), `AR-A4` (MoM/YoY + leap-year `daily_avg_*` + `ex-CBD` + `DQ16` coverage), `AR-A5a` (monthly Pickup & Drop-off Choropleth Shape Map via TopoJSON), `AR-A5b` (Borough×Month table + Time-of-day performance trends) + `AR-DQ` | Phase 4–5 |
| Bonus / CLO Safety (`G4.2`) | Note | Confirm with instructor; optionally add a brief scope note or lightweight K-Means zone clustering discussion in Phase 5 | Phase 5 |

## 2. Git Branching & Standalone Workspace Strategy
- Brand-new standalone repository: `D:\nyc-yellow-taxi-bi-2026` (keep `d:\nyc-yellow-taxi-dwh` untouched).
- Keep `main` always green (`pytest` + `dbt test` 100% pass).
- Branch per phase from `main` (or `origin/main`):
  - `feat/phase-0-setup` — `project_Demo` scaffold, confirmed runtime environment, automated TLC downloader + local SHA-256 & Parquet footer manifest.
  - `feat/phase-1-profiling-design` — Full per-column & `DQ01–DQ16` raw profiler + empirical threshold validation + Phase 1B design & metadata specs.
  - `feat/phase-2-staging-etl` — DuckDB 5 schemas, `audit.source_manifest` & `file_checkpoint`, Mage staging pipeline (without premature LSET commit).
  - `feat/phase-3-dds-olap-dbt` — `dbt_project.yml` custom paths (`model/`, `snapshot/`), `snap_taxi_zone` (SCD2), 7 Dimensions + `dim_location_geometry`, `fact_taxi_trip`, `cube_taxi_trip`, 10 Power BI marts, organic dbt test suite (incl. 6 invariants), failure-injection test, post-test `commit_watermark.py`.
  - `feat/phase-4-export-powerbi` — Complete Parquet + TopoJSON exports, Power BI semantic model (role-playing dims + Shape Map preview check), DAX measures, all Basic & Advanced pages.
  - `feat/phase-5-report-defense` — Final report with mandatory team allocation/evaluation header, DW 4 characteristics, OLAP matrix & SQL examples, 1 end-to-end sample trip trace, `MaNhom_MSSV1_...` packaging, defense demo script.

## 3. Phase-by-Phase Roadmap

### Phase 0: Environment, `project_Demo` Scaffold & Automated Ingestion
- [ ] Confirm runtime execution mode (`uv` native Windows matching `project_Demo` vs. Docker/WSL2 for Mage AI stability).
- [ ] Initialize git repo (`git init -b main`), commit planning docs (`GEMINI.md`, `PLAN.md`, `PROMPTS_PHASE_0_1.md`), then branch `feat/phase-0-setup`.
- [ ] Initialize dependencies (`duckdb`, `mage-ai`, `dbt-core`, `dbt-duckdb`, `geopandas`, `pyogrio`, `shapely`, `topojson`, `pyarrow`, `pandas`, `holidays`, `httpx`, `pytest`, `ruff`) and `.gitignore`.
- [ ] Scaffold exact `project_Demo` layout (`metadata.yaml`, `io_config.yaml` with env/relative paths — no `C:/TGHONG/...`, `custom/`, `data_loaders/`, `transformers/`, `data_exporters/`, `pipelines/`, `dbt_transformer/{model,snapshot,macros,seeds,tests}`, `script/`, `data/{landing,duckdb/tmp,export_parquet}`, `docs/{profiling,design,metadata}`).
- [ ] Configure `dbt_transformer/dbt_project.yml` (`model-paths: ["model"]`, `snapshot-paths: ["snapshot"]`, `macro-paths: ["macros"]`, `seed-paths: ["seeds"]`, `test-paths: ["tests"]`), `macros/generate_schema_name.sql` (prevents `main_stage`/`main_dds`/`main_olap` prefixing), and `profiles.yml` (`extensions: [parquet]`, DuckDB `settings`, relative/env paths).
- [ ] Implement `script/download_tlc_data.py` (24 Yellow Taxi Parquet files `2024-01..2025-12`, `taxi_zone_lookup.csv`, `taxi_zones.zip`) with atomic `.part` writes, retry/backoff, `Content-Length`/`ETag` download check, **local SHA-256 calculation** (TLC publishes no official SHA-256 checksums), and Parquet footer schema/row-count extraction saved to `data/landing/source_manifest.json` (plus optional lightweight snapshot copy in `docs/metadata/source_manifest_snapshot.json`).
- [ ] Add `pytest` tests in `tests/test_download_tlc_data.py`.

### Phase 1A: Full Data Profiling (Per-Column + Schema Drift + `DQ01–DQ16` + Threshold Validation)
- [ ] Implement `script/profile_raw_data.py` via DuckDB SQL streaming (auto-create `data/duckdb/tmp/`, `approx_quantile`, batched per year):
  - **Source Survey (Rubric 5%):** For EVERY column across 2024 Parquet, 2025 Parquet, `taxi_zone_lookup.csv` (`keep_default_na=False`), and `taxi_zones.zip`, output data type, total rows, null count, `% null`, distinct count, min, max, approx `p50/p95/p99/p99.9` (numeric), and top-3 **most frequent** non-null values with counts/`%`.
  - **Case-Sensitive Schema & Dtype Drift Audit:** Inspect every Parquet file footer with `pyarrow.parquet.read_schema` (detecting `Airport_fee` vs `airport_fee`, dtype changes like `INT32`/`INT64` or `FLOAT`/`DOUBLE`, and `cbd_congestion_fee` missing in 2024).
  - **Lookup & Spatial Checks:** Detect **duplicate `Zone` names** in CSV (justifying `DQ14`), orphan `PULocationID`/`DOLocationID` values not in CSV, shapefile polygon count, unique `LocationID`, invalid polygons in EPSG:2263, and Zones 264/265 missing geometry.
  - **Deep Anomaly & Coverage Profiling (`DQ01–DQ16`):**
    - `DQ01` within-file vs. **cross-file** exact 20-col duplicate check + **`DQ01` vs. `DQ03` overlap count**.
    - `DQ07`: separate `trip_distance = 0`, `< 0`, `NULL`, and revenue sum of `trip_distance <= 0` eligible trips.
    - `DQ09`: `amount_residual_known` vs `amount_residual_strict` grouped by **`VendorID` (CMT vs VTS)** and **`is_flex_fare`**.
    - `DQ10`: **`VendorID = 7` (Helix)** `duration == 0` breakdown + speed-vs-dropoff separation check.
    - `DQ11`: Credit Card trips with `tip_amount / fare_amount > 2.0` (validating the `2.0` cap empirically).
    - `DQ12`: separate `passenger_count = 0`, `NULL`, `> 6` + verify `valid_trip_count = 1` dependency.
    - `DQ15`: exact first non-null / `> 0` date of `cbd_congestion_fee` + inspect `2025-01-01..04`.
    - `DQ16`: `passenger_coverage`, `revenue_coverage`, and Flex Fare share by **year AND borough**.
  - **Threshold Validation Table:** Compare every baseline hypothesis in `GEMINI.md` against actual `p95/p99/p99.9` quantiles before freezing `rule_version = 1`.
  - Export `docs/profiling/profiling_summary.json` and `docs/profiling/profiling_report.md`.
- [ ] Add `tests/test_profile_raw_data.py` with synthetic Parquet/CSV fixtures triggering per-column stats, schema drift, duplicate `Zone` names, orphan keys, and `DQ01–DQ16` edge cases.

### Phase 1B: System Design & Metadata Specs (Rubric 15% — strict `PLAN -> CODE -> REVIEW`)
- [ ] Author all required Design & Metadata artifacts (split into Docs batch & Diagrams batch to prevent broken `.drawio` XML):
  - `docs/design/architecture_3tier.drawio` (`Source > Staging > DDS > OLAP > Power BI` + `etl`/`audit` layer).
  - `docs/design/star_schema_erd.drawio` (7 Dimensions + `dim_location_geometry` outrigger + `snap_taxi_zone` SCD2 + `fact_taxi_trip` with PK/FK, surrogate keys, and cardinalities).
  - `docs/design/etl_workflow.drawio` (Full Mage DAG: `load_manifest` -> Stage [`STAGED`] -> `dbt snapshot` -> `dbt run` -> `dbt test` -> `commit_watermark` [`COMPLETED` & `LSET=CET`] -> Export + rollback/failure path).
  - `docs/design/dashboard_wireframe.drawio` (Multi-page Power BI wireframe mapping **`AR-B1..B8`**, **`AR-A1..A5`**, and **`AR-DQ`** to visuals, slicers, low-sample warnings, and drill-downs).
  - `docs/design/test_suite_spec.md` (Testing framework: `pytest`, organic dbt generic/singular tests without hardcoded copied counts, 6 Reconciliation Invariants, failure-injection recovery matrix, and 1 end-to-end sample trip trace template).
  - `docs/metadata/data_dictionary.md` (All 5 DuckDB schemas incl. `snap_taxi_zone`, all columns/types/PK/FK, 7 Metadata categories, 4 DW characteristics, Star-vs-Snowflake & 1-Fact rationale, **OLAP Operation Justification Matrix for `G5.2`**, and empirical threshold justifications).
  - `docs/metadata/source_to_target_mapping.csv` (Column-level lineage: raw Parquet/CSV/Shapefile -> `stage` -> `dds` -> `olap` marts with exact transforms & `DQ` links).

### Phase 2: DuckDB Init, Manifest/Checkpoint Audit & Mage Staging Pipeline
- [ ] `custom/init_duckdb.py`: auto-create `data/duckdb/tmp/`, 5 schemas (`stage`, `dds`, `olap`, `etl`, `audit`), `etl.metadata(source_name, lset, cet)`, and 6 audit tables (`etl_batch`, `etl_step_log`, `source_manifest`, `file_checkpoint`, `test_log`, `duplicate_log`).
- [ ] `data_loaders/load_manifest.py`: upsert `data/landing/source_manifest.json` into `audit.source_manifest`.
- [ ] `data_loaders/get_lset_cet.py`: read `lset` and compute current `cet` from `etl.metadata`.
- [ ] `data_loaders/load_reference_data.py`: load `taxi_zone_lookup.csv` (`keep_default_na=False`) into `stage.taxi_zone` and `taxi_zones.zip` into `stage.taxi_zone_shape` (repair geometry in EPSG:2263 -> centroid -> EPSG:4326).
- [ ] `data_loaders/load_yellow_trips.py`: check `audit.file_checkpoint` (skip only `status = 'COMPLETED'` with matching `sha256`; reload pending/failed/staged/re-published files transactionally with `DELETE WHERE source_file_id = ?`).
- [ ] `transformers/clean_stage.py`: unify 2024/2025 schemas (`cbd_congestion_fee`), run **`DQ01` NULL-safe 20-col dedup first** (`audit.duplicate_log`, deleted by `source_file_id` on reload), apply **`DQ03` Analysis Window filter second** (mutually exclusive), compute `known_component_sum`, `amount_residual_known`, `amount_residual_strict`, `total_amount_ex_cbd`, all 4 descriptive + 11 atomic issue flags, `is_invalid_trip`, `quality_issue_count`, and strict-precedence `primary_dq_reason` into `stage.clean_trip`.
- [ ] `data_exporters/duckdbloader.py`: persist stage tables inside transactions and set `audit.file_checkpoint.status = 'STAGED'` (NEVER advance `etl.metadata.lset` here).

### Phase 3: dbt Core DDS, SCD2 Snapshot, OLAP Cube, 10 Power BI Marts & Atomic Commit
- [ ] Configure `dbt_transformer/profiles.yml` (`extensions: [parquet]`, relative/env DuckDB path, `memory_limit`/`temp_directory`/`preserve_insertion_order=false`), `macros/generate_schema_name.sql` (clean `stage`/`dds`/`olap` schemas — no `main_*` prefix), `model/mage_sources.yml`, and seeds (`dim_vendor` with `is_core_vendor`, `dim_rate_code`, `dim_payment_type`).
- [ ] Build `snapshot/snap_taxi_zone.sql` (active **SCD Type 2** snapshot on `stage.taxi_zone`).
- [ ] Build `model/dds/`: 7 Dimensions (`dim_date` with `is_analysis_window` & `days_in_month`, `dim_time`, `dim_location`, `dim_vendor`, `dim_rate_code`, `dim_payment_type`, `dim_trip_profile`) + `dim_location_geometry` + `fact_taxi_trip` (using `DECIMAL(18,2)` money columns, `COALESCE(dd.date_key, 0)` for out-of-range drop-off dates, and idempotent `DELETE + INSERT` per `source_file_id`).
- [ ] Build `model/olap/`:
  - `cube_taxi_trip.sql` (`ROLLUP(calendar_year, quarter_number, month_number), CUBE(borough_name, vendor_label, payment_type_name, rate_code_name)` + explicit **`date_level`** label AND **`grouping_id`** bitmask per Topic 3 DuckDB/Postgres guides — additive sums/counts only; no pre-averaged ratios).
  - 10 dedicated Power BI marts covering **100%** of requirements:
    1. `pbi_daily_kpi.sql` (`AR-B1`, `AR-B8`, `AR-A4` daily normalized `daily_avg_*`, `revenue_ex_cbd`, `DQ16` coverage).
    2. `pbi_monthly_decomp.sql` (`AR-A2` May vs. June, `AR-A3` 2-step volume/RPT/component/rate-code-mix decomposition, `AR-A4` MoM/YoY + `days_in_month` + `ex-CBD` + residual share + `DQ16` coverage).
    3. `pbi_zone_vendor_time.sql` (`AR-B2` Borough/Zone × Vendor × Date/Hour/Month/Year, `AR-B6`, `AR-B8`, `AR-A5b` Borough×Month matrix — **benchmark row count & ZSTD Parquet size; split into `pbi_borough_vendor_time` + `pbi_zone_vendor_month_hour` if > ~2–3M rows makes Power BI Desktop sluggish**).
    4. `pbi_payment_zone_month.sql` (`AR-B3` Payment Type × **Borough & Zone** × `year_month`).
    5. `pbi_pickup_dropoff_time.sql` (`AR-B4` & `AR-A5b` Pickups grouped strictly on **pickup ts** & Drop-offs strictly on **dropoff ts**, plus hourly/period performance metrics).
    6. `pbi_trip_profile.sql` (`AR-B5` Passenger Group × Rate Code × Distance Band × `year_month`; `valid_trip_count` primary + `recorded_trip_count` reference).
    7. `pbi_top_routes.sql` (`AR-B7` directional `PU -> DO` routes by Zone/Borough × `year_month`, self-loop & 264/265 policy explicit).
    8. `pbi_rate_code_perf.sql` (`AR-A1` Tip % [fare-weighted + trip-mean] & Avg Speed [distance-weighted + trip-mean] by Rate Code with additive numerators/denominators + low-sample flag `n < 100`).
    9. `pbi_zone_spatial.sql` (`AR-A5a` **Pickup AND Drop-off** volume + `AR-B6` performance numerators/denominators by **`LocationID × year_month`** + `has_geometry` flag).
    10. `pbi_dq_audit.sql` (`AR-DQ` Invalid/flagged trip counts by `primary_dq_reason`, `is_invalid_trip`, and `quality_issue_count` × `year_month`/Vendor/Payment/Borough).
- [ ] Implement organic dbt test suite (generic PK/FK/not_null/accepted_values across all dims, snapshot, geo, fact, cube, and 10 marts + custom singular tests for all 6 Reconciliation Invariants) and persist outcomes to `audit.test_log`. Exact test count reported from actual `dbt test` output.
- [ ] Run **failure-injection & recovery verification** on a copy of the warehouse (mid-stage failure, mid-Fact failure, failed dbt test) proving `etl.metadata.lset` does not advance, `file_checkpoint` stays `'STAGED'`, and re-running yields zero duplicates.
- [ ] Implement `custom/commit_watermark.py`: runs **strictly after** `dbt snapshot` + `dbt run` + `dbt test` succeed, advancing `etl.metadata.lset = cet` and updating `audit.file_checkpoint.status = 'COMPLETED'`.
- [ ] Wire complete DAG in `pipelines/nyc_taxi_bi_pipeline/metadata.yaml`.

### Phase 4: Power BI Exports & Interactive Dashboard
- [ ] `data_exporters/export_parquet.py`: export `cube_taxi_trip`, all 10 `pbi_*` marts, 7 Dimensions, and `dim_location_geometry` with ZSTD compression to `data/export_parquet/` and print row counts + file sizes.
- [ ] `data_exporters/export_topojson.py`: export `data/export_parquet/nyc_taxi_zones.topojson` (EPSG:4326, simplified, keyed by `LocationID` matching table dtype exactly).
- [ ] Build Power BI `.pbix`:
  - Explicit role-playing dimension strategy for PU/DO (`USERELATIONSHIP()` or dedicated `dim_pickup_location` / `dim_dropoff_location` tables; avoid ambiguous filter paths on `pbi_top_routes`).
  - Enable Power BI Preview feature **Shape Map** and verify Choropleth rendering for all 263 polygons + `"Outside Map"` card for Zones 264/265.
  - Keep all 5 NYC boroughs visible (never fold `Staten Island` into `"Other"`), add low-sample warnings (`n < 100`, e.g., Rate Code 6, Payment Type 5), and ensure DAX computes all ratios via additive numerator/denominator sums (never averaging pre-computed percentages).
  - Surface `DQ16` coverage rates, `daily_avg_*`, and `ex-CBD` toggles on YoY comparison pages.

### Phase 5: Final Report, Team Allocation & Oral Defense
- [ ] Start report with **mandatory header**: Group ID, Student IDs, Full Names, individual task allocation table, and performance evaluations for each member and the entire team (adapted to exact group size).
- [ ] Include: 4 DW characteristics (`G3.2`), Star-vs-Snowflake & 1-Fact rationale (`G3.3`), full profiling & threshold-validation tables, design diagrams, 7-category Metadata table, ETL & failure-injection recovery evidence, **1 real trip traced end-to-end**, **OLAP Justification Matrix + concrete SQL numeric examples (`G5.2`)**, dashboard insights (`AR-B1..B8`, `AR-A1..A5`, `AR-DQ`), CLO `G4.2` scope note (or brief bonus clustering), limitations / what is not automated yet (e.g., Usage metadata on local Power BI Desktop, automated TLC web downloader trigger, historical TLC revisions), and transparent reference / AI-usage disclosure.
- [ ] Package submission with exact naming convention: `MaNhom_MSSV1_MSSV2_MSSV3_MSSV4_MSSV5` (adjusted to actual team size).

## 4. Core Reconciliation Invariants (Must Pass Before `commit_watermark.py`)
1. **Row Conservation (Mutually Exclusive Partition):** Dedup `DQ01` runs **before** `DQ03`, so `COUNT(stage.yellow_trip) == COUNT(dds.fact_taxi_trip) + COUNT(audit.duplicate_log) + COUNT(out_of_window_after_DQ01)`.
2. **Referential Integrity:** `0` orphan FKs across all 7 Dimensions in `fact_taxi_trip` (including out-of-range drop-off dates mapped to `dropoff_date_key = 0`).
3. **Key `0` Separation (`DQ13`):** `RatecodeID = 99`, `payment_type = 5`, `LocationID = 264` never map to surrogate key `0`.
4. **Subset Hierarchy:** `valid_trip_count <= recorded_trip_count`, `passenger_eligible_count <= valid_trip_count`, `speed_eligible_count <= valid_trip_count`, `tip_eligible_count <= valid_trip_count`.
5. **Dropoff vs. Speed Separation (`DQ10`):** Trips with `avg_speed_mph > 80` and valid `dropoff > pickup` + valid `DOLocationID` have `speed_eligible_count = 0` AND `dropoff_eligible_count = 1`.
6. **OLAP Parity (Using `date_level` & `grouping_id` — No `"ALL"` Double-Count):** Comparing `DECIMAL(18, 2)` sums (`abs(diff) < 0.01`):
   - Grand-total row of `olap.cube_taxi_trip` (`date_level = 'All'` AND all 4 cube dims = `'ALL'`, verified via `grouping_id`) matches `SUM()` over `dds.fact_taxi_trip`.
   - Sum over leaf rows of `olap.cube_taxi_trip` (`date_level = 'Month'` AND all 4 cube dims `!= 'ALL'`) matches `SUM()` over `dds.fact_taxi_trip`.
   - Sum over `olap.pbi_daily_kpi` matches `SUM()` over `dds.fact_taxi_trip`.
