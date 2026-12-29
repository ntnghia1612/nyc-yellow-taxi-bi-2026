# Test Suite Specification — NYC Yellow Taxi BI 2024–2025

This document defines the automated testing framework, reconciliation invariants, failure-injection recovery tests, and end-to-end lineage verification required by `BI_PROJECT_LAB_2627.pdf` (`Design Requirements: Design test suites` & `Implementation Requirements: Testing & Validation`, CLO `G5.1`).

> **Organic test count policy:** This project does **not** hardcode an arbitrary target test count. The exact number of dbt tests is derived organically from every dimension, snapshot, geometry outrigger, fact table, OLAP cube, and Power BI mart built in Phase 3, and reported verbatim from `dbt test` output.

## 1. Multi-Layer Testing Pyramid

| Layer | Tool | Execution Timing | Scope | Gate Behavior |
| :--- | :--- | :--- | :--- | :--- |
| Layer 1: Unit & Contract Tests | `pytest` | Local dev & CI before PR | Downloader (`download_tlc_data.py`), raw profiler (`profile_raw_data.py`), cleaning/flag helpers (`clean_stage.py`) on synthetic fixtures | Blocks merge / PR |
| Layer 2: Schema & Generic DW Tests | `dbt test` (generic) | Every pipeline run after `dbt snapshot` + `dbt run` | `unique`, `not_null`, `relationships`, `accepted_values` across all 7 dimensions, `snap_taxi_zone`, `dim_location_geometry`, `fact_taxi_trip`, `cube_taxi_trip`, and 10 `pbi_*` marts | Blocks `commit_watermark.py` (`lset` unchanged) |
| Layer 3: Business & Reconciliation Invariants | `dbt test` (singular SQL) | Every pipeline run alongside Layer 2 | 6 core invariants below plus `DQ01–DQ16` boundary assertions (e.g., `amount_residual_strict IS NULL` when non-CBD component is missing, `primary_dq_reason` precedence) | Blocks `commit_watermark.py` (`lset` unchanged) |
| Layer 4: Failure-Injection & Recovery | Automated integration script on DB copy | Phase 3 verification & before defense | Simulated crashes mid-stage, mid-fact, and failed dbt test to verify transactional rollback, `file_checkpoint` state, and idempotent re-run | Required sign-off evidence for Phase 3/5 |
| Layer 5: BI Semantic & Visual QA | Power BI Desktop + DAX checks | Phase 4 verification | Relationship cardinality, role-playing PU/DO isolation, `Shape Map` 263 polygons + `"Outside Map"` card, weighted KPI parity vs. DuckDB SQL | Required sign-off evidence for Phase 4/5 |

## 2. Layer 1 — Existing & Planned `pytest` Suites

| Test Module | Key Scenarios | Status |
| :--- | :--- | :--- |
| `tests/test_download_tlc_data.py` | 26 TLC CloudFront URLs, streaming `.part` -> `os.replace`, `Content-Length` mismatch + gzip bypass, HTTP 404 no-retry, retry/backoff, corrupt Parquet/ZIP rejection preserving prior valid files, incremental manifest persistence, idempotent skip, `--force` SHA-256 change detection, audit copy snapshot | Active (14 tests passing) |
| `tests/test_profile_raw_data.py` | PyArrow case-sensitive schema & dtype drift, `Airport_fee`/`airport_fee` coalescing under dtype drift, nested `taxi_zones/taxi_zones.shp` zip read, `keep_default_na=False` literal `'N/A'` preservation, duplicate `Zone` names, orphan `PULocationID`/`DOLocationID`, invalid `EPSG:2263` bowtie polygon detection, `DQ01` within/cross-file & `DQ01∩DQ03` overlap, `DQ02` near-dups, `DQ09` strict `NULL` (exact `== 1`) vs. known `2.50` residual, `DQ10` speed-vs-dropoff separation & Helix `duration == 0`, `DQ11` `>2.0x` tip ratio, `DQ12` valid-trip dependency, `DQ13` source Unknown codes, `DQ15` separate `2024` vs. pre-`2024` timestamps in 2025 files, `DQ16` all 5 NYC boroughs coverage, `top_3_values` ordering, threshold denominators, CLI `parse_args`, no `#anchor` Markdown links | Active (7 tests passing) |
| `tests/test_clean_stage.py` *(Phase 2)* | Synthetic trip suite covering Clean, `distance=0` revenue-eligible, Flex Fare co-missing (`payment_type=0`), Dispute negative total, `>100 mi` & `>$1,000`, `pax=8` & `dropoff<pickup`, `speed>80 mph` still `dropoff_eligible`, `DQ01` exact 20-col dup with NULLs, `DQ02` 7-col near-dup, `DQ13` source Unknown codes (`99`, `5`, `264`) not mapping to key `0` | Planned (Phase 2) |

## 3. Layer 2 — Organic `dbt test` Design

| Target Area | Objects Tested | Generic Tests Applied |
| :--- | :--- | :--- |
| Dimensions (7 tables) | `dim_date`, `dim_time`, `dim_location`, `dim_vendor`, `dim_rate_code`, `dim_payment_type`, `dim_trip_profile` | `unique` + `not_null` on surrogate PK; `accepted_values` on `is_analysis_window`, `is_core_vendor`, `has_geometry`, `time_period`; key `0` existence test |
| SCD2 Snapshot | `snap_taxi_zone` | `not_null` on `LocationID`, `dbt_scd_id`, `dbt_valid_from`; `unique` on `dbt_scd_id`; at most one active row (`dbt_valid_to IS NULL`) per `LocationID` |
| Geometry Outrigger | `dim_location_geometry` | `unique` + `not_null` on `location_key`; `relationships` to `dim_location.location_key`; `not_null` on `wkt_epsg4326`, `centroid_lat`, `centroid_lon` |
| Fact Table | `fact_taxi_trip` | `unique` + `not_null` on `trip_key`; `not_null` + `relationships` on all 10 FK columns (`pickup/dropoff` date, time, location; `vendor`, `rate_code`, `payment_type`, `trip_profile`); `not_null` + `accepted_values [0, 1]` on all 8 KPI indicator columns; `not_null` on `is_invalid_trip`, `quality_issue_count`, `primary_dq_reason` |
| OLAP Cube | `cube_taxi_trip` | `not_null` on `date_level`, `grouping_id`, all 4 cube label cols (`'ALL'` sentinel), additive sums/counts; `accepted_values` on `date_level` |
| Power BI Marts (10 tables) | `pbi_daily_kpi`, `pbi_monthly_decomp`, `pbi_zone_vendor_time`, `pbi_payment_zone_month`, `pbi_pickup_dropoff_time`, `pbi_trip_profile`, `pbi_top_routes`, `pbi_rate_code_perf`, `pbi_zone_spatial`, `pbi_dq_audit` | `not_null` on grain keys & additive measures; `unique` composite grain tests; `relationships` to dimension tables where keys are exposed |

All `dbt test` outcomes are parsed and persisted into `audit.test_log(batch_id, test_name, model_name, status, failures, execution_time_sec, run_at)`.

## 4. Layer 3 — Six Core Reconciliation Invariants (Singular SQL Tests)

Every test returns **0 rows on pass**. Baseline numbers below come from Phase 1A profiling (`docs/profiling/profiling_summary.json`).

| ID | Invariant | SQL Assertion Rule | Phase 1A Baseline Expectation |
| :--- | :--- | :--- | :--- |
| `INV-01` | Row Conservation (Mutually Exclusive `DQ01 -> DQ03`) | `COUNT(stage.yellow_trip) = COUNT(dds.fact_taxi_trip) + COUNT(audit.duplicate_log) + COUNT(out_of_window_after_DQ01)` per `source_file_id` | `89,892,322 = 89,892,258 + 5 + 59` (overlap `DQ01∩DQ03 = 0`) |
| `INV-02` | Referential Integrity | `0` orphan FKs across all 10 foreign keys in `dds.fact_taxi_trip` (out-of-range drop-off dates such as `2026-01-05` mapped via `COALESCE(dd.date_key, 0)`) | `0` orphan keys |
| `INV-03` | Key `0` Separation (`DQ13`) | `RatecodeID = 99`, `payment_type = 5`, `LocationID = 264` never map to surrogate key `0`; only `NULL`/missing/out-of-range map to `0` | `1,271,371` (`RC=99`), `7` (`PT=5`), `203,073`/`291,548` (`Loc=264` PU/DO) retain distinct keys |
| `INV-04` | KPI Subset Hierarchy | `0` rows violating `valid <= recorded`, `passenger_eligible <= valid`, `speed_eligible <= valid`, `tip_eligible <= valid` | `0` violations |
| `INV-05` | Dropoff vs. Speed Separation (`DQ10`) | `0` rows with `avg_speed_mph > 80`, `dropoff > pickup`, in Analysis Window, and `DOLocationID BETWEEN 1 AND 265` having `speed_eligible_count != 0` or `dropoff_eligible_count != 1` | `8,745` rows `>80 mph`; `8,744` in-window valid DO remain `dropoff_eligible = 1` |
| `INV-06` | OLAP Parity (No `'ALL'` Double-Count) | `DECIMAL(18, 2)` sums (`ABS(diff) < 0.01`): (a) single grand-total row of `olap.cube_taxi_trip` (`date_level = 'All'` AND all 4 cube dims = `'ALL'`, verified via `grouping_id`), (b) sum over leaf rows (`date_level = 'Month'` AND all 4 cube dims `!= 'ALL'`), and (c) sum over `olap.pbi_daily_kpi` each match `SUM()` over `dds.fact_taxi_trip` | `ABS(diff) < 0.01` across `recorded_trip_count`, `valid_trip_count`, `passenger_count_eligible_sum`, `revenue_eligible_total`, and `recorded_gross_total` (`total_amount`) |

## 5. Layer 4 — Failure-Injection & Recovery Matrix (Phase 3)

Executed on an isolated copy of `warehouse.duckdb` using a 2-month slice (`2024-01` & `2024-02`):

| Scenario | Fault Injected | Expected Immediate State | Expected Post-Recovery State (Re-run) |
| :--- | :--- | :--- | :--- |
| `FI-01` Mid-Stage Crash | Raise exception halfway through loading `2024-02` | Transaction rolls back `2024-02`; `stage.yellow_trip` keeps only `2024-01`; `etl.metadata.lset` unchanged; `file_checkpoint` not `'COMPLETED'` | Re-run loads `2024-01` & `2024-02` cleanly; zero duplicate rows; `lset` advances to `2024-02-29` |
| `FI-02` Mid-Fact Crash | Raise exception inside `fact_taxi_trip` load | `stage` retains both months (`STAGED`); `dds.fact_taxi_trip` rolled back; `etl.metadata.lset` unchanged | Re-run builds full 2-month Fact; `INV-01..INV-06` pass; `lset` advances |
| `FI-03` Failed dbt Test | Inject artificial failure in 1 dbt test | `dds` & `olap` built, `audit.test_log` records `FAIL`, `commit_watermark.py` skipped, `file_checkpoint` stays `'STAGED'`, `etl.metadata.lset` unchanged | After restoring rule and re-running, all dbt tests pass and `file_checkpoint` transitions to `'COMPLETED'` |
| `FI-04` TLC Re-publish | Alter `sha256` in test manifest for `2024-01` | Pipeline flags `2024-01` for reload, deletes prior `2024-01` rows in `stage.yellow_trip`, `dds.fact_taxi_trip`, and `audit.duplicate_log` before re-inserting | Zero duplicates; `INV-01` passes; `audit.source_manifest` reflects updated SHA-256 |

## 6. End-to-End Sample Trip Trace Template (Populate in Phase 3)

Select 1 clean `VendorID = 2` (VTS) trip from `yellow_tripdata_2024-01.parquet` during Phase 3 and record every stage verbatim:

| Stage | Object | Observed Values |
| :--- | :--- | :--- |
| Raw Source | `yellow_tripdata_2024-01.parquet` (row `#[PHASE-3]`) | `[CHỜ PHASE 3]` |
| Manifest | `audit.source_manifest` (`source_file_id = 202401`) | `[CHỜ PHASE 3]` |
| Staging Raw | `stage.yellow_trip` (schema-aligned 20 cols; `cbd_congestion_fee = NULL`) | `[CHỜ PHASE 3]` |
| Staging Clean | `stage.clean_trip` (duration, speed, tip %, residual_known/strict, 11 atomic flags, `primary_dq_reason = 'CLEAN'`) | `[CHỜ PHASE 3]` |
| Dimension Lookup | `dim_date`, `dim_time`, `dim_location` (PU/DO), `dim_vendor`, `dim_rate_code`, `dim_payment_type`, `dim_trip_profile` | `[CHỜ PHASE 3]` |
| Fact Table | `dds.fact_taxi_trip` (`trip_key`, `record_hash`, all 8 indicator cols = `1`) | `[CHỜ PHASE 3]` |
| OLAP Cube & Mart | `olap.cube_taxi_trip` (leaf + rollup) & `olap.pbi_daily_kpi` contribution | `[CHỜ PHASE 3]` |
| Watermark Commit | `etl.metadata.lset` & `audit.file_checkpoint.status = 'COMPLETED'` | `[CHỜ PHASE 3]` |
