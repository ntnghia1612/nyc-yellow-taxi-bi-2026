# End-to-End Sample Trip Trace & 24-Month Load Verification (Phase 3)

Verified on `D:\nyc-yellow-taxi-bi-2026\data\duckdb\warehouse.duckdb` (`11.12 GB`) after loading all 24 monthly Parquet files (`2024-01..2025-12`), passing **169/169** organic dbt tests (`PASS=169 WARN=0 ERROR=0 SKIP=0`, batch `LOAD_20261230_001050`), and committing `etl.metadata.lset = '2025-12-31 23:59:59'`.

## 1. End-to-End Trace of One Real Clean Trip (`VendorID = 2`, VTS)

| Stage | Object | Observed Values |
| :--- | :--- | :--- |
| Raw Source | `yellow_tripdata_2024-01.parquet` (`source_file_id = 202401`, `source_row_number = 7`) | `VendorID=2`, `pickup=2024-01-01 00:49:44`, `dropoff=2024-01-01 01:15:47`, `pax=2`, `dist=10.82 mi`, `RatecodeID=1`, `store_and_fwd_flag='N'`, `PU=138`, `DO=181`, `payment_type=1`, `fare=45.7`, `extra=6.0`, `mta_tax=0.5`, `tip=10.0`, `tolls=0.0`, `imp=1.0`, `cong=0.0`, `Airport_fee=1.75`, `cbd=missing(2024)`, `total=64.95` |
| Manifest | `audit.source_manifest` (`year_month = '2024-01'`) | `file_name='yellow_tripdata_2024-01.parquet'`, `byte_size=49,961,641`, `row_count=2,964,624`, `sha256=c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510` |
| Staging Raw | `stage.yellow_trip` | Schema aligned to 20 canonical cols (`cbd_congestion_fee = NULL`), `source_batch_id='LOAD_20261229_231846'` |
| Staging Clean | `stage.clean_trip` (via `DQ01 -> DQ03` + flags) | `trip_duration_sec=1563.0`, `avg_speed_mph=24.9213`, `known_component_sum=64.95`, `amount_residual_known=0.00`, `amount_residual_strict=0.00`, `total_amount_ex_cbd=64.95`, `trip_tip_pct=21.8818`, `is_invalid_trip=0`, `quality_issue_count=0`, `primary_dq_reason='CLEAN'` |
| Dimension Lookups | `dds.dim_*` | `pickup_date_key=20240101` (`2024-Q1`, `2024-01`, `is_weekend=false`, `is_holiday=true` New Year's Day); `pickup_time_key=50` (`00:49`, `Early Morning (00–05)`, order `1`); `dropoff_date_key=20240101`, `dropoff_time_key=76`; `PU=138` (`Queens`, `LaGuardia Airport`), `DO=181` (`Brooklyn`, `Park Slope`); `vendor_key=2` (`VTS`, `is_core_vendor=1`); `rate_code_key=1` (`Standard rate`, `Standard`); `payment_type_key=2` (`Credit card`, `Card`); `trip_profile_key=31` (`Group 2-4`, `Very Long (10-100 mi)`, `N`) |
| Fact Table | `dds.fact_taxi_trip` | `trip_key='2caaa5daf062bd3a23da9979310e4431'`, `record_hash='64641545b8ec3d9e3dd6b87b3159df4e'`, all 8 KPI masks (`recorded`, `valid`, `revenue_eligible`, `passenger_eligible`, `speed_eligible`, `tip_eligible`, `pickup_eligible`, `dropoff_eligible`) `= 1`, `cbd_congestion_fee=NULL` |
| OLAP Cube & Mart | `olap.cube_taxi_trip` leaf & `olap.pbi_daily_kpi` | Cube leaf (`date_level='Month'`, `grouping_id=0`, `2024-01`, `Queens × VTS × Credit card × Standard rate`): `101,139` trips, `$6,736,329.08` revenue eligible. Daily KPI (`20240101`): `81,013` recorded, `75,174` valid, `$2,442,920.11` revenue eligible |
| Watermark Commit | `etl.metadata` & `audit.file_checkpoint` | `audit.file_checkpoint(202401)`: `status='COMPLETED'`, `batch_id='LOAD_20261230_001050'`, `updated_at=2026-12-30 00:15:11.785937`; `etl.metadata.lset='2025-12-31 23:59:59'` |

## 2. 24-Month Grand Total Reconciliation (`INV-01` & `INV-06`)

- **Row conservation (`INV-01`):** `89,892,322` (`stage.yellow_trip`) = `89,892,258` (`dds.fact_taxi_trip`) + `5` (`audit.duplicate_log`) + `59` (`out_of_window_after_DQ01`). Diff = **`0`**.
- **OLAP parity (`INV-06`, exact `$0.00` diff):**

| Source | `recorded_trip_count` | `valid_trip_count` | `revenue_eligible_total` | `recorded_gross_total` |
| :--- | ---: | ---: | ---: | ---: |
| `dds.fact_taxi_trip` | `89,892,258` | `83,621,260` | `$2,449,337,778.14` | `$2,456,933,304.36` |
| `olap.cube_taxi_trip` grand (`date_level='All'`, `grouping_id=127`) | `89,892,258` | `83,621,260` | `$2,449,337,778.14` | `$2,456,933,304.36` |
| `olap.cube_taxi_trip` leaf sum (`date_level='Month'`, `grouping_id=0`) | `89,892,258` | `83,621,260` | `$2,449,337,778.14` | `$2,456,933,304.36` |
| `olap.pbi_daily_kpi` sum | `89,892,258` | `83,621,260` | `$2,449,337,778.14` | `$2,456,933,304.36` |

- **Additional totals:** `invalid_trip_count=6,270,998` | `revenue_eligible_count=84,885,874` | `passenger_eligible_count=70,460,517` (`sum=93,296,404`) | `speed_eligible_count=83,615,876` | `tip_eligible_count=60,390,810` | `revenue_ex_cbd_total=$2,424,689,409.64` | `cbd_congestion_fee_sum=$24,648,368.50` | `negative_total_sum=-$41,828,397.06`.

## 3. All Table Row Counts (5 Schemas)

| Schema | Table | Rows |
| :--- | :--- | ---: |
| `stage` | `yellow_trip` / `clean_trip` (batch 12) / `taxi_zone` / `taxi_zone_shape` / `us_federal_holidays` | `89,892,322` / `8,486,447` / `265` / `263` / `23` |
| `dds` | `fact_taxi_trip` / `snap_taxi_zone` / `dim_date` / `dim_time` / `dim_location` / `dim_location_geometry` / `dim_vendor` / `dim_rate_code` / `dim_payment_type` / `dim_trip_profile` | `89,892,258` / `265` / `733` / `1,441` / `266` / `263` / `5` / `8` / `8` / `73` |
| `olap` | `cube_taxi_trip` (`All=1,253`, `Year=2,307`, `Quarter=8,283`, `Month=22,544`) | `34,387` |
| `olap` | `pbi_daily_kpi` / `pbi_monthly_decomp` / `pbi_rate_code_perf` / `pbi_trip_profile` / `pbi_zone_spatial` / `pbi_pickup_dropoff_time` / `pbi_dq_audit` / `pbi_payment_zone_month` / `pbi_top_routes` / `pbi_zone_vendor_time` | `731` / `192` / `192` / `4,292` / `6,431` / `8,082` / `9,182` / `27,824` / `834,467` / **`4,128,824`** |
| `etl` | `metadata` | `1` |
| `audit` | `source_manifest` / `file_checkpoint` / `etl_batch` / `etl_step_log` / `duplicate_log` / `test_log` | `26` / `24` / `14` / `75` / `5` / `169` |

> **Phase 4 Benchmark Flag:** `olap.pbi_zone_vendor_time` has `4,128,824` rows (above the ~2–3M row warning threshold in `PLAN.md`). Phase 4 will benchmark its ZSTD Parquet export size and Power BI Desktop performance, splitting into `pbi_borough_vendor_time` + `pbi_zone_vendor_month_hour` if needed.

## 4. `primary_dq_reason` Distribution (24 Months, `89,892,258` Fact Rows)

| `primary_dq_reason` | Rows |
| :--- | ---: |
| `CLEAN` | `55,995,952` |
| `TOTAL_INCONSISTENT` | `14,461,839` |
| `PASSENGER_UNKNOWN` | `13,158,066` |
| `NEGATIVE_FARE` | `2,000,268` |
| `DURATION_INVALID` | `1,593,442` |
| `NEGATIVE_OR_ZERO_TOTAL` | `1,427,620` |
| `DISTANCE_NONPOSITIVE` | `1,245,909` |
| `SPEED_OUTLIER` | `5,384` |
| `DISTANCE_OUTLIER` | `3,676` |
| `AMOUNT_OVER_CAP` | `83` |
| `SUSPECTED_DUPLICATE` | `14` |
| `FEE_COMPONENT_MISSING` | `5` |
