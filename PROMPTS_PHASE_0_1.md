# PROMPTS_PHASE_0_1.md — Copy-Paste Prompts for Antigravity IDE (Phase 0 & Phase 1)

Run inside the standalone workspace `D:\nyc-yellow-taxi-bi-2026` (never inside `d:\nyc-yellow-taxi-dwh`).
Follow strict `PLAN -> CODE -> REVIEW` separation — never merge `PLAN` and `CODE`.

> **Reference & Runtime Confirmed (Option A):** `project_Demo` (Google Drive) & Topic 3 DuckDB Guide confirm **Mage AI (`localhost:6789`) + DuckDB (`extensions: [parquet]`) + `dbt-duckdb` + Power BI Parquet import** (NOT PostgreSQL). Execution mode: **`uv` on Windows** for scripts/profiling/dbt/tests + **Docker Compose** for Mage AI.

---

## Phase 0: Project Scaffold, Environment Setup & Automated TLC Downloader

### Prompt 0A — PLAN (Read-Only)
```text
Read GEMINI.md and PLAN.md in full inside D:\nyc-yellow-taxi-bi-2026.
We are starting Phase 0 (Environment, project_Demo Scaffold & Automated TLC Downloader).

[STAGE: PLAN — READ-ONLY]
Do NOT create, edit, or execute any files yet. Provide a concise plan covering:
1. Exact directory tree matching GEMINI.md & confirmed project_Demo layout (including data/duckdb/tmp/, docs/profiling/, docs/design/, docs/metadata/, and dbt_transformer/{model,snapshot,macros,seeds,tests}/ with active SCD2 snap_taxi_zone.sql planned).
2. dbt_transformer/dbt_project.yml explicitly declaring model-paths: ["model"], snapshot-paths: ["snapshot"], macro-paths: ["macros"], seed-paths: ["seeds"], test-paths: ["tests"], plus macros/generate_schema_name.sql (prevents project_Demo's default main_stage / main_dds / main_olap schema prefixing) and profiles.yml (extensions: [parquet], DuckDB settings, relative/env paths — NO C:/TGHONG/... hardcoding).
3. Dependency manifest (pyproject.toml / runtime config — note native Windows uv matching project_Demo vs. Docker/WSL2 trade-off for mage-ai dependency pins) covering: duckdb, mage-ai, dbt-core, dbt-duckdb, geopandas, pyogrio, shapely, topojson, pyarrow, pandas, holidays, httpx, pytest, ruff, plus .gitignore rules (ignoring data/landing, data/duckdb, data/export_parquet, dbt logs/target).
4. Design of script/download_tlc_data.py:
   - Official NYC TLC CloudFront URLs for 24 Yellow Taxi Parquet files (2024-01 to 2025-12), taxi_zone_lookup.csv, and taxi_zones.zip (26 total files).
   - CLI flags: --years 2024 2025, --dry-run, --force, --max-workers 4.
   - Atomic streaming downloads (.part -> rename), retry/backoff, and Content-Length / ETag download integrity check.
   - Local SHA-256 computation & persistence (NOTE: NYC TLC does NOT publish official SHA-256 checksums — SHA-256 is computed locally to detect future re-published files and changes on --force).
   - Parquet footer inspection via pyarrow.parquet.read_schema / read_metadata (zero full-file RAM load) to populate source_manifest.json with:
     file_name, file_type, year_month, source_url, etag, byte_size, row_count, column_names, sha256, downloaded_at
     (ready for direct upsert into audit.source_manifest in Phase 2, plus optional lightweight snapshot copy to docs/metadata/source_manifest_snapshot.json).
5. pytest unit test plan (mocked HTTP streaming, URL builder for 26 files, Content-Length mismatch detection, local SHA-256 change detection on re-download, atomic .part cleanup on failure, pyarrow footer schema extraction, idempotent skip behavior).
Wait for my approval (and runtime environment confirmation) before writing code.
```

### Prompt 0B — CODE (Run after approving 0A AND confirming runtime environment)
```text
Approved. Proceed to [STAGE: CODE] for Phase 0 inside D:\nyc-yellow-taxi-bi-2026:
1. Initialize git repo if needed (git init -b main), commit GEMINI.md, PLAN.md, and PROMPTS_PHASE_0_1.md as the baseline commit, then create and checkout branch feat/phase-0-setup.
2. Create the full project_Demo directory scaffold (including data/duckdb/tmp/ auto-mkdir, dbt_transformer/macros/generate_schema_name.sql, and dbt_transformer/profiles.yml with extensions: [parquet] + DuckDB settings + relative/env paths — NO hardcoded C:/TGHONG/... paths), .gitignore, pyproject.toml, metadata.yaml, io_config.yaml, and dbt_transformer/dbt_project.yml (declaring model-paths: ["model"], snapshot-paths: ["snapshot"], macro-paths: ["macros"], seed-paths: ["seeds"], test-paths: ["tests"]).
3. Implement script/download_tlc_data.py using pathlib (no hardcoded absolute paths), httpx streaming downloads to .part files, exponential backoff retries, Content-Length/ETag check, local SHA-256 calculation, pyarrow Parquet footer metadata extraction, and idempotent manifest persistence to data/landing/source_manifest.json (with optional --copy-manifest-to docs/metadata/source_manifest_snapshot.json).
4. Write unit tests in tests/test_download_tlc_data.py and run:
   - pytest -v (via confirmed runner, e.g., uv run pytest -v)
   - ruff check .
   - python script/download_tlc_data.py --dry-run
Report the exact command outputs and stop for REVIEW.
```

### Prompt 0C — REVIEW
```text
Switch to [STAGE: REVIEW].
Audit all files created in feat/phase-0-setup against GEMINI.md.
Output findings strictly in the format:
L<line>: <problem>. <fix>.
Check specifically for:
- Exact folder/file names matching project_Demo, dbt_project.yml declaring model-paths: ["model"], snapshot-paths: ["snapshot"], macro-paths: ["macros"], seed-paths: ["seeds"], test-paths: ["tests"], generate_schema_name.sql preventing main_* schema prefixes, and profiles.yml enabling extensions: [parquet].
- No hardcoded absolute OS paths (no C:/TGHONG/... or local drive letters); data/duckdb/tmp/ is handled safely.
- Memory-safe streaming writes, Content-Length check, and atomic .part -> rename handling on interrupted downloads.
- No fake claim of verifying against a nonexistent remote TLC SHA-256 checksum.
- source_manifest.json schema contains file_name, file_type, year_month, source_url, etag, byte_size, row_count, column_names, sha256, downloaded_at (via Parquet footer metadata, zero RAM spike).
```

---

## Phase 1A: Full Raw Data Profiling (Per-Column + Schema Drift + `DQ01–DQ16` + Threshold Validation)

*(Prerequisite: Download the 24 Parquet files, `taxi_zone_lookup.csv`, and `taxi_zones.zip` into `data/landing/` via `script/download_tlc_data.py`.)*

### Prompt 1A — PLAN (Read-Only)
```text
Read GEMINI.md and PLAN.md. Phase 0 is complete and raw files are in data/landing/.
We are starting Phase 1A (Full Raw Data Profiling: Per-Column Source Survey, Schema Drift, Lookup/Spatial Checks, DQ01–DQ16 Anomalies & Empirical Threshold Validation).

[STAGE: PLAN — READ-ONLY]
Do NOT write or edit code yet. Design script/profile_raw_data.py with the following constraints:
1. Auto-create data/duckdb/tmp/ and use DuckDB SQL streaming (SET memory_limit, temp_directory, preserve_insertion_order=false) — NEVER load full Parquet files into Pandas RAM.
2. Memory-safe quantile & distinct strategy:
   - Use approx_quantile(col, [0.5, 0.95, 0.99, 0.999]) (clearly labeled approximate in outputs!) instead of exact PERCENTILE_CONT across all 20 columns at once.
   - Batch profiling queries by year and small column groups to stay safely within memory_limit on ~90M rows.
3. Part A — Case-Sensitive Schema Drift Audit + Per-Column Source Survey (Rubric 5%):
   - Use pyarrow.parquet.read_schema on EVERY individual monthly Parquet file to detect column-name differences (including casing such as Airport_fee vs airport_fee), data-type drift (e.g., INT32 vs INT64, FLOAT vs DOUBLE), and missing columns (cbd_congestion_fee in 2024).
   - Cross-check SUM(per_file_row_counts) == combined_yellow_trip_rows.
   - For EVERY raw column in 2024 Yellow Taxi Parquet, 2025 Yellow Taxi Parquet, taxi_zone_lookup.csv (read with keep_default_na=False), and taxi_zones.zip attributes: compute data_type, total_rows, null_count, null_pct, distinct_count, min_val, max_val, approx p50/p95/p99/p99.9 (numeric cols), and top 3 MOST FREQUENT non-null values with counts & % (GROUP BY ... ORDER BY COUNT(*) DESC LIMIT 3, never arbitrary LIMIT 3).
4. Part B — Lookup & Spatial Integrity Profiling (DQ14):
   - Detect duplicate Zone names in taxi_zone_lookup.csv (empirical proof for joining on LocationID, not Zone).
   - Check orphan PULocationID / DOLocationID values in Yellow Taxi trips that do not exist in taxi_zone_lookup.csv.
   - Verify taxi_zones.zip polygon count, unique LocationID count, invalid polygon count in EPSG:2263, and missing geometry for Zones 264/265.
5. Part C — Deep DQ01–DQ16 Anomaly & Threshold Validation Profiling:
   - DQ01: NULL-safe across ALL 20 columns (IS NOT DISTINCT FROM / full-column grouping); report BOTH within-file duplicates AND cross-file duplicates, plus explicit overlap count between DQ01 and DQ03!
   - DQ05 / DQ07: separate trip_distance = 0 vs < 0 vs NULL, and total revenue of trip_distance <= 0 revenue-eligible trips; report fare/total <= 0 and > 1000 counts.
   - DQ09: compute BOTH amount_residual_known (COALESCE all 9 components) AND amount_residual_strict (NULL if any non-CBD component is NULL), grouped by VendorID (CMT vs VTS) and is_flex_fare!
   - DQ10: verify dropoff <= pickup vs speed > 80 mph separation AND report VendorID = 7 (Helix) duration == 0 breakdown.
   - DQ11: count Credit Card trips with tip_amount / fare_amount > 2.0 (validates our 2.0x cap empirically vs unfiltered) and compare fare-weighted vs trip-mean tip %.
   - DQ12: separate passenger_count = 0 vs NULL vs > 6, and verify valid_trip_count = 1 dependency for passenger_eligible_count.
   - DQ15: detect exact first non-null / > 0 date of cbd_congestion_fee and inspect 2025-01-01..04 rows explicitly.
   - DQ16: baseline passenger_coverage, revenue_coverage, and Flex Fare share by YEAR and by BOROUGH (all 5 NYC boroughs explicit).
   - Threshold Validation Table: compare every baseline hypothesis in GEMINI.md against empirical p95/p99/p99.9 quantiles so we justify or refine cutoffs BEFORE freezing rule_version = 1.
6. Export docs/profiling/profiling_summary.json and docs/profiling/profiling_report.md (standard Markdown pipe tables, no #section anchor links).
7. Outline pytest tests in tests/test_profile_raw_data.py using synthetic Parquet/CSV fixtures covering per-column stats, top-3 frequency ranking, pyarrow casing/dtype drift, duplicate Zone names, orphan LocationID, DQ01/DQ03 overlap, DQ09 NULL handling, DQ10 speed-vs-dropoff separation, DQ11 >2.0x cap, and DQ12 valid-trip dependency.
Wait for my approval before writing code.
```

### Prompt 1B — CODE (Run after approving 1A)
```text
Approved. Proceed to [STAGE: CODE] for Phase 1A (Profiling):
1. Create and checkout branch feat/phase-1-profiling-design from main.
2. Implement script/profile_raw_data.py with CLI options (--landing-dir, --output-dir, --memory-limit 6GB).
3. Write tests/test_profile_raw_data.py covering all synthetic test cases planned in 1A.
4. Run:
   - pytest -v
   - ruff check .
   - python script/profile_raw_data.py
5. Print a concise summary of: raw row counts (incl. per-file sum reconciliation), casing/dtype schema drift, duplicate Zone names, orphan keys, DQ01–DQ16 metrics (incl. DQ01/DQ03 overlap, DQ09 by Vendor/Flex, DQ10 Helix, DQ11 >2.0x tip), and Threshold Validation recommendations, then stop for REVIEW.
```

### Prompt 1C — REVIEW (Profiling)
```text
Switch to [STAGE: REVIEW].
Audit script/profile_raw_data.py, tests/test_profile_raw_data.py, docs/profiling/profiling_summary.json, and docs/profiling/profiling_report.md against GEMINI.md.
Output findings strictly in the format:
L<line>: <problem>. <fix>.
Verify specifically:
- Every raw column across 2024 Parquet, 2025 Parquet, CSV, and Shapefile reports type, null %, distinct count, min/max, approx quantiles (explicitly labeled approximate), and top-3 most frequent non-null values.
- profiling_summary.json schema matches profiling_report.md numbers 1-to-1, and SUM(per_file_row_counts) == combined_total_rows.
- pyarrow detects case-sensitive column names & dtype drift across all 24 Parquet files.
- Duplicate Zone names and orphan PULocationID/DOLocationID are reported accurately; CSV uses keep_default_na=False.
- DQ01 is NULL-safe across ALL 20 columns (not just cbd_congestion_fee) and reports cross-file duplicates + DQ01/DQ03 overlap.
- DQ09 computes both amount_residual_known and amount_residual_strict grouped by VendorID and is_flex_fare.
- DQ10 separates dropoff <= pickup from speed > 80 mph (speed > 80 does NOT exclude dropoff_eligible_count) and reports Helix duration == 0.
- DQ11 quantifies tip/fare > 2.0; DQ12 splits 0 / NULL / > 6 and requires valid_trip_count = 1.
- Zero OOM risk on ~90M rows (no full-Parquet Pandas loads, no single-pass exact PERCENTILE_CONT across 20 columns).
```

---

## Phase 1B: System Design & Metadata Specs (Rubric 15% — Strict 3-Stage Split)

### Prompt 1D-PLAN — PLAN (Read-Only)
```text
Read GEMINI.md, PLAN.md, and docs/profiling/profiling_summary.json.
We are starting Phase 1B (Design Requirements & Metadata Documentation on branch feat/phase-1-profiling-design).

[STAGE: PLAN — READ-ONLY]
Do NOT create or edit files yet. Provide a concise blueprint covering:
1. Any Threshold Change Notes recommended by empirical profiling quantiles (confirming rule_version = 1 cutoffs before writing docs/diagrams).
2. Exact table/column outline for docs/metadata/data_dictionary.md (all 5 DuckDB schemas incl. snap_taxi_zone SCD2, 7 Metadata categories, 4 DW characteristics [G3.2], Star-vs-Snowflake & single-Fact rationale [G3.3], and OLAP Operation Justification Matrix mapping AR-B1..B8, AR-A1..A5, AR-DQ to roll-up/drill-down/slice/dice/pivot [G5.2]).
3. Exact column-mapping schema for docs/metadata/source_to_target_mapping.csv.
4. Structure of docs/design/test_suite_spec.md (pytest unit tests, organic dbt test design — NO hardcoded copied test counts — all 6 Reconciliation Invariants with mutually exclusive DQ01->DQ03 order & grand-total/leaf OLAP parity, failure-injection recovery scenarios, and 1 end-to-end sample trip trace template).
5. Layout/page breakdown of the 4 Draw.io diagrams (architecture_3tier.drawio, star_schema_erd.drawio, etl_workflow.drawio, dashboard_wireframe.drawio covering AR-B1..B8, AR-A1..A5, AR-DQ, all 5 NYC boroughs explicit, low-sample badges, DQ16 coverage, and SCD2 snap_taxi_zone).
Wait for my approval before generating files.
```

### Prompt 1D-CODE-DOCS — CODE Batch 1 (Markdown & CSV Specs)
```text
Approved. Proceed to [STAGE: CODE] Batch 1 (Docs & Metadata) on feat/phase-1-profiling-design:
1. docs/design/test_suite_spec.md
2. docs/metadata/data_dictionary.md
3. docs/metadata/source_to_target_mapping.csv

Ensure 100% alignment with GEMINI.md and docs/profiling/profiling_summary.json:
- Use AR-B1..AR-B8 (exact 1-to-1 with BI_PROJECT_LAB_2627.pdf Basic #1–#8), AR-A1..AR-A5a/AR-A5b, and AR-DQ.
- Do NOT hardcode copied test counts (e.g., never write "57+ dbt tests").
- Include explicit primary_dq_reason precedence, amount_residual_known vs. amount_residual_strict, Tip % & Speed weighted + trip-mean formulas, AR-A3 2-step decomposition formulas, AR-A4 leap-year/ex-CBD normalization, snap_taxi_zone (SCD2), and OLAP Operation Justification Matrix (G5.2).
Report file paths and row/table counts, then proceed to Batch 2 once I approve.
```

### Prompt 1D-CODE-DIAG — CODE Batch 2 (4 Draw.io XML Diagrams)
```text
Approved. Proceed to [STAGE: CODE] Batch 2 (Draw.io Diagrams) on feat/phase-1-profiling-design:
Generate valid, well-spaced, non-overlapping Draw.io XML files:
1. docs/design/architecture_3tier.drawio (Source -> Staging -> DDS [incl. snap_taxi_zone SCD2] -> OLAP [cube + 10 marts] -> Power BI + etl/audit control layer).
2. docs/design/star_schema_erd.drawio (fact_taxi_trip + 7 Dimensions + dim_location_geometry outrigger + snap_taxi_zone SCD2, showing PK/FK, surrogate keys, key 0 rule, and cardinalities).
3. docs/design/etl_workflow.drawio (Mage AI + dbt DAG: load_manifest -> Stage [STAGED, DELETE+INSERT per source_file_id] -> dbt snapshot -> dbt run -> dbt test [6 invariants] -> commit_watermark [COMPLETED & LSET=CET] -> Parquet/TopoJSON export, plus explicit rollback/failure path).
4. docs/design/dashboard_wireframe.drawio (Multi-page Power BI wireframe mapping EVERY AR-B1..B8, AR-A1..A5a/b, and AR-DQ requirement to visuals, slicers, all 5 NYC boroughs explicit, PU/DO toggle, Choropleth Shape Map + Outside Map callout, low-sample badge, and DQ16 coverage).

Validate XML well-formedness for all 4 files with Python xml.etree.ElementTree and remind me to visually inspect them in draw.io Desktop / VS Code Draw.io extension. Stop for REVIEW.
```

### Prompt 1E — REVIEW (Phase 1B Cross-File Consistency Audit)
```text
Switch to [STAGE: REVIEW].
Audit docs/design/* and docs/metadata/* against GEMINI.md, PLAN.md, and docs/profiling/profiling_summary.json.
Output findings strictly in the format:
L<line>: <problem>. <fix>.
Check specifically for:
- Exact cross-file consistency of table names, column names, surrogate keys, DQ01–DQ16 flags, and primary_dq_reason precedence across data_dictionary.md, source_to_target_mapping.csv, test_suite_spec.md, and all 4 .drawio files.
- Complete 1-to-1 coverage of AR-B1..AR-B8, AR-A1..AR-A5a/b, and AR-DQ in dashboard_wireframe.drawio and data_dictionary.md (OLAP Justification Matrix).
- Every baseline threshold is justified using actual profiling_summary.json numbers (no unjustified magic constants and zero hardcoded "57+" test counts).
- Valid XML syntax and no clipped/overlapping box coordinates across all 4 .drawio files.
- snap_taxi_zone SCD2, amount_residual_known vs. strict, DQ01->DQ03 order, and grand-total/leaf OLAP parity invariant are consistently documented everywhere.
```
