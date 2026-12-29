# NYC Yellow Taxi 2024–2025 — Raw Data Profiling Report (Phase 1A)

Generated at: `2026-12-29T16:10:21Z` | Memory limit: `6GB`

> **Quantile note:** Trip-table quantiles (`p50`, `p95`, `p99`, `p99.9`) use DuckDB `approx_quantile` (T-Digest). Small reference tables (`taxi_zone_lookup.csv`, `taxi_zones.zip`) use exact pandas quantiles.

## 1. Source Volume & Schema Drift Reconciliation

| Metric | Value |
| :--- | ---: |
| Monthly Parquet files | 24 |
| Sum of per-file footer row counts | 89,892,322 |
| Combined DuckDB `union_by_name` rows | 89,892,322 |
| Per-file sum matches combined? | `True` |
| Total Parquet bytes | 1,522,975,012 |
| Unique Arrow schemas | 2 |
| Missing columns across files | `{'cbd_congestion_fee': ['yellow_tripdata_2024-01.parquet', 'yellow_tripdata_2024-02.parquet', 'yellow_tripdata_2024-03.parquet', 'yellow_tripdata_2024-04.parquet', 'yellow_tripdata_2024-05.parquet', 'yellow_tripdata_2024-06.parquet', 'yellow_tripdata_2024-07.parquet', 'yellow_tripdata_2024-08.parquet', 'yellow_tripdata_2024-09.parquet', 'yellow_tripdata_2024-10.parquet', 'yellow_tripdata_2024-11.parquet', 'yellow_tripdata_2024-12.parquet']}` |
| Case-variant column collisions | `{}` |
| Arrow dtype drift columns | `{}` |

- Smallest monthly file: `yellow_tripdata_2024-01.parquet` (49,961,641 B, 2,964,624 rows).
- Largest monthly file: `yellow_tripdata_2025-05.parquet` (77,837,865 B, 4,591,845 rows).

## 2. Per-Column Source Survey (Rubric 5%)

### 2.1 Yellow Taxi 2024

| Column | Type | Rows | Nulls | Null % | Distinct | Min | Max | p50 | p95 | p99 | p99.9 | Top 3 (most frequent) |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| `VendorID` | `INTEGER` | 41,169,720 | 0 | 0.00% | 4 | `1` | `7` | 2.0000 | 2.0000 | 2.0000 | 2.0000 | `2` (31,451,503, 76.39%); `1` (9,715,918, 23.60%); `6` (2,069, 0.01%) |
| `tpep_pickup_datetime` | `TIMESTAMP` | 41,169,720 | 0 | 0.00% | 20,049,544 | `2002-12-31T16:46:07` | `2026-06-26T23:53:12` | NULL | NULL | NULL | NULL | `2024-04-02 18:15:00` (17, 0.00%); `2024-06-14 19:33:00` (17, 0.00%); `2024-11-06 12:00:00` (16, 0.00%) |
| `tpep_dropoff_datetime` | `TIMESTAMP` | 41,169,720 | 0 | 0.00% | 20,030,251 | `2002-12-31T17:24:07` | `2026-06-27T20:59:10` | NULL | NULL | NULL | NULL | `2024-04-20 00:00:00` (25, 0.00%); `2024-12-13 07:59:20` (24, 0.00%); `2024-12-13 07:59:19` (23, 0.00%) |
| `passenger_count` | `BIGINT` | 41,169,720 | 4,091,232 | 9.94% | 10 | `0` | `9` | 1.0000 | 3.0000 | 5.0000 | 6.0000 | `1` (28,632,703, 69.55%); `2` (5,410,774, 13.14%); `3` (1,282,073, 3.11%) |
| `trip_distance` | `DOUBLE` | 41,169,720 | 0 | 0.00% | 8,808 | `0.0` | `398608.62` | 1.7545 | 14.2419 | 20.0822 | 41.5970 | `0.0` (776,305, 1.89%); `0.9` (519,150, 1.26%); `1.0` (517,069, 1.26%) |
| `RatecodeID` | `BIGINT` | 41,169,720 | 4,091,232 | 9.94% | 7 | `1` | `99` | 1.0000 | 2.0000 | 98.9687 | 99.0000 | `1` (34,651,027, 84.17%); `2` (1,406,870, 3.42%); `99` (466,974, 1.13%) |
| `store_and_fwd_flag` | `VARCHAR` | 41,169,720 | 4,091,232 | 9.94% | 2 | `N` | `Y` | NULL | NULL | NULL | NULL | `N` (36,903,316, 89.64%); `Y` (175,172, 0.43%) |
| `PULocationID` | `INTEGER` | 41,169,720 | 0 | 0.00% | 263 | `1` | `265` | 161.3518 | 249.2800 | 263.0000 | 264.1977 | `132` (1,989,994, 4.83%); `237` (1,915,441, 4.65%); `161` (1,914,607, 4.65%) |
| `DOLocationID` | `INTEGER` | 41,169,720 | 0 | 0.00% | 262 | `1` | `265` | 162.0683 | 257.7703 | 263.3153 | 265.0000 | `236` (1,793,164, 4.36%); `237` (1,723,802, 4.19%); `161` (1,539,905, 3.74%) |
| `payment_type` | `BIGINT` | 41,169,720 | 0 | 0.00% | 6 | `0` | `5` | 1.0000 | 2.0000 | 4.0000 | 4.0000 | `1` (30,452,159, 73.97%); `2` (5,540,088, 13.46%); `0` (4,091,232, 9.94%) |
| `fare_amount` | `DOUBLE` | 41,169,720 | 0 | 0.00% | 18,268 | `-2261.2` | `335544.44` | 13.7423 | 65.2245 | 80.3814 | 155.8596 | `8.6` (1,664,658, 4.04%); `9.3` (1,646,607, 4.00%); `10.0` (1,628,002, 3.95%) |
| `extra` | `DOUBLE` | 41,169,720 | 0 | 0.00% | 151 | `-9.25` | `65.99` | 1.0000 | 5.0000 | 7.5240 | 10.8867 | `0.0` (18,860,810, 45.81%); `2.5` (8,998,882, 21.86%); `1.0` (7,246,637, 17.60%) |
| `mta_tax` | `DOUBLE` | 41,169,720 | 0 | 0.00% | 27 | `-0.5` | `41.3` | 0.5000 | 0.5000 | 0.5000 | 0.5000 | `0.5` (40,085,950, 97.37%); `-0.5` (583,161, 1.42%); `0.0` (500,213, 1.22%) |
| `tip_amount` | `DOUBLE` | 41,169,720 | 0 | 0.00% | 7,970 | `-300.0` | `999.99` | 2.6094 | 11.7035 | 17.9493 | 31.9080 | `0.0` (11,824,107, 28.72%); `2.0` (1,902,080, 4.62%); `1.0` (1,451,302, 3.53%) |
| `tolls_amount` | `DOUBLE` | 41,169,720 | 0 | 0.00% | 3,951 | `-140.63` | `1702.88` | 0.0000 | 6.9400 | 6.9440 | 21.9673 | `0.0` (38,034,236, 92.38%); `6.94` (2,821,587, 6.85%); `13.38` (43,635, 0.11%) |
| `improvement_surcharge` | `DOUBLE` | 41,169,720 | 0 | 0.00% | 7 | `-1.0` | `2.0` | 1.0000 | 1.0000 | 1.0000 | 1.0000 | `1.0` (40,250,612, 97.77%); `-1.0` (606,107, 1.47%); `0.0` (307,455, 0.75%) |
| `total_amount` | `DOUBLE` | 41,169,720 | 0 | 0.00% | 42,932 | `-2265.45` | `335550.94` | 20.9940 | 82.1949 | 105.2476 | 190.9996 | `16.8` (531,365, 1.29%); `12.6` (489,082, 1.19%); `21.0` (458,862, 1.11%) |
| `congestion_surcharge` | `DOUBLE` | 41,169,720 | 4,091,232 | 9.94% | 8 | `-2.5` | `2.52` | 2.5000 | 2.5000 | 2.5000 | 2.5000 | `2.5` (33,601,544, 81.62%); `0.0` (2,981,167, 7.24%); `-2.5` (495,742, 1.20%) |
| `Airport_fee` | `DOUBLE` | 41,169,720 | 4,091,232 | 9.94% | 4 | `-1.75` | `1.75` | 0.0000 | 1.7500 | 1.7500 | 1.7500 | `0.0` (33,765,255, 82.01%); `1.75` (3,213,953, 7.81%); `-1.75` (99,253, 0.24%) |

### 2.2 Yellow Taxi 2025

| Column | Type | Rows | Nulls | Null % | Distinct | Min | Max | p50 | p95 | p99 | p99.9 | Top 3 (most frequent) |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| `VendorID` | `INTEGER` | 48,722,602 | 0 | 0.00% | 4 | `1` | `7` | 2.0000 | 2.0000 | 6.3891 | 7.0000 | `2` (38,575,846, 79.17%); `1` (9,586,873, 19.68%); `7` (535,901, 1.10%) |
| `tpep_pickup_datetime` | `TIMESTAMP` | 48,722,602 | 0 | 0.00% | 21,631,750 | `2007-12-05T18:45:00` | `2025-12-31T23:59:59` | NULL | NULL | NULL | NULL | `2025-12-15 17:38:00` (48, 0.00%); `2025-03-20 21:59:00` (20, 0.00%); `2025-03-01 19:24:00` (19, 0.00%) |
| `tpep_dropoff_datetime` | `TIMESTAMP` | 48,722,602 | 0 | 0.00% | 21,616,596 | `2007-12-05T19:02:00` | `2026-01-05T13:00:34` | NULL | NULL | NULL | NULL | `2025-12-15 17:38:00` (50, 0.00%); `2025-01-19 00:00:00` (21, 0.00%); `2025-02-14 20:25:00` (21, 0.00%) |
| `passenger_count` | `BIGINT` | 48,722,602 | 11,611,894 | 23.83% | 10 | `0` | `9` | 1.0000 | 3.0000 | 4.0000 | 5.9999 | `1` (29,413,400, 60.37%); `2` (5,126,625, 10.52%); `3` (1,207,185, 2.48%) |
| `trip_distance` | `DOUBLE` | 48,722,602 | 0 | 0.00% | 10,273 | `0.0` | `397994.37` | 1.8476 | 12.8569 | 19.5988 | 37.5552 | `0.0` (1,402,958, 2.88%); `0.9` (504,616, 1.04%); `1.0` (501,067, 1.03%) |
| `RatecodeID` | `BIGINT` | 48,722,602 | 11,611,894 | 23.83% | 7 | `1` | `99` | 1.0000 | 2.0000 | 99.0000 | 99.0000 | `1` (34,292,985, 70.38%); `2` (1,297,934, 2.66%); `99` (804,397, 1.65%) |
| `store_and_fwd_flag` | `VARCHAR` | 48,722,602 | 11,611,894 | 23.83% | 2 | `N` | `Y` | NULL | NULL | NULL | NULL | `N` (36,999,493, 75.94%); `Y` (111,215, 0.23%) |
| `PULocationID` | `INTEGER` | 48,722,602 | 0 | 0.00% | 262 | `1` | `265` | 161.0000 | 249.2393 | 263.0000 | 263.9918 | `237` (2,125,560, 4.36%); `161` (2,089,754, 4.29%); `132` (2,062,456, 4.23%) |
| `DOLocationID` | `INTEGER` | 48,722,602 | 0 | 0.00% | 263 | `1` | `265` | 161.7490 | 254.6927 | 263.0000 | 265.0000 | `236` (1,939,216, 3.98%); `237` (1,927,522, 3.96%); `161` (1,726,993, 3.54%) |
| `payment_type` | `BIGINT` | 48,722,602 | 0 | 0.00% | 6 | `0` | `5` | 1.0000 | 2.0000 | 4.0000 | 4.0000 | `1` (31,054,000, 63.74%); `0` (11,611,894, 23.83%); `2` (4,654,345, 9.55%) |
| `fare_amount` | `DOUBLE` | 48,722,602 | 0 | 0.00% | 21,921 | `-1807.6` | `863372.12` | 13.7884 | 58.0937 | 78.8248 | 160.0468 | `8.6` (1,673,354, 3.43%); `9.3` (1,655,734, 3.40%); `7.9` (1,644,114, 3.37%) |
| `extra` | `DOUBLE` | 48,722,602 | 0 | 0.00% | 165 | `-17.39` | `133.6` | 0.0000 | 5.0000 | 7.1251 | 10.7595 | `0.0` (27,344,200, 56.12%); `1.0` (7,180,144, 14.74%); `2.5` (6,001,393, 12.32%) |
| `mta_tax` | `DOUBLE` | 48,722,602 | 0 | 0.00% | 79 | `-21.74` | `5243.38` | 0.5000 | 0.5000 | 0.5000 | 0.5000 | `0.5` (47,294,436, 97.07%); `-0.5` (762,328, 1.56%); `0.0` (664,078, 1.36%) |
| `tip_amount` | `DOUBLE` | 48,722,602 | 0 | 0.00% | 8,178 | `-333.33` | `960.94` | 2.0568 | 10.4433 | 17.4103 | 31.8671 | `0.0` (19,142,481, 39.29%); `2.0` (1,966,534, 4.04%); `1.0` (1,463,205, 3.00%) |
| `tolls_amount` | `DOUBLE` | 48,722,602 | 0 | 0.00% | 4,434 | `-148.17` | `916.87` | 0.0000 | 6.9400 | 6.9405 | 21.1906 | `0.0` (45,362,920, 93.10%); `6.94` (2,989,420, 6.14%); `-6.94` (59,353, 0.12%) |
| `improvement_surcharge` | `DOUBLE` | 48,722,602 | 0 | 0.00% | 6 | `-1.0` | `2.5` | 1.0000 | 1.0000 | 1.0000 | 1.0000 | `1.0` (47,098,746, 96.67%); `-1.0` (804,443, 1.65%); `0.0` (795,791, 1.63%) |
| `total_amount` | `DOUBLE` | 48,722,602 | 0 | 0.00% | 45,344 | `-1832.85` | `863380.37` | 21.3183 | 77.3539 | 104.7367 | 191.1181 | `17.7` (294,232, 0.60%); `21.9` (250,433, 0.51%); `19.38` (232,648, 0.48%) |
| `congestion_surcharge` | `DOUBLE` | 48,722,602 | 11,611,894 | 23.83% | 6 | `-2.5` | `2.5` | 2.5000 | 2.5000 | 2.5000 | 2.5000 | `2.5` (33,043,277, 67.82%); `0.0` (3,431,493, 7.04%); `-2.5` (635,915, 1.31%) |
| `Airport_fee` | `DOUBLE` | 48,722,602 | 11,611,894 | 23.83% | 8 | `-1.75` | `6.75` | 0.0000 | 1.7500 | 1.7500 | 2.0984 | `0.0` (33,748,678, 69.27%); `1.75` (3,176,126, 6.52%); `-1.75` (166,785, 0.34%) |
| `cbd_congestion_fee` | `DOUBLE` | 48,722,602 | 0 | 0.00% | 7 | `-0.75` | `1.75` | 0.7500 | 0.7500 | 0.7500 | 0.7500 | `0.75` (34,904,938, 71.64%); `0.0` (13,307,801, 27.31%); `-0.75` (509,663, 1.05%) |

### 2.3 Taxi Zone Lookup CSV (`keep_default_na=False`)

| Column | Type | Rows | Nulls | Null % | Distinct | Min | Max | p50 | p95 | p99 | p99.9 | Top 3 (most frequent) |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| `LocationID` | `object` | 265 | 0 | 0.00% | 265 | `1` | `99` | NULL | NULL | NULL | NULL | `1` (1, 0.38%); `10` (1, 0.38%); `100` (1, 0.38%) |
| `Borough` | `object` | 265 | 0 | 0.00% | 8 | `Bronx` | `Unknown` | NULL | NULL | NULL | NULL | `Manhattan` (69, 26.04%); `Queens` (69, 26.04%); `Brooklyn` (61, 23.02%) |
| `Zone` | `object` | 265 | 0 | 0.00% | 262 | `Allerton/Pelham Gardens` | `Yorkville West` | NULL | NULL | NULL | NULL | `Governor's Island/Ellis Island/Liberty Island` (3, 1.13%); `Corona` (2, 0.75%); `Allerton/Pelham Gardens` (1, 0.38%) |
| `service_zone` | `object` | 265 | 0 | 0.00% | 5 | `Airports` | `Yellow Zone` | NULL | NULL | NULL | NULL | `Boro Zone` (205, 77.36%); `Yellow Zone` (55, 20.75%); `Airports` (2, 0.75%) |

> Note: Loaded with `dtype=str, keep_default_na=False` to preserve literal `'N/A'` / `'Unknown'`; therefore `LocationID` min/max display lexicographically (`'1'`..`'99'`). Integer domain checks confirm 265 unique IDs (`1..265`) and 0 orphan references.

### 2.4 Taxi Zones Boundary Shapefile Attributes

| Column | Type | Rows | Nulls | Null % | Distinct | Min | Max | p50 | p95 | p99 | p99.9 | Top 3 (most frequent) |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| `OBJECTID` | `int32` | 263 | 0 | 0.00% | 263 | `1` | `263` | 132.0000 | 249.9000 | 260.3800 | 262.7380 | `1` (1, 0.38%); `10` (1, 0.38%); `100` (1, 0.38%) |
| `Shape_Leng` | `float64` | 263 | 0 | 0.00% | 263 | `0.014306` | `0.43347` | 0.0843 | 0.1895 | 0.2513 | 0.3960 | `0.0143055167343` (1, 0.38%); `0.0192705048557` (1, 0.38%); `0.0212208330928` (1, 0.38%) |
| `Shape_Area` | `float64` | 263 | 0 | 0.00% | 263 | `6e-06` | `0.004866` | 0.0003 | 0.0012 | 0.0021 | 0.0042 | `0.000101427594033` (1, 0.38%); `0.000102864345211` (1, 0.38%); `0.000104638923425` (1, 0.38%) |
| `zone` | `object` | 263 | 0 | 0.00% | 260 | `Allerton/Pelham Gardens` | `Yorkville West` | NULL | NULL | NULL | NULL | `Governor's Island/Ellis Island/Liberty Island` (3, 1.14%); `Corona` (2, 0.76%); `Allerton/Pelham Gardens` (1, 0.38%) |
| `LocationID` | `int32` | 263 | 0 | 0.00% | 263 | `1` | `263` | 132.0000 | 249.9000 | 260.3800 | 262.7380 | `1` (1, 0.38%); `10` (1, 0.38%); `100` (1, 0.38%) |
| `borough` | `object` | 263 | 0 | 0.00% | 6 | `Bronx` | `Staten Island` | NULL | NULL | NULL | NULL | `Manhattan` (69, 26.24%); `Queens` (69, 26.24%); `Brooklyn` (61, 23.19%) |

## 3. Lookup & Spatial Integrity (`DQ14`)

| Check | Value |
| :--- | :--- |
| Lookup rows | 265 |
| Duplicate `Zone` names | `[{'zone_name': 'Corona', 'count': 2, 'location_ids': [56, 57]}, {'zone_name': "Governor's Island/Ellis Island/Liberty Island", 'count': 3, 'location_ids': [103, 104, 105]}]` |
| Literal `'N/A'` rows preserved (`LocationID`) | 2 (`[264, 265]`) |
| Literal `'Unknown'` rows preserved (`LocationID`) | 1 (`[264]`) |
| Orphan `PULocationID` rows / distinct IDs | 0 / 0 |
| Orphan `DOLocationID` rows / distinct IDs | 0 / 0 |
| Shapefile polygon count / unique IDs | 263 / 263 |
| Source CRS | `EPSG:2263` |
| Invalid polygons (source CRS) | 0 |
| Empty / null geometries | 0 |
| Missing geometry `LocationID`s | `[264, 265]` |
| Unmapped PU rows (264/265) | 249,244 |
| Unmapped DO rows raw / eligible (264/265) | 694,524 / 675,745 |

## 4. `DQ01–DQ16` Anomaly Summary

| Rule | Metric | Value |
| :--- | :--- | ---: |
| `DQ01` | Within-file exact 20-col excess duplicates | 5 (5 groups) |
| `DQ01` | Cross-file-only exact 20-col excess duplicates | 0 |
| `DQ01∩DQ03` | Within-file duplicate rows also outside window | 0 |
| `DQ02` | Within-file 7-col near-duplicate groups / rows (pre-`DQ01` count) | 11 / 22 |
| `DQ03` | Raw out-of-window / after `DQ01` | 59 / 59 |
| `DQ01+DQ03` | Expected `dds.fact_taxi_trip` rows | 89,892,258 |
| `DQ04` | Core error union (`dist<=0` OR `fare<0` OR `total<=0`) | 5,468,851 |
| `DQ05` | `fare<0` / `fare>1000` / `total<0` / `total=0` / `total>1000` | 3,579,644 / 91 / 1,583,065 / 11,863 / 128 |
| `DQ05` | Sum of negative `total_amount` (USD) | -41,828,407.56 |
| `DQ07` | `distance=0` / `<0` / `NULL` | 2,179,263 / 0 / 0 |
| `DQ07` | `dist<=0` revenue-eligible rows / sum (USD) | 1,705,185 / 58,582,366.25 |
| `DQ08` | `distance>100 mi` | 4,483 |
| `DQ08` | Avg distance raw vs. valid (mi) | 5.9879 vs. 3.4684 |
| `DQ09` | `amount_residual_known` > 0.01 USD | 28,848,620 |
| `DQ09` | `amount_residual_strict` > 0.01 USD / NULL rows | 15,497,906 / 15,703,126 |
| `DQ09` | Flex Fare diff ≈ 2.50 USD / share of Flex inconsistent | 11,268,276 (84.40%) |
| `DQ10` | `dropoff<pickup` / `dropoff=pickup` / `dur<60s` / `dur>24h` | 3,810 / 556,004 / 1,033,050 / 582 |
| `DQ10` | `speed>80 mph` / still dropoff-eligible | 8,745 / 8,744 |
| `DQ11` | CC tip eligible (unbounded) / `tip/fare > 2.0` | 60,407,278 / 16,466 |
| `DQ11` | Tip % weighted (cap 2.0) vs trip-mean (cap 2.0) | 21.9816% vs 24.8623% |
| `DQ11` | Tip % weighted (unbounded) vs trip-mean (unbounded) | 22.0286% vs 24.9606% |
| `DQ11` | `RatecodeID=6` tip-eligible count / weighted Tip % | 3 / 64.7200% |
| `DQ12` | `pax=0` / `NULL` / `<0` / `>6` / `1..6` | 661,416 / 15,703,126 / 0 / 430 / 73,527,350 |
| `DQ12` | `pax_1..6` in window vs `valid_trip AND pax_1..6` | 73,527,291 vs 70,460,519 |
| `DQ13` | Flex Fare (`payment_type=0`) / 5-col co-missing | 15,703,126 / 15,703,126 |
| `DQ13` | `RatecodeID=99` / `payment_type=5` / `payment_type IS NULL` / `PU=264` / `DO=264` | 1,271,371 / 7 / 0 / 203,073 / 291,548 |
| `DQ15` | `cbd_congestion_fee` non-null 2024 / 2025 / other years | 21 / 48,722,573 / 8 |
| `DQ15` | First non-null / first `>0` pickup timestamp (across all years in 2025 files) | `2007-12-05T18:45:00` / `2007-12-05T18:45:00` |
| `DQ15` | `2025-01-01..04` rows / positive CBD rows | 364,074 / 401 |

> **Note on `DQ02`:** Near-duplicate detection runs within-file only; if a 7-col group contains both exact (`DQ01`) and near-duplicate rows, the reported row count includes the exact copies prior to `DQ01` removal (on 2024–2025 all 11 groups are distinct pairs = 22 rows).
> **Note on `DQ15`:** `non_null_2024_rows` (21, positive=0) and `non_null_other_years_rows` (8, positive=5) are counted separately; pre-2024 timestamps fall in `DQ03` (out-of-window).

### 4.1 `DQ09` Residual Breakdown by Vendor & Flex Fare

| VendorID | Is Flex Fare | Total Rows | Known Inconsistent | % | Strict Inconsistent | Strict NULL | Median Known Residual |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | `False` | 56,794,440 | 137,069 | 0.24% | 137,069 | 0 | 2.5000 |
| 1 | `False` | 16,858,625 | 15,113,175 | 89.65% | 15,113,175 | 0 | -2.5000 |
| 2 | `True` | 13,232,909 | 11,241,820 | 84.95% | 0 | 13,232,909 | 2.5000 |
| 1 | `True` | 2,444,166 | 2,084,091 | 85.27% | 0 | 2,444,166 | 2.5000 |
| 7 | `False` | 536,131 | 247,662 | 46.19% | 247,662 | 0 | 1.0000 |
| 6 | `True` | 26,051 | 24,803 | 95.21% | 0 | 26,051 | 24.8083 |

### 4.2 `DQ10` Duration Breakdown by Vendor

| VendorID | Total Rows | `duration == 0` | `duration < 0` | Valid Trips |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 70,027,349 | 2,023 | 1,871 | 64,779,266 |
| 1 | 19,302,791 | 17,798 | 762 | 18,818,870 |
| 7 | 536,131 | 536,131 | 0 | 0 |
| 6 | 26,051 | 52 | 1,177 | 23,126 |

### 4.3 `DQ16` Coverage by Year

| Year | Recorded | Valid | Invalid % | Rev Eligible | Rev Coverage % | Pax Eligible | Pax Coverage % | Flex Fare | Flex % |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2024 | 41,169,685 | 39,585,744 | 3.85% | 39,807,089 | 96.69% | 35,511,694 | 89.71% | 4,091,232 | 9.94% |
| 2025 | 48,722,578 | 44,035,518 | 9.62% | 45,078,790 | 92.52% | 34,948,825 | 79.37% | 11,611,894 | 23.83% |

### 4.4 `DQ16` Coverage by Year & Borough (All 5 NYC Boroughs Explicit)

| Year | Borough | Recorded | Valid | Rev Coverage % | Pax Coverage % | Flex % |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 2024 | Manhattan | 36,402,040 | 35,188,265 | 97.01% | 89.76% | 9.93% |
| 2024 | Queens | 3,887,099 | 3,611,869 | 93.70% | 95.50% | 3.90% |
| 2024 | Brooklyn | 600,018 | 551,908 | 97.13% | 53.75% | 45.02% |
| 2024 | Bronx | 126,556 | 113,333 | 97.39% | 59.16% | 38.45% |
| 2024 | Unknown | 122,200 | 112,428 | 96.50% | 94.30% | 1.94% |
| 2024 | N/A | 24,001 | 6,191 | 86.20% | 82.47% | 6.38% |
| 2024 | EWR | 5,940 | 345 | 93.54% | 97.68% | 0.35% |
| 2024 | Staten Island | 1,831 | 1,405 | 90.28% | 43.84% | 46.86% |
| 2025 | Manhattan | 41,820,192 | 38,023,796 | 93.05% | 81.12% | 22.17% |
| 2025 | Queens | 4,643,349 | 4,120,362 | 89.59% | 83.95% | 17.17% |
| 2025 | Brooklyn | 1,767,304 | 1,468,559 | 87.43% | 29.64% | 73.53% |
| 2025 | Bronx | 377,903 | 338,828 | 93.49% | 38.83% | 63.18% |
| 2025 | Unknown | 80,873 | 74,229 | 95.22% | 95.63% | 3.17% |
| 2025 | N/A | 22,170 | 5,709 | 86.23% | 92.96% | 2.16% |
| 2025 | EWR | 6,056 | 410 | 94.20% | 99.27% | 0.30% |
| 2025 | Staten Island | 4,731 | 3,625 | 82.52% | 21.60% | 75.61% |

## 5. Threshold Validation Table (Baseline Hypotheses vs. Empirical Quantiles)

| Metric | Baseline Rule | Min | p50 (approx) | p95 (approx) | p99 (approx) | p99.9 (approx) | Max | Denominator | Outside Rows | % of Denom | % of All | Includes NULLs? |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `trip_duration_sec` | `60..86400 sec` | -3,088,339.0000 | 795.5145 | 2,626.7529 | 4,274.4370 | 11,024.5677 | 892,846.0000 | 89,892,322 | 1,593,446 | 1.7726% | 1.7726% | `No` |
| `trip_distance` | `(0, 100] mi` | 0.0000 | 1.8034 | 13.4094 | 19.8125 | 37.0679 | 398,608.6200 | 89,892,322 | 2,183,746 | 2.4293% | 2.4293% | `No` |
| `avg_speed_mph` | `(0, 80] mph` | 0.0001 | 9.3899 | 24.2458 | 34.4739 | 53.1213 | 5,379,164.6000 | 86,845,938 | 8,745 | 0.0101% | 0.0097% | `No` |
| `fare_amount` | `[0, 1000] USD` | -2,261.2000 | 13.7669 | 61.2543 | 79.6409 | 154.4901 | 863,372.1200 | 89,892,322 | 3,579,735 | 3.9822% | 3.9822% | `No` |
| `total_amount` | `(0, 1000] USD` | -2,265.4500 | 21.1535 | 79.9309 | 104.9530 | 185.9667 | 863,380.3700 | 89,892,322 | 1,595,056 | 1.7744% | 1.7744% | `No` |
| `tip_fare_ratio_cc` | `<= 2.0 (200%)` | 0.0000 | 0.2611 | 0.4132 | 0.5393 | 1.3303 | 133.4639 | 60,407,278 | 16,466 | 0.0273% | 0.0183% | `No` |
| `passenger_count` | `1..6 pax` | 0 | 1.0000 | 3.0000 | 4.6737 | 6.0000 | 9 | 89,892,322 | 16,364,972 | 18.2051% | 18.2051% | `Yes` |

### 5.1 Threshold Confirmation Note (`rule_version = 1`)

- All baseline cutoffs defined in `GEMINI.md` are **empirically confirmed and retained** for `rule_version = 1` (no threshold changes required).
- Key operational findings flagged for Phases 2–4: `VendorID=7` (Helix) has 100% `duration == 0` (`0` valid trips); `CMT` non-Flex and Flex Fare exhibit systematic `DQ09` residuals (`-2.50` / `+2.50` USD median); `RatecodeID=6` has only `3` tip-eligible trips (enforces `n < 100` warning badge); `DQ15` requires per-trip `is_cbd_applicable` because 2025 files contain `2024`, `2007–2009`, and `2025-01-01..04` timestamps.
