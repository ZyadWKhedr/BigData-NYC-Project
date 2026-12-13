# Data Cleaning & Preprocessing Decisions (Person 2)

**Notebook:** [`notebooks/03_data_cleaning_preprocessing.ipynb`](../notebooks/03_data_cleaning_preprocessing.ipynb)  
**Engine:** Apache Spark (`PySpark 3.5.5` DataFrames)

---

## 1. Raw Input Profile
* **Source:** 12 monthly Snappy-compressed Parquet files (`yellow_tripdata_2024-01.parquet` through `2024-12.parquet`)
* **Original Records:** `41,169,720`
* **Original Columns:** `19`

---

## 2. Missing Values Strategy
* **Method:** Checked every column for both `NULL` and floating-point `NaN` in a single distributed `agg()` pass.
* **Findings:** Five columns (`passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, `Airport_fee`) have `4,091,232` missing values (**9.9375%**), while all 14 core temporal, location, distance, and fare columns have **0** missing values (**0.0000%**).
* **Decision:** Preserve missing values as `NULL` rather than imputing synthetic passenger counts, rate codes, or fees, avoiding artificial bias in downstream aggregations and ML features.

---

## 3. Exact Duplicate Removal
* **Method:** `df.dropDuplicates()` across all 19 schema columns.
* **Result:** Removed **`4`** exact row-level duplicates (`41,169,720` → `41,169,716`).

---

## 4. Invalid Records Filtering
Records violating temporal, physical, spatial, or financial validity constraints were filtered out:
* `tpep_pickup_datetime` and `tpep_dropoff_datetime` are non-null, and `year(tpep_pickup_datetime) == 2024`
* `0 < trip_duration_seconds <= 86,400` (1 second to 24 hours)
* `0 < trip_distance <= 100` miles
* `fare_amount >= 0` and `total_amount >= 0`
* `1 <= PULocationID <= 265` and `1 <= DOLocationID <= 265`
* **Result:** Removed **`1,458,028`** invalid records, leaving **`39,711,688`** clean records (**96.46% retention**).

---

## 5. Categorical Inconsistency Handling & Normalization
* `passenger_count`: accepted range `1` to `6`; out-of-range values set to `NULL`.
* `RatecodeID`: restricted to documented TLC codes `{1, 2, 3, 4, 5, 6, 99}`; undocumented values set to `NULL`.
* `payment_type`: accepted codes `1` to `6`; invalid codes set to `NULL`.
* `store_and_fwd_flag`: trimmed, uppercased (`F.upper(F.trim(...))`), and restricted to `{"Y", "N"}`.

---

## 6. Outlier Detection & Flagging (IQR Method)
* **Method:** Computed approximate 25th and 75th percentiles via `approxQuantile(..., [0.25, 0.75], 0.01)` and `1.5 × IQR` fences:
  * `trip_distance`: Q1 = `1.06`, Q3 = `3.38`, IQR = `2.32`, Upper Fence = `6.86 mi` (`5,173,220` flagged via `trip_distance_outlier`)
  * `fare_amount`: Q1 = `$9.30`, Q3 = `$22.60`, IQR = `$13.30`, Upper Fence = `$42.55` (`3,683,506` flagged via `fare_amount_outlier`)
  * `total_amount`: Q1 = `$16.00`, Q3 = `$30.60`, IQR = `$14.60`, Upper Fence = `$52.50` (`4,332,604` flagged via `total_amount_outlier`)
* **Decision:** Retained flagged records in the cleaned dataset and added boolean `*_outlier` columns, because legitimate JFK/Newark/LaGuardia airport and long-haul trips naturally exceed standard urban IQR fences.

---

## 7. Feature Engineering
Added `12` derived columns (`19` → **`31` total columns**):
* `trip_duration_seconds` (`long`)
* `trip_distance_outlier`, `fare_amount_outlier`, `total_amount_outlier` (`boolean`)
* `pickup_hour`, `pickup_day`, `pickup_month`, `pickup_day_of_week` (`integer`), `pickup_date` (`date`), `is_weekend` (`boolean`)
* `average_speed_mph` (`double`)
* `tip_percentage` (`double`, computed when `fare_amount > 0`)

---

## 8. Final Cleaning Summary
| Metric | Value |
| :--- | ---: |
| Original Records | `41,169,720` |
| Exact Duplicates Removed | `4` |
| Invalid Records Removed | `1,458,028` |
| **Final Clean Records** | **`39,711,688`** |
| **Retention Rate** | **`96.46%`** |
| Final Schema Columns | `31` |
