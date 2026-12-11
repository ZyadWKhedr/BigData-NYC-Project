# Dataset Profile: NYC Yellow Taxi Trip Records (2024)

## 1. Dataset Overview & Source
* **Official Dataset Name:** NYC TLC Trip Record Data – Yellow Taxi Trip Records (2024)
* **Publisher:** New York City Taxi and Limousine Commission (TLC)
* **Repository URL:** `https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page`
* **Storage Format:** Apache Parquet (Snappy-compressed columnar files)
* **Temporal Coverage:** January 1, 2024 – December 31, 2024 (12 monthly partitions)
* **Total Records:** 41,169,720 trips
* **Total Size:** 660.90 MB (693,001,713 bytes / ~0.65 GB)
* **Number of Columns:** 19
* **Project Threshold Compliance:** Exceeds both recommended minimums of 500,000 records and 200 MB.

---

## 2. Monthly File Breakdown

| Month | File Name | Record Count | File Size (MB) | Exact Size (Bytes) | Columns |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **01** | `yellow_tripdata_2024-01.parquet` | 2,964,624 | 47.65 | 49,961,641 | 19 |
| **02** | `yellow_tripdata_2024-02.parquet` | 3,007,526 | 48.02 | 50,349,284 | 19 |
| **03** | `yellow_tripdata_2024-03.parquet` | 3,582,628 | 57.30 | 60,078,280 | 19 |
| **04** | `yellow_tripdata_2024-04.parquet` | 3,514,289 | 56.39 | 59,133,625 | 19 |
| **05** | `yellow_tripdata_2024-05.parquet` | 3,723,833 | 59.66 | 62,553,128 | 19 |
| **06** | `yellow_tripdata_2024-06.parquet` | 3,539,193 | 57.09 | 59,859,922 | 19 |
| **07** | `yellow_tripdata_2024-07.parquet` | 3,076,903 | 49.88 | 52,299,432 | 19 |
| **08** | `yellow_tripdata_2024-08.parquet` | 2,979,183 | 48.70 | 51,067,350 | 19 |
| **09** | `yellow_tripdata_2024-09.parquet` | 3,633,030 | 58.34 | 61,170,186 | 19 |
| **10** | `yellow_tripdata_2024-10.parquet` | 3,833,771 | 61.37 | 64,346,071 | 19 |
| **11** | `yellow_tripdata_2024-11.parquet` | 3,646,369 | 57.85 | 60,658,709 | 19 |
| **12** | `yellow_tripdata_2024-12.parquet` | 3,668,371 | 58.67 | 61,524,085 | 19 |
| **Total** | **12 Monthly Parquet Files** | **41,169,720** | **660.90** | **693,001,713** | **19** |

---

## 3. Data Schema & Attribute Dictionary

| # | Column Name | Parquet Data Type | Description & Domain Values |
| :--- | :--- | :--- | :--- |
| 1 | `VendorID` | `int32` | TPEP provider code (`1` = Creative Mobile Technologies, `2` = VeriFone Inc., `6` = Myle Technologies) |
| 2 | `tpep_pickup_datetime` | `timestamp[us]` | Date and time when the taximeter was engaged |
| 3 | `tpep_dropoff_datetime` | `timestamp[us]` | Date and time when the taximeter was disengaged |
| 4 | `passenger_count` | `int64` / `float64` | Number of passengers in the vehicle (driver-entered value) |
| 5 | `trip_distance` | `double` | Elapsed trip distance in miles reported by the taximeter |
| 6 | `RatecodeID` | `int64` / `float64` | Final rate code (`1` = Standard rate, `2` = JFK, `3` = Newark, `4` = Nassau/Westchester, `5` = Negotiated fare, `6` = Group ride, `99` = Unknown) |
| 7 | `store_and_fwd_flag` | `large_string` | Indicates whether trip record was held in vehicle memory before sending (`Y` = store and forward, `N` = not a store and forward trip) |
| 8 | `PULocationID` | `int32` | TLC Taxi Zone ID where the taximeter was engaged (1–265) |
| 9 | `DOLocationID` | `int32` | TLC Taxi Zone ID where the taximeter was disengaged (1–265) |
| 10 | `payment_type` | `int64` | Numeric code signifying how the passenger paid (`1` = Credit card, `2` = Cash, `3` = No charge, `4` = Dispute, `5` = Unknown, `6` = Voided trip) |
| 11 | `fare_amount` | `double` | Time-and-distance fare calculated by the meter (USD) |
| 12 | `extra` | `double` | Miscellaneous extras and surcharges (rush hour and overnight charges) |
| 13 | `mta_tax` | `double` | $0.50 MTA tax automatically triggered based on the metered rate |
| 14 | `tip_amount` | `double` | Tip amount (automatically populated for credit card tips; cash tips are not included) |
| 15 | `tolls_amount` | `double` | Total amount of all tolls paid in trip (USD) |
| 16 | `improvement_surcharge` | `double` | $1.00 improvement surcharge assessed at flag drop |
| 17 | `total_amount` | `double` | Total amount charged to passengers (does not include cash tips) |
| 18 | `congestion_surcharge` | `double` | Total amount collected for NYS congestion surcharge ($2.50 for yellow taxis) |
| 19 | `Airport_fee` | `double` | $1.75 fee for pickups only at LaGuardia and John F. Kennedy Airports |

---

## 4. Initial Data Quality Observations (January 2024 Sample)
Preliminary profiling of `yellow_tripdata_2024-01.parquet` (2,964,624 records) identified key anomalies that must be addressed during Phase 2 PySpark preprocessing:
* **Missing Values:** Exactly 140,162 records (4.73%) have null entries across five columns (`passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, and `Airport_fee`), whereas core temporal, spatial, and base fare columns are 100% populated.
* **Out-of-Range Timestamps:** Pickup timestamps span from `2002-12-31 22:59:39` to `2024-02-01 00:01:15`, indicating corrupted meter clocks or boundary spillover outside January 2024.
* **Negative & Extreme Financial Values:** `fare_amount` ranges from `-$899.00` to `$5,000.00` (mean: `$18.18`, median: `$12.80`), reflecting refunded/disputed transactions and extreme outliers.
* **Distance & Passenger Anomalies:** `trip_distance` includes zero-mile trips (`min = 0.0`) as well as erroneous GPS spikes (`max = 312,722.3` miles; median = `1.68` miles), and `passenger_count` includes `0` values.
* **Exact Duplicates:** `0` exact row-level duplicates were detected in the January 2024 partition.
```[cite: 1, 3, 4]