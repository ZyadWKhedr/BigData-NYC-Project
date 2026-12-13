# HDFS Storage Structure & Ingestion Documentation

## 1. HDFS Directory Hierarchy

The raw 2024 NYC Yellow Taxi dataset is organized in HDFS under a dedicated project namespace separating raw ingested partitions, cleaned datasets, and downstream analytical outputs:

```text
/user/bigdata/nyc_taxi/
├── raw/
│   └── 2024/
│       ├── yellow_tripdata_2024-01.parquet   (47.65 MB | 49,961,641 bytes | 2,964,624 records)
│       ├── yellow_tripdata_2024-02.parquet   (48.02 MB | 50,349,284 bytes | 3,007,526 records)
│       ├── yellow_tripdata_2024-03.parquet   (57.30 MB | 60,078,280 bytes | 3,582,628 records)
│       ├── yellow_tripdata_2024-04.parquet   (56.39 MB | 59,133,625 bytes | 3,514,289 records)
│       ├── yellow_tripdata_2024-05.parquet   (59.66 MB | 62,553,128 bytes | 3,723,833 records)
│       ├── yellow_tripdata_2024-06.parquet   (57.09 MB | 59,859,922 bytes | 3,539,193 records)
│       ├── yellow_tripdata_2024-07.parquet   (49.88 MB | 52,299,432 bytes | 3,076,903 records)
│       ├── yellow_tripdata_2024-08.parquet   (48.70 MB | 51,067,350 bytes | 2,979,183 records)
│       ├── yellow_tripdata_2024-09.parquet   (58.34 MB | 61,170,186 bytes | 3,633,030 records)
│       ├── yellow_tripdata_2024-10.parquet   (61.37 MB | 64,346,071 bytes | 3,833,771 records)
│       ├── yellow_tripdata_2024-11.parquet   (57.85 MB | 60,658,709 bytes | 3,646,369 records)
│       └── yellow_tripdata_2024-12.parquet   (58.67 MB | 61,524,085 bytes | 3,668,371 records)
├── processed/                                # Cleaned & feature-engineered Parquet partitions (Phase 2)
│   └── csv/                                  # Clean 5-column CSV splits for Hadoop Streaming (trips_1m..12m.csv)
└── results/                                  # MapReduce, PySpark & MLlib evaluation outputs (Phases 3–4)
    └── mapreduce/                            # Out_1m..12m reducer outputs (part-00000, _SUCCESS)
```

---

## 2. HDFS Block Layout & `fsck` Verification Summary

Verified against the pseudo-distributed Hadoop cluster (`replication = 1`, `128 MB` HDFS block size) in [`logs/hdfs_mapreduce_data_verification.log`](../logs/hdfs_mapreduce_data_verification.log):

* **Raw Parquet (`/user/bigdata/nyc_taxi/raw/2024/`):** 12 monthly Snappy-compressed Parquet files totaling **660.9 MB** (`693,001,713` bytes, `41,169,720` records). Each monthly file is 47.6–61.4 MB (fits within 1 HDFS block of 128 MB).
* **Processed MapReduce CSVs (`/user/bigdata/nyc_taxi/processed/csv/`):** 4 cumulative splits totaling **1.6 GB** (`1,675,320,895` bytes across **14 validated HDFS blocks**):
  * `trips_1m.csv`: 64.0 MB (`67,083,872` bytes) — **1 block**
  * `trips_3m.csv`: 205.6 MB (`215,624,695` bytes) — **2 blocks**
  * `trips_6m.csv`: 439.8 MB (`461,130,937` bytes) — **4 blocks**
  * `trips_12m.csv`: 888.3 MB (`931,481,391` bytes) — **7 blocks**
* **HDFS Health Check (`hdfs fsck`):** `Status: HEALTHY` — **14 / 14** blocks validated, **0** corrupt blocks, **0** missing blocks, **0** under-replicated blocks.
* **MapReduce Outputs (`/user/bigdata/nyc_taxi/results/mapreduce/`):** All 5 runs (`out_1m_no_combiner`, `out_1m_with_combiner`, `out_3m_with_combiner`, `out_6m_with_combiner`, `out_12m_with_combiner`) confirmed present with `_SUCCESS` markers in [`logs/hdfs_mapreduce_results_listing.log`](../logs/hdfs_mapreduce_results_listing.log).