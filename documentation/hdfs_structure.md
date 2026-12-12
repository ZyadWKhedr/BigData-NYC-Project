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
└── results/                                  # MapReduce, PySpark & MLlib evaluation outputs (Phases 3–4)