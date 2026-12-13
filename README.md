# End-to-End Big Data Analytics: NYC Yellow Taxi Trip Records (2024)

**Course:** Big Data Analytics (Fall 2026)  
**Institution:** Faculty of Computers and Data Science, Alexandria University  
**Submission Deadline:** Monday, December 14, 2026

---

## 1. Project Overview

This repository contains the end-to-end distributed data engineering and analytics pipeline for analyzing **41,169,720** NYC Yellow Taxi trip records from 2024 (~660.90 MB compressed Apache Parquet). Using **Hadoop HDFS**, **Apache Spark (PySpark DataFrames, Spark SQL, MLlib)**, and **Hadoop MapReduce (Python Streaming)**, the project investigates urban mobility demand, spatial corridors, fare and tipping behavior, airport vs. intra-city economics, and traffic congestion bottlenecks.

---

## 2. Repository Structure

```text
BigDataProject/
├── data/                                   # Local Parquet files (ignored in Git; uploaded to HDFS)
├── documentation/
│   ├── problem_definition.md               # Real-world problem statement & significance
│   ├── analytical_questions.md             # 5 core analytical questions & target attributes
│   ├── dataset_profile.md                  # Dataset metadata, monthly breakdown & 19-column schema
│   ├── five_Vs_of_NYC_yellow_taxi_dataset.md # Big Data Five Vs analysis
│   ├── hdfs_structure.md                   # HDFS directory hierarchy, block layout & fsck report
│   ├── preprocessing_decisions.md          # Phase 2 cleaning decisions
│   ├── mapreduce_analysis.md               # Hadoop MapReduce task, design & benchmarks
│   ├── mllib_analysis.md                   # Phase 4 MLlib regression & evaluation (Person 7)
│   └── benchmark_methodology.md            # Pandas vs PySpark RDD fairness protocol
├── mapreduce/                              # Hadoop Streaming job (mapper / combiner / reducer / charts)
├── eda_outputs/                            # Person 3 EDA visualizations (q1..q5.png)
├── ml_outputs/                             # Person 7 MLlib metrics & charts
├── benchmarks/
│   ├── common.py                           # Shared workload, cleaning rules, timing helpers
│   ├── rdd_ops.py                          # Pandas-free worker functions for the RDD job
│   ├── task_pandas.py                      # Pandas implementation of the benchmark task
│   ├── task_rdd.py                         # PySpark RDD implementation of the same task
│   ├── run_benchmarks.py                   # Orchestrator (warm-up, repeats, validation)
│   ├── make_charts.py                      # Report charts from benchmarks.csv
│   └── results/                            # Timings, validation, aggregate outputs, charts
├── logs/                                   # HDFS / MapReduce / benchmark verification logs
├── notebooks/
│   ├── 01_dataset_verification.ipynb       # Parquet metadata verification (12 files, 41.17M rows)
│   ├── 02_dataset_exploration.ipynb        # Initial schema, missing value & anomaly profiling
│   ├── 03_data_cleaning_preprocessing.ipynb # Phase 2 cleaning & feature engineering
│   ├── 04_exploratory_data_analysis.ipynb  # PySpark / Spark SQL EDA (executed)
│   ├── 05_pandas_vs_pyspark_rdd_performance.ipynb # Phase 3 benchmark (executed)
│   ├── 06_pyspark_dataframe_vs_rdd_performance.ipynb # Phase 3 DataFrame & 4-way evaluation
│   └── 07_mllib_advanced_analytics.ipynb   # Phase 4 PySpark MLlib fare prediction (executed)
├── requirements.txt                        # Python dependencies for the benchmark
├── .gitignore
└── README.md
```

---

## 3. Performance Evaluation — Pandas vs PySpark RDDs

Phase 3 of the project requires the same analytical task to be implemented with
different technologies and compared on correctness and execution time.

**Task:** per `(pickup_hour, PULocationID)` compute trip count, mean distance,
mean duration, mean speed, total revenue and mean tip percentage after applying
one shared cleaning specification.

**Input sizes:** 1, 3, 6 and 12 cumulative months of 2024
(≈3.0M → 41.2M rows, same parquet files for both engines).

**Protocol:** one discarded warm-up + three measured runs per engine and size,
median reported, Spark in `local[6]`, output equivalence checked with
`numpy.isclose(rtol=1e-6, atol=1e-6)`. Full details in
[`documentation/benchmark_methodology.md`](documentation/benchmark_methodology.md).

```powershell
# one-time setup (venv, dependencies, winutils, 12 parquet files)
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# run the benchmark and build the report charts
.\.venv\Scripts\python.exe -m benchmarks.run_benchmarks --months 1,3,6,12 --repeats 3
.\.venv\Scripts\python.exe -m benchmarks.make_charts
```

Results are written to `benchmarks/results/`:

| File | Contents |
| :--- | :--- |
| `benchmarks.csv` | one row per measured run (all phases) |
| `summary_median.csv` | median / min / max per engine and input size |
| `validation.json` | key-set and value-equality evidence |
| `config.json` | hardware, library versions and Spark configuration |
| `outputs/` | aggregate tables produced by each engine |
| `charts/` | runtime, grouped-bar, phase-breakdown and speed-up figures |

### Results (median of 3 measured runs, 1 discarded warm-up)

| Input | Rows | Pandas | PySpark RDD | Ratio | Pandas peak RAM | RDD peak RAM |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 month | 2,964,624 | **1.44 s** | 21.38 s | 14.9× | 1.1 GB | 2.7 GB |
| 3 months | 9,554,778 | **4.28 s** | 42.41 s | 9.9× | 4.1 GB | 8.1 GB |
| 6 months | 20,332,093 | **8.74 s** | 91.42 s | 10.5× | 7.2 GB | 7.6 GB |
| 12 months | 41,169,720 | **26.85 s** | 164.55 s | 6.1× | 14.1 GB | 10.4 GB |

* **Correctness:** identical key sets at every size (5,100 → 6,083 `(hour, zone)` pairs) with maximum absolute differences of ~1e-12 on averages and ~2.6e-6 on revenue totals — floating-point summation order only.
* **Throughput at 41.2M rows:** Pandas ≈ 1.53M rows/s vs RDD ≈ 250k rows/s.
* **Scaling:** 13.9× more rows costs Pandas 18.7× more time but only 7.7× for the RDD job, because Spark's ~21 s fixed overhead is amortised.
* **Where the time goes:** Pandas spends most of its time in the vectorised cleaning step; the RDD job pays per-record Python conversion, serialisation and shuffle cost.

Full analysis, live re-run and figures: [`notebooks/05_pandas_vs_pyspark_rdd_performance.ipynb`](notebooks/05_pandas_vs_pyspark_rdd_performance.ipynb).

### Unified task with Hadoop MapReduce (Person 4 hand-off)

Person 4's `mapreduce/` job aggregates by `PULocationID` only. To make the
cross-engine comparison valid, the same task is also implemented in Pandas and
PySpark RDDs:

```powershell
.\.venv\Scripts\python.exe -m benchmarks.run_zone_benchmark --months 1,3,6,12 --repeats 3
.\.venv\Scripts\python.exe -m benchmarks.make_zone_chart
```

Outputs: `benchmarks/results/three_way_comparison.csv`,
`benchmarks/results/zone_validation.json` and
`benchmarks/results/charts/zone_three_way.png`.

| Input | Rows | Pandas | PySpark RDD | Hadoop MapReduce |
| :--- | ---: | ---: | ---: | ---: |
| 1 month | 2,964,624 | **0.80 s** | 24.05 s | 30.39 s |
| 3 months | 9,554,778 | **2.19 s** | 50.72 s | 42.63 s |
| 6 months | 20,332,093 | **4.45 s** | 91.48 s | 60.82 s |
| 12 months | 41,169,720 | **8.90 s** | 155.15 s | 84.48 s |

All zone sets match Person 4's reducer output exactly. The only difference is
**2 trips** at the full year (zones 141 and 162, $45.06 combined): Person 4's
preparation removes exact duplicate rows after filtering, while this pipeline
does not deduplicate. The difference is recorded in `zone_validation.json`.

# PySpark DataFrame vs PySpark RDD Performance

Notebook: `notebooks/06_pyspark_dataframe_vs_rdd_performance.ipynb`

This benchmark runs the same aggregation with the Spark DataFrame API and the RDD API on the NYC Yellow Taxi 2024 data, then compares correctness, execution time and memory use. It extends the Pandas vs RDD comparison in notebook 05.

## Task

For each `(pickup_hour, PULocationID)` pair, compute:

- number of trips
- average distance, duration and speed
- total revenue
- average tip percentage (trips with `fare_amount > 0` only)

Both APIs apply the cleaning rules defined for notebook 05:

- pickup and dropoff times are not null, and pickup is in 2024
- `trip_distance > 0`
- duration between 60 seconds and 6 hours
- `fare_amount >= 0`, `total_amount > 0`, `tip_amount >= 0`
- speed at most 80 mph

## Implementations

| Step | DataFrame | RDD |
| :--- | :--- | :--- |
| Read | `spark.read.parquet` | `spark.read.parquet(...).rdd` |
| Clean and derive | `filter`, `withColumn` | `flatMap` |
| Aggregate | `groupBy().agg()` | `reduceByKey` |

The DataFrame code is inside the notebook. The RDD code is `benchmarks/task_rdd.py` and `benchmarks/rdd_ops.py`.

## Requirements

- Python 3.11 and Java 17 (the versions used for notebook 05)
- the packages in `requirements.txt`
- on Windows, `winutils.exe` and `hadoop.dll` in `D:\hadoop\bin`
- the files `data/yellow_tripdata_2024-01.parquet` to `-12.parquet`

The project's Spark settings use a 14 GB driver memory limit and `D:/temp/spark` for temporary files. Change them in `build_spark` in `benchmarks/task_rdd.py` if your machine differs.

## How to run

From the repository root, in PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Open the notebook, select the `.venv` kernel and choose **Run All**. For a quick trial, set `SIZES = [1]` in section 1. A trial run overwrites the result files, so finish with the full `[1, 3, 6, 12]` run.

## Method

- Input sizes: 1, 3, 6 and 12 cumulative months
- One discarded warm-up and three measured runs for each API and size; the median is reported
- Spark `local[6]` with 6 partitions
- A new JVM for each API and size
- Session startup and the standalone parquet scan are recorded but left out of the total time
- Results must match within `rtol=1e-6` and `atol=1e-6`

## Outputs

Written to `benchmarks/results/`:

| File | Contents |
| :--- | :--- |
| `df_vs_rdd_benchmarks.csv` | one row for each measured run |
| `outputs/dataframe_<N>m.csv` | DataFrame aggregate tables |
| `charts/df_vs_rdd_*.png` | time, grouped bar, phase and speedup charts |

The correctness table and interpretation appear in the notebook.

## Results

Median execution times across 1 warm-up + 3 measured runs (`benchmarks/results/df_vs_rdd_benchmarks.csv`):

| Input | DataFrame (s) | RDD (s) | Speedup |
| :--- | ---: | ---: | ---: |
| 1 month | **2.05** | 21.38 | 10.4× |
| 3 months | **4.96** | 42.41 | 8.6× |
| 6 months | **9.33** | 91.42 | 9.8× |
| 12 months | **21.99** | 164.55 | 7.5× |

Four-way comparison on the unified `PULocationID` zone task (`benchmarks/results/four_way_comparison.csv`):

| Input | Rows | Pandas (s) | PySpark DataFrame (s) | Hadoop MapReduce (s) | PySpark RDD (s) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 1 month | 2,964,624 | **0.80** | 1.54 | 30.39 | 24.05 |
| 3 months | 9,554,778 | **2.19** | 3.44 | 42.63 | 50.72 |
| 6 months | 20,332,093 | **4.45** | 7.01 | 60.82 | 91.48 |
| 12 months | 41,169,720 | **8.90** | 32.09 | 84.48 | 155.15 |

## Limitations

- Spark runs in local mode, so this does not measure cluster or network performance.
- Spark may filter DataFrame rows before repartitioning, while the RDD job repartitions all raw rows first. This optimisation is part of the measured difference.
- Do not compare memory figures directly with notebook 05, which did not start a new JVM for each measurement.
> Person 4's wall times were measured on Ubuntu/Hadoop 3.4.3 (8 cores) and
> exclude the Parquet→CSV preparation, so the three-way table is a reference
> comparison rather than a controlled experiment on identical hardware.
