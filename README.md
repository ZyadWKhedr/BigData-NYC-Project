# End-to-End Big Data Analytics: NYC Yellow Taxi Trip Records (2024)

**Course:** Big Data Analytics (Fall 2026)  
**Institution:** Faculty of Computers and Data Science, Alexandria University  
**Submission Deadline:** Monday, December 14, 2026

---

## 1. Project Overview

This repository contains the end-to-end distributed data engineering and analytics pipeline for analyzing **41,169,720** NYC Yellow Taxi trip records from 2024 (~660.90 MB compressed Apache Parquet)[cite: 1, 3]. Using **Hadoop HDFS**, **Apache Spark (PySpark DataFrames, Spark SQL, MLlib / Structured Streaming)**, and **Hadoop MapReduce (Python Streaming)**, the project investigates urban mobility demand, spatial corridors, fare and tipping behavior, airport vs. intra-city economics, and traffic congestion bottlenecks[cite: 1, 2].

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
│   └── benchmark_methodology.md            # Pandas vs PySpark RDD fairness protocol
├── mapreduce/                              # Hadoop Streaming job (mapper / combiner / reducer)
├── benchmarks/
│   ├── common.py                           # Shared workload, cleaning rules, timing helpers
│   ├── rdd_ops.py                          # Pandas-free worker functions for the RDD job
│   ├── task_pandas.py                      # Pandas implementation of the benchmark task
│   ├── task_rdd.py                         # PySpark RDD implementation of the same task
│   ├── run_benchmarks.py                   # Orchestrator (warm-up, repeats, validation)
│   ├── make_charts.py                      # Report charts from benchmarks.csv
│   └── results/                            # Timings, validation, aggregate outputs, charts
├── env/
│   └── setup_env.ps1                       # Reproducible Windows/D: environment setup
├── logs/                                   # HDFS / MapReduce / benchmark verification logs
├── notebooks/
│   ├── 01_dataset_verification.ipynb       # Parquet metadata verification (12 files, 41.17M rows)
│   ├── 02_dataset_exploration.ipynb        # Initial schema, missing value & anomaly profiling
│   ├── 03_data_cleaning_preprocessing.ipynb # Phase 2 cleaning & feature engineering
│   ├── 04_exploratory_data_analysis.ipynb  # PySpark / Spark SQL EDA
│   └── 05_pandas_vs_pyspark_rdd_performance.ipynb # Phase 3 benchmark (executed)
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
# one-time setup (installs the venv, winutils and the 12 parquet files on D:)
powershell -ExecutionPolicy Bypass -File .\env\setup_env.ps1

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

> Person 4's wall times were measured on Ubuntu/Hadoop 3.4.3 (8 cores) and
> exclude the Parquet→CSV preparation, so the three-way table is a reference
> comparison rather than a controlled experiment on identical hardware.
