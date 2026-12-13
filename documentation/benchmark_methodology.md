# Benchmark Methodology — Pandas vs PySpark RDDs

Phase 3 of the project requires the *same* analytical workload to be
implemented with different technologies, executed on equivalent datasets, and
compared on **correctness** and **execution time**. This document records the
protocol used for the Pandas vs PySpark RDD comparison.

## 1. Objective

Quantify how a single-node, in-memory Pandas pipeline compares with a
distributed PySpark RDD pipeline for an identical group-by aggregation over the
NYC Yellow Taxi 2024 dataset, and how that relationship changes as the input
grows from 1 to 12 monthly partitions (≈3.0M → 41.2M rows).

## 2. Dataset and input sizes

| Input | Files | Rows |
| :--- | :--- | ---: |
| 1 month | `2024-01` | 2,964,624 |
| 3 months | `2024-01 … 03` | 9,554,778 |
| 6 months | `2024-01 … 06` | 20,332,093 |
| 12 months | `2024-01 … 12` | 41,169,720 |

Sizes are **cumulative prefixes** so every larger run contains every row of the
smaller runs. The same physical parquet files are read by both engines.

## 3. Analytical task (identical in both engines)

Clean the trips, derive three features, then aggregate:

| Output | Definition |
| :--- | :--- |
| `trips` | number of cleaned trips |
| `avg_distance` | mean `trip_distance` (miles) |
| `avg_duration_min` | mean trip duration (minutes) |
| `avg_speed_mph` | mean speed = distance / duration |
| `total_revenue` | sum of `total_amount` (USD) |
| `avg_tip_pct` | mean of `tip_amount / fare_amount × 100` (fare > 0 only) |

Grouping keys: `pickup_hour` (0–23) and `PULocationID`.

### Cleaning rules (applied before aggregation)

* pickup and dropoff timestamps are not null;
* pickup timestamp inside 2024;
* `trip_distance > 0`;
* `60 s ≤ duration ≤ 6 h`;
* `fare_amount ≥ 0`, `total_amount > 0`, `tip_amount ≥ 0`;
* `speed ≤ 80 mph` (removes GPS/meter outliers).

### Implementation mapping

| Step | Pandas | PySpark RDD |
| :--- | :--- | :--- |
| Read | `pd.read_parquet(columns=…)` (pyarrow) | `spark.read.parquet(…).select(…).rdd` |
| Clean + derive | vectorised boolean mask | `flatMap(_emit)` |
| Group + aggregate | `groupby().agg(sum, size)` | `reduceByKey(_add, numPartitions=6)` |
| Averages | `sum / count` | `sum / count` in `map(_finalize)` |
| Order | `sort_values` | `sort_values` after `collect` |

Both engines accumulate **sums and counts** and only then divide, so the
floating-point operations are equivalent rather than merely similar.

## 4. Measurement protocol

* **Warm-up:** one discarded run per engine and input size.
* **Measured runs:** 3 repetitions; the report uses the median (min/max kept).
* **Timing:** `time.perf_counter()` wall-clock time.
* **Pandas phases:** parquet read, cleaning/feature derivation, group-by.
* **Spark phases:** session startup (recorded separately), lazy plan build,
  and the single `collect()` job (Spark evaluates lazily, so the read, clean
  and aggregate stages all execute inside that job).
* **Input scan:** a separate `count()` job measures pure parquet scan cost and
  is reported for context, not added to the pipeline time.
* **Memory:** a background sampler records the peak RSS of the Python process
  and all child processes (JVM + Python workers for Spark).
* **Spark configuration:** `local[6]` (physical cores), 14 GB driver memory,
  6 shuffle partitions (`spark.default.parallelism=6`),
  `spark.python.worker.reuse=true`, `spark.python.use.daemon=false`
  (the PySpark daemon cannot import on Windows), UI disabled.
* **Isolation:** each run re-reads the parquet files from disk; nothing is
  cached with `persist()`/`cache()` in either engine.
* **Shutdown:** `spark.stop()` is always called in a `finally` block.

## 5. Correctness validation

Before a size is accepted, the two aggregate tables are outer-joined on
`(hour, PULocationID)` and compared column by column with
`numpy.isclose(rtol=1e-6, atol=1e-6, equal_nan=True)`. The benchmark fails if
the key sets differ or any value exceeds the tolerance. Results are stored in
`benchmarks/results/validation.json`.

## 6. Reproducing the benchmark

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m benchmarks.run_benchmarks --months 1,3,6,12 --repeats 3
.\.venv\Scripts\python.exe -m benchmarks.make_charts
```

Outputs:

```
benchmarks/results/benchmarks.csv      # one row per measured run
benchmarks/results/summary_median.csv  # median per engine and size
benchmarks/results/validation.json     # correctness evidence
benchmarks/results/config.json         # hardware, versions, Spark config
benchmarks/results/outputs/*.csv       # aggregate tables per engine and size
benchmarks/results/charts/*.png        # report figures
```

### Windows environment notes

* `winutils.exe` and `hadoop.dll` (Hadoop 3.3.6) live in `D:\hadoop\bin` and
  `HADOOP_HOME` points there; Windows Spark cannot write to disk without them.
* Java 17 (`JAVA_HOME`), Spark 3.5.10, Python 3.11.
* `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` must point at the virtualenv
  interpreter; otherwise Windows resolves `python3` to the Microsoft Store
  stub and Python workers never connect back.
* `spark.python.use_daemon=false`: the PySpark daemon imports `signal.SIGHUP`,
  which does not exist on Windows.
* The pip cache, Spark temp directories and the virtualenv are all on `D:`
  because the `C:` drive on the benchmark machine is nearly full.

## 7. Limitations

* Local-mode Spark on a single laptop is **not** a cluster; the comparison
  measures engine overhead and parallelism on one machine, not network or
  multi-node shuffle cost.
* Pandas is single-threaded while Spark uses 6 executor threads, so this is a
  technology comparison, not a like-for-like CPU-budget comparison.
* Spark has a fixed JVM/gateway startup cost that becomes negligible only for
  large inputs; it is reported separately.
* OS page cache can make repeated parquet reads faster over time; runs are
  interleaved (Pandas then Spark per size) and medians are used to reduce the
  effect.
* The 80 mph filter and the 2024 pickup-year filter intentionally drop
  malformed records; both engines apply exactly the same rules.

## 8. Unified zone task (Person 4 hand-off)

Person 4's Hadoop MapReduce job aggregates by `PULocationID` only
(`trip_count`, `total_revenue`, `avg_fare`, `avg_distance`, `avg_tip`). To make
the cross-engine comparison valid, the same task is implemented in
`benchmarks/task_pandas_zone.py` and `benchmarks/task_rdd_zone.py`, with the
worker functions in `benchmarks/zone_ops.py`, and executed by
`benchmarks/run_zone_benchmark.py`.

The cleaning rules are exactly those of `mapreduce/prepare_csv_data.py`:

* pickup/drop-off not null and pickup year 2024;
* `0 < duration <= 86,400 s`;
* `0 < trip_distance <= 100`;
* `fare_amount >= 0`, `total_amount >= 0`, `tip_amount` not null;
* `PULocationID` and `DOLocationID` in `[1, 265]`.

The runner applies the same protocol as the hourly benchmark (1 warm-up +
3 measured runs, median), validates Pandas against the RDD output with the
generic `compare_frames(..., key_columns, value_columns)` helper, and also
compares the RDD table against Person 4's `logs/mr_output_*m_with_combiner.tsv`
(tolerating the 4-decimal rounding in the reducer output).

Outputs:

```
benchmarks/results/zone_benchmarks.csv        # runs for the zone task
benchmarks/results/three_way_comparison.csv   # Pandas vs RDD vs MapReduce
benchmarks/results/zone_validation.json       # equivalence + MR cross-check
benchmarks/results/outputs/zone/*.csv         # aggregate tables
benchmarks/results/charts/zone_three_way.png  # three-engine chart
```

```powershell
.\.venv\Scripts\python.exe -m benchmarks.run_zone_benchmark --months 1,3,6,12 --repeats 3
.\.venv\Scripts\python.exe -m benchmarks.make_zone_chart
```

**Caveat:** Person 4's wall times were measured on Ubuntu/Hadoop 3.4.3 with
8 cores and exclude the Parquet→CSV preparation. The three-way numbers are a
reference comparison, not a controlled benchmark on identical hardware.
