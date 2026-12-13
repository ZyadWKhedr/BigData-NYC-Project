# Hadoop MapReduce Pipeline (Person 4)

End-to-end **Hadoop Streaming (Python)** implementation for the **NYC Yellow Taxi 2024 – Pickup Zone Trip & Revenue Summary** task, including a map-side **Combiner**, **Scalability Benchmarks** (1m, 3m, 6m, 12m), and **Pandas Correctness Verification**.

---

## 1. Tested Software & Environment Versions

| Component | Version / Details |
| :--- | :--- |
| **OS** | Ubuntu Linux (`x86_64`) |
| **Apache Hadoop** | `3.4.3` (Pseudo-Distributed HDFS + YARN, `hadoop-streaming-3.4.3.jar`) |
| **Java** | OpenJDK `17.0.21` |
| **Python (Streaming)** | System `python3` (standard library `sys` only — zero external dependencies) |
| **Python (Prep & Verify)** | `.venv` (`CPython 3.12`, `pyarrow 26.0.1`, `pandas 3.1.2`) |

---

## 2. Directory Contents

* `prepare_csv_data.py` — Streams the 12 monthly Parquet files one month at a time, applies Person 3's exact cleaning rules (`year == 2024`, validity bounds, exact duplicate removal), and exports 5-column CSV splits (`trips_1m.csv`, `trips_3m.csv`, `trips_6m.csv`, `trips_12m.csv`).
* `mapper.py` — Defensive CSV parser emitting `PULocationID\t1,fare_amount,trip_distance,tip_amount,total_amount` (no rounding, standard library only).
* `combiner.py` — Map-side partial aggregator summing counts and totals per zone (no averages, no rounding).
* `reducer.py` — Final aggregator computing `PULocationID\ttrip_count,total_revenue,avg_fare,avg_distance,avg_tip` (4-decimal formatting at final output).
* `run_mapreduce.sh` — Runs Hadoop Streaming jobs on HDFS + YARN, auto-cleans prior HDFS output directories, measures wall-clock time, downloads `part-*` outputs, and logs Job Counters into `logs/mapreduce_benchmarks.csv`.
* `verify_correctness.py` — Computes chunked Pandas ground truth on the same CSV and verifies exact `trip_count` (`diff == 0`) and float tolerances (`<= 1e-2` for totals, `<= 1e-4` for averages).
* `make_charts.py` — Generates visual charts (`mapreduce/charts/*.png`) for Combiner shuffle/time reduction, 1m–12m scalability, and top 10 revenue zones.

---

## 3. Reproducible Execution Steps

### Step 1: Start HDFS & YARN Daemons (No SSH / No `sudo`)
```bash
hdfs --daemon start namenode && hdfs --daemon start datanode
yarn --daemon start resourcemanager && yarn --daemon start nodemanager
hdfs dfsadmin -safemode wait
jps   # Expect: NameNode, DataNode, ResourceManager, NodeManager
```

### Step 2: Prepare Cleaned CSV Splits & Upload to HDFS
*(Assumes the 12 monthly 2024 Parquet files are in `data/`.)*
```bash
.venv/bin/python mapreduce/prepare_csv_data.py

hdfs dfs -mkdir -p /user/bigdata/nyc_taxi/raw/2024 /user/bigdata/nyc_taxi/processed/csv /user/bigdata/nyc_taxi/results/mapreduce
hdfs dfs -put -f data/yellow_tripdata_2024-*.parquet /user/bigdata/nyc_taxi/raw/2024/
hdfs dfs -put -f data/csv/trips_*.csv /user/bigdata/nyc_taxi/processed/csv/
```

### Step 3: Local Pipe Sanity Test (Optional, No Hadoop Required)
```bash
head -n 50001 data/csv/trips_1m.csv \
  | python3 mapreduce/mapper.py \
  | LC_ALL=C sort -t$'\t' -k1,1 \
  | python3 mapreduce/combiner.py \
  | LC_ALL=C sort -t$'\t' -k1,1 \
  | python3 mapreduce/reducer.py > /tmp/mr_sample.tsv

.venv/bin/python mapreduce/verify_correctness.py \
  --csv data/csv/trips_1m.csv --mr-output /tmp/mr_sample.tsv --max-rows 50000
```

### Step 4: Run Hadoop Streaming Benchmarks on HDFS + YARN
```bash
# Run full suite: 1m (no_combiner vs with_combiner) + 3m, 6m, 12m (with_combiner)
QUIET=1 bash mapreduce/run_mapreduce.sh all

# Other supported modes:
# bash mapreduce/run_mapreduce.sh combiner
# bash mapreduce/run_mapreduce.sh scalability
# bash mapreduce/run_mapreduce.sh single 1m with_combiner
```

### Step 5: Verify Correctness Against Pandas
```bash
.venv/bin/python mapreduce/verify_correctness.py \
  --csv data/csv/trips_12m.csv \
  --mr-output logs/mr_output_12m_with_combiner.tsv
```

### Step 6: Safely Stop YARN & HDFS Daemons
```bash
yarn --daemon stop nodemanager && yarn --daemon stop resourcemanager
hdfs --daemon stop datanode && hdfs --daemon stop namenode
```

---

## 4. Saved Execution Logs & Artifacts
* `logs/hdfs_mapreduce_data_verification.log` — Real `hdfs dfs -ls -h`, `hdfs dfs -du -h`, and `hdfs fsck` output.
* `logs/hdfs_mapreduce_results_listing.log` — Real `hdfs dfs -ls -h -R /user/bigdata/nyc_taxi/results/mapreduce` output.
* `logs/mapreduce_benchmarks.csv` — Consolidated wall-clock timings & Job Counters across all 5 runs.
* `logs/mapreduce_*.log` — Full Hadoop terminal logs for each job.
* `logs/mr_output_*.tsv` — Downloaded MapReduce output tables (`part-00000`) for verification.
* `logs/correctness_verification.log` — Full 5-run Pandas correctness verification proof.
