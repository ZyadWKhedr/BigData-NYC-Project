# Phase 3 – Distributed Processing with Hadoop MapReduce (Python Streaming)

**Contributor:** Person 4 (Hadoop MapReduce)  
**Dataset:** NYC TLC Yellow Taxi Trip Records (2024) — 41,169,720 raw records / 39,711,688 cleaned records  
**Execution Environment:** Apache Hadoop 3.4.3 (Pseudo-Distributed HDFS + YARN), OpenJDK 17, Python 3, Ubuntu Linux (8 CPU cores, 15 GiB RAM; YARN NodeManager configured with 4 vcores / 4,096 MB)

---

## 1. Selected Analytical Task & Dataset Preparation

To enable an apples-to-apples performance comparison across **Hadoop MapReduce**, **Pandas**, **PySpark RDDs**, and **PySpark DataFrames / Spark SQL** (Phase 3), a unified analytical task directly linked to **Analytical Questions Q2 (Spatial Hotspots)** and **Q3 (Fare Composition & Tipping Dynamics)** was selected:

> **Pickup Zone Trip & Revenue Summary:** Group all valid 2024 yellow taxi trips by `PULocationID` (NYC TLC Taxi Zones 1–265) and compute five zone-level metrics:
> 1. `trip_count` — total number of valid trips originating in the zone
> 2. `total_revenue` — cumulative sum of `total_amount` (USD)
> 3. `avg_fare` — mean metered `fare_amount` (USD)
> 4. `avg_distance` — mean `trip_distance` (miles)
> 5. `avg_tip` — mean recorded `tip_amount` (USD)

### Rationale for Parquet-to-CSV Conversion
The original 2024 NYC Yellow Taxi dataset is stored in HDFS (`/user/bigdata/nyc_taxi/raw/2024/`) as 12 Snappy-compressed **Apache Parquet** binary files (`660.90 MB`). Because **Hadoop Streaming** invokes external Python scripts over standard input/output streams (`stdin`/`stdout`) using `TextInputFormat`, it cannot directly parse binary Parquet columnar files.

To prepare an equivalent, clean text workload for MapReduce—and to support scalability testing across multiple input sizes—a memory-efficient month-by-month preprocessor (`mapreduce/prepare_csv_data.py`) applied the exact data-cleaning rules established in Phase 2 (`04_exploratory_data_analysis.ipynb`):
* `0 < trip_duration_seconds <= 86,400`
* `0 < trip_distance <= 100`
* `fare_amount >= 0` and `total_amount >= 0`
* `1 <= PULocationID <= 265` and `1 <= DOLocationID <= 265`
* `year(tpep_pickup_datetime) == 2024`
* Exact duplicate removal across all 19 columns

Across all 12 months (`41,169,720` raw records), **`1,458,030`** invalid records and **`2`** valid-subset exact duplicates were removed, yielding **`39,711,688` clean records (96.46% retention)**. Only the five task-required columns (`PULocationID,fare_amount,trip_distance,tip_amount,total_amount`) were exported into four cumulative CSV datasets and uploaded to HDFS under `/user/bigdata/nyc_taxi/processed/csv/`:

| Split | Months Covered | Clean Records | CSV Size (HDFS) | HDFS Blocks (128 MB) |
| :--- | :--- | ---: | ---: | ---: |
| `trips_1m.csv` | Jan 2024 (1 month) | 2,869,915 | 64.0 MB | 1 |
| `trips_3m.csv` | Jan–Mar 2024 (3 months) | 9,212,082 | 205.6 MB | 2 |
| `trips_6m.csv` | Jan–Jun 2024 (6 months) | 19,673,476 | 439.8 MB | 4 |
| `trips_12m.csv` | Jan–Dec 2024 (12 months) | 39,711,688 | 888.3 MB | 7 |

HDFS integrity was verified with `hdfs fsck /user/bigdata/nyc_taxi/processed/csv/ -files -blocks` (`Status: HEALTHY`, 14/14 blocks validated, 0 corrupt or missing blocks; full logs in `logs/hdfs_mapreduce_data_verification.log`).

---

## 2. MapReduce Architecture & Design

All three streaming components (`mapper.py`, `combiner.py`, `reducer.py`) were implemented using **Python's standard library only (`sys`)**—zero external dependencies—using fast `line.split(",")` parsing and buffered `sys.stdout.write` output to sustain high throughput over ~40 million rows.

### Key–Value Data Flow

| Stage | Input Format (`stdin`) | Processing Logic | Output Format (`stdout`) |
| :--- | :--- | :--- | :--- |
| **Mapper** (`mapper.py`) | `PULocationID,fare,dist,tip,total` | Skips header/blank/malformed/non-numeric/`NaN`/`Inf` and out-of-range rows defensively; emits 1 record per valid trip without rounding. | `PULocationID\t1,fare,dist,tip,total` |
| **Combiner** (`combiner.py`) | Sorted `PULocationID\tcount,f_sum,d_sum,t_sum,tot_sum` | Aggregates local partial `count` and partial `sums` per key inside each Mapper's sort buffer without rounding. | `PULocationID\tp_count,p_f_sum,p_d_sum,p_t_sum,p_tot_sum` |
| **Reducer** (`reducer.py`) | Sorted `PULocationID\tcount,f_sum,d_sum,t_sum,tot_sum` | Sums all partial aggregates per zone; computes final averages (`sum / count`) and formats floats to 4 decimal places. | `PULocationID\ttrip_count,total_revenue,avg_fare,avg_distance,avg_tip` |

### Why the Combiner Aggregates Partial Counts & Sums (Never Averages)
A MapReduce Combiner is mathematically valid **only for associative and commutative operations**. Computing an arithmetic mean directly inside a Combiner is invalid because the mean of unequal-sized local partition averages does not equal the global average:

$$\frac{1}{k}\sum_{i=1}^{k} \bar{x}_i \neq \frac{\sum_{i=1}^{k} \sum_{j=1}^{n_i} x_{ij}}{\sum_{i=1}^{k} n_i}$$

Instead, our Combiner decomposes each mean into its sufficient additive statistics `(count, sum)`—both strictly associative and commutative—and defers division (`sum / count`) and 4-decimal formatting exclusively to `reducer.py`. Furthermore, avoiding intermediate rounding in `mapper.py` and `combiner.py` prevents cumulative rounding drift across tens of millions of records. Because `reducer.py` consumes the exact same `(count, sum_1, ..., sum_4)` schema emitted by both `mapper.py` and `combiner.py`, it executes seamlessly both with and without the Combiner enabled.

---

## 3. Experimental Results: Combiner Impact & Scalability

All five Hadoop Streaming jobs were executed on HDFS + YARN via `mapreduce/run_mapreduce.sh` (`mapreduce.job.reduces=1`). Full terminal logs and Hadoop Job Counters are preserved in `logs/mapreduce_*.log` and summarized in `logs/mapreduce_benchmarks.csv`.

### 3.1 Combiner Effectiveness (`trips_1m.csv` — 2,869,915 Clean Trips)

| Metric | Without Combiner (`1m_no_combiner`) | With Combiner (`1m_with_combiner`) | Improvement |
| :--- | ---: | ---: | :--- |
| **Hadoop Job ID** | `job_1797160820203_0001` | `job_1797160820203_0002` | — |
| **Wall-Clock Time (sec)** | **35.29 s** | **30.39 s** | **−13.88% (−4.90 s)** |
| **Map Output Records** | 2,869,915 | 2,869,915 | Identical |
| **Combine Input Records** | 0 | 2,869,915 | Active |
| **Combine Output Records** | 0 | **503** | **−99.98%** |
| **Reduce Input Records** | 2,869,915 | **503** | **5,705× fewer records** |
| **Reduce Shuffle Bytes** | **78,563,481 B (74.92 MB)** | **33,082 B (32.31 KB)** | **−99.96% (2,375× less shuffle)** |
| **Reduce Output Records** | 258 zones | 258 zones | Exact match |

**Interpretation:**
* Because there are at most 265 NYC Taxi Zones, local map-side aggregation collapses nearly **2.87 million** intermediate records into just **503** partial aggregates (across sort spills), cutting network/disk shuffle traffic from **74.92 MB** down to **32.31 KB** (**99.96% reduction**).
* **Although shuffle volume drops by >99.9%**, total wall-clock time drops by **13.88%** (`35.29 s → 30.39 s`) because a substantial portion (~15–20 seconds) of a short single-node YARN job is **fixed framework overhead** (Job submission, ApplicationMaster container allocation, JVM initialization, and HDFS staging). In a multi-node cluster or on larger inputs (such as 12 months), eliminating ~1+ GB of cross-node shuffle traffic yields dramatically larger wall-clock and network gains.

![Combiner Impact Chart](../mapreduce/charts/combiner_impact.png)

### 3.2 Scalability Across Input Sizes (With Combiner Enabled)

| Dataset Split | Clean Records | Size Scale | CSV Size (HDFS) | HDFS Blocks | Wall Time (s) | Time Scale | Effective Throughput | Combine Input | Combine Output | Reduce Input | Reduce Shuffle |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **1 Month** (`1m`) | 2,869,915 | 1.0× | 64.0 MB | 1 | **30.39 s** | 1.00× | 94,436 rows/s | 2,869,915 | 503 | 503 | 32.3 KB |
| **3 Months** (`3m`) | 9,212,082 | 3.2× | 205.6 MB | 2 | **42.63 s** | 1.40× | 216,094 rows/s | 9,212,082 | 1,017 | 1,017 | 68.5 KB |
| **6 Months** (`6m`) | 19,673,476 | 6.9× | 439.8 MB | 4 | **60.82 s** | 2.00× | 323,470 rows/s | 19,675,737 | 3,296 | 1,035 | 70.7 KB |
| **12 Months** (`12m`) | 39,711,688 | 13.8× | 888.3 MB | 7 | **84.48 s** | 2.78× | 470,072 rows/s | 39,716,992 | 7,119 | 1,815 | 124.9 KB |

**Key Scalability Observations:**
1. **Sub-Linear Wall-Clock Scaling:** Scaling the dataset by **13.8×** (from `2.87M` to `39.71M` records) increased total execution time by only **2.78×** (`30.39 s` → `84.48 s`), boosting effective throughput nearly **5×** (from `94k` to `470k rows/s`). This occurs because fixed YARN/JVM startup latency amortizes over larger workloads and Hadoop launches parallel Map tasks across the 7 HDFS blocks (4 YARN vcores concurrently).
2. **Ultra-Compact Shuffle at Full Scale:** Even at **39.71 million trips (888.3 MB)**, total data shuffled into the Reducer remained only **124.9 KB** (`1,815` records).
3. **Why `Combine Input > Map Output` on `6m` and `12m`:** On `6m` (`19,675,737` vs `19,673,476`, difference `+2,261`) and `12m` (`39,716,992` vs `39,711,688`, difference `+5,304`), Hadoop ran the Combiner **in two passes**: first during individual Map-side buffer spills (configured `mapreduce.task.io.sort.mb=128`), and a second time during the **spill-merge phase** (`min.num.spills.for.combine >= 3`) before writing the final map output file. Consequently, the intermediate records emitted by the first spill pass were fed into the Combiner again during merge, further compressing `Reduce input records` down to just `1,035` (`6m`) and `1,815` (`12m`).

![MapReduce Scalability Chart](../mapreduce/charts/mapreduce_scalability.png)

---

## 4. Correctness Verification

Every Hadoop MapReduce output (`logs/mr_output_*.tsv`) was verified against an independent streaming **Pandas** reference computation (`mapreduce/verify_correctness.py`, reading the exact same CSVs in 1M-row chunks). In addition, `1m_no_combiner` was directly compared against `1m_with_combiner`. Full verification logs are saved in `logs/correctness_verification.log`.

| Verification Check | Zones Matched | Total Trips Matched | Max `trip_count` Diff | Max `total_revenue` Diff | Max Avg Diff (`fare`/`dist`/`tip`) | Status |
| :--- | :---: | ---: | ---: | ---: | ---: | :---: |
| `1m_no_combiner` vs `1m_with_combiner` | 258 / 258 | 2,869,915 | **0** | **0.000000** | **0.000100** | **PASS** |
| `1m_no_combiner` vs Pandas | 258 / 258 | 2,869,915 | **0** | **0.000000** | **0.000050** | **PASS** |
| `1m_with_combiner` vs Pandas | 258 / 258 | 2,869,915 | **0** | **0.000000** | **0.000050** | **PASS** |
| `3m_with_combiner` vs Pandas | 261 / 261 | 9,212,082 | **0** | **0.000000** | **0.000050** | **PASS** |
| `6m_with_combiner` vs Pandas | 261 / 261 | 19,673,476 | **0** | **0.000000** | **0.000050** | **PASS** |
| `12m_with_combiner` vs Pandas | 263 / 263 | 39,711,688 | **0** | **0.000100** | **0.000050** | **PASS** |

* **Zero Count Discrepancies:** Across all **39,711,688 trips** and **263 active zones**, `trip_count` matched Pandas with **0 error**.
* **IEEE-754 Floating-Point Precision Note:** Comparing `1m_no_combiner` vs `1m_with_combiner` yielded **256/258 byte-identical lines**, identical counts (`diff = 0`), and identical revenues (`diff = 0.000000`). On 2 out of 1,032 floating-point cells (Zone 9 `avg_fare` and Zone 35 `avg_distance`), a 1-ULP difference in IEEE-754 summation order caused a `0.0001` rounding flip right at a `.xxxx5` midpoint—completely within the `1e-4` tolerance and confirming mathematical equivalence.

---

## 5. Analytical Findings, Insights & Recommendations (Full 2024 Output)

Joining the verified full-year MapReduce output (`logs/mr_output_12m_with_combiner.tsv`: **39,711,688 trips**, **\$1,137,349,569.84 total revenue**, **263 active zones**) with NYC TLC's official `taxi_zone_lookup.csv` reveals the top revenue-generating zones in 2024:

| Rank (Rev) | `PULocationID` | Taxi Zone | Borough | Trip Count | Trip Share | Total Revenue (USD) | Revenue Share | Avg Fare | Avg Dist (mi) | Avg Tip |
| :---: | :---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | `132` | **JFK Airport** | Queens | 1,871,878 | 4.71% | **\$154,791,004.76** | **13.61%** | \$64.21 | 15.94 | \$9.43 |
| 2 | `138` | **LaGuardia Airport** | Queens | 1,261,556 | 3.18% | **\$86,468,524.16** | **7.60%** | \$44.15 | 9.70 | \$9.13 |
| 3 | `161` | **Midtown Center** | Manhattan | 1,862,200 | 4.69% | **\$47,019,998.08** | **4.13%** | \$16.76 | 2.41 | \$3.19 |
| 4 | `237` | **Upper East Side South** | Manhattan | **1,872,264** | **4.71%** | **\$39,159,282.58** | **3.44%** | \$13.43 | 1.78 | \$2.66 |
| 5 | `230` | **Times Sq/Theatre District** | Manhattan | 1,338,974 | 3.37% | **\$38,831,711.98** | **3.41%** | \$19.80 | 3.19 | \$3.49 |
| 6 | `236` | **Upper East Side North** | Manhattan | 1,691,870 | 4.26% | **\$35,739,450.24** | **3.14%** | \$13.69 | 1.97 | \$2.68 |
| 7 | `162` | **Midtown East** | Manhattan | 1,381,877 | 3.48% | **\$33,973,701.73** | **2.99%** | \$16.22 | 2.33 | \$3.17 |
| 8 | `186` | **Penn Station/Madison Sq West** | Manhattan | 1,324,620 | 3.34% | **\$33,888,009.90** | **2.98%** | \$17.45 | 2.34 | \$3.23 |

![Top 10 Revenue Zones Chart](../mapreduce/charts/top10_revenue_zones.png)

### Meaningful Insights
1. **Airports Drive Disproportionate Revenue Compared to High-Turnover Manhattan Zones:** Although **JFK Airport (`Zone 132`)** and **LaGuardia Airport (`Zone 138`)** represent only **7.89%** of total 2024 trip volume (`3.13M` trips), they generate **21.21% (\$241.26M)** of citywide yellow taxi revenue. Notably, **Upper East Side South (`Zone 237`)** and **JFK Airport (`Zone 132`)** have virtually identical annual trip volumes (~1.87M trips each), yet JFK generates **3.95× more total revenue** (\$154.79M vs. \$39.16M), **4.78× higher average metered fare** (\$64.21 vs. \$13.43), **8.96× longer trips** (15.94 mi vs. 1.78 mi), and **3.54× larger average tips** (\$9.43 vs. \$2.66).
2. **Severe Spatial Concentration & Outer-Borough Under-Service:** Yellow taxi activity is heavily concentrated in **Manhattan** (**88.81%** of all trips; **74.23%** of revenue; average \$23.94/trip) and **Queens' airport corridors** (**9.19%** of trips; **23.48%** of revenue; average \$73.18/trip). The **top 10 zones** (<4% of NYC's 263 active zones) capture **38.34%** of all trips and **46.27%** of total revenue (\$526.22M), whereas **Brooklyn (1.40%)**, **the Bronx (0.29%)**, and **Staten Island (0.004%)** together account for under **1.7%** of yellow taxi pickups.

### Practical Recommendations
1. **Dynamic Split-Strategy Fleet Dispatch (Airport Hold Lots vs. Manhattan Core):** Taxi fleet operators and dispatch apps should balance drivers between high-yield airport queues (JFK/LaGuardia—aligned with peak flight arrival windows to minimize deadhead waiting time) and high-turnover Midtown/Upper East Side zones (`161`, `237`, `236`, `162`, `230`), where short ~2-mile rides minimize empty return trips and maximize trips per hour during weekday rush hours.
2. **Targeted Outer-Borough Mobility Incentives & Multimodal Integration:** Because yellow taxis serve fewer than 1.7% of pickups in Brooklyn, the Bronx, and Staten Island, NYC TLC should prioritize outer-borough dispatch incentives (such as e-hail fee waivers or dedicated taxi stands near major Brooklyn/Bronx transit hubs) alongside Green Taxi / FHV integration to close the spatial accessibility gap outside Manhattan and Queens airports.

---

## 6. Limitations
* **Single-Node Pseudo-Distributed Execution:** Benchmarks were run on a single physical host (`dfs.replication=1`, 4 YARN vcores), so inter-node network latency is emulated via localhost loopback rather than a physical multi-node network; real multi-node clusters would amplify the relative speedup of the Combiner even further.
* **CSV Preprocessing Overhead:** Hadoop Streaming required exporting Parquet files to CSV (`888.3 MB` for 12 months vs. `660.9 MB` raw Parquet). Spark DataFrames can read Parquet natively with columnar projection pushdown—an architectural difference that Person 6 will highlight in the cross-framework benchmark comparison.
