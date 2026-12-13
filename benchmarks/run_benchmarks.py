"""Orchestrator: run the Pandas and PySpark RDD pipelines on equivalent inputs.

Usage (from the repository root):

    .venv\\Scripts\\python.exe -m benchmarks.run_benchmarks --months 1,3,6,12 --repeats 3

For every requested input size the driver:
  1. resolves the monthly parquet files (months 1..N),
  2. runs one discarded warm-up + N measured Pandas executions,
  3. starts a local SparkSession and records its startup time,
  4. runs one discarded warm-up + N measured RDD executions,
  5. validates that both engines produced the same aggregate table,
  6. appends every measured run to benchmarks/results/benchmarks.csv.

Phase timings differ by design: Pandas is eager (read -> clean -> aggregate),
Spark is lazy (everything happens inside the collect job), so the comparable
number is ``total_s`` while the phase columns explain where time went.
"""

from __future__ import annotations

import argparse
import gc
import os
import sys
from pathlib import Path

# ---------------------------------------------------------------------------
# Environment must be configured *before* PySpark is imported.
# ---------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parents[1]
HADOOP_HOME = Path(r"D:\hadoop")
SPARK_TEMP = Path(r"D:\temp")

os.environ.setdefault("HADOOP_HOME", str(HADOOP_HOME))
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
os.environ["PATH"] = f"{HADOOP_HOME / 'bin'}{os.pathsep}" + os.environ.get("PATH", "")
os.environ["TEMP"] = str(SPARK_TEMP)
os.environ["TMP"] = str(SPARK_TEMP)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("PIP_CACHE_DIR", r"D:\cache\pip")

sys.path.insert(0, str(REPO_ROOT))

import pandas as pd  # noqa: E402

from benchmarks import task_pandas, task_rdd  # noqa: E402
from benchmarks.common import (  # noqa: E402
    CHART_DIR,
    OUTPUT_DIR,
    RESULTS_DIR,
    SPARK_CORES,
    PeakRSSMonitor,
    compare_frames,
    dataset_stats,
    environment_info,
    parquet_files,
    spark_info,
    write_json,
)

RESULTS_CSV = RESULTS_DIR / "benchmarks.csv"

FIELDNAMES = [
    "engine",
    "months",
    "input_rows",
    "input_bytes",
    "repetition",
    "total_s",
    "read_s",
    "clean_s",
    "aggregate_s",
    "plan_s",
    "job_s",
    "scan_s",
    "peak_rss_mb",
    "cleaned_rows",
]

TASK_SPEC = {
    "group_keys": ["pickup_hour", "PULocationID"],
    "metrics": [
        "trips",
        "avg_distance",
        "avg_duration_min",
        "avg_speed_mph",
        "total_revenue",
        "avg_tip_pct",
    ],
    "cleaning": {
        "year": 2024,
        "trip_distance": "> 0",
        "duration_seconds": "60 .. 21600",
        "fare_amount": ">= 0",
        "total_amount": "> 0",
        "tip_amount": ">= 0",
        "speed_mph": "<= 80",
    },
    "aggregation": "sum and count per key, merged with reduceByKey; mean = sum / count",
    "sort": "hour, PULocationID ascending",
}


def _row(engine: str, months: int, stats: dict, repetition: int,
         timings: dict, peak_rss_mb: float) -> dict:
    return {
        "engine": engine,
        "months": months,
        "input_rows": stats["input_rows"],
        "input_bytes": stats["input_bytes"],
        "repetition": repetition,
        "total_s": round(timings.get("total_s", float("nan")), 4),
        "read_s": round(timings["read_s"], 4) if "read_s" in timings else None,
        "clean_s": round(timings["clean_s"], 4) if "clean_s" in timings else None,
        "aggregate_s": round(timings["aggregate_s"], 4) if "aggregate_s" in timings else None,
        "plan_s": round(timings["plan_s"], 4) if "plan_s" in timings else None,
        "job_s": round(timings["job_s"], 4) if "job_s" in timings else None,
        "scan_s": round(timings["scan_s"], 4) if "scan_s" in timings else None,
        "peak_rss_mb": round(peak_rss_mb, 1),
        "cleaned_rows": timings.get("cleaned_rows"),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--months", default="1,3,6,12",
                        help="cumulative month prefixes, e.g. 1,3,6,12")
    parser.add_argument("--repeats", type=int, default=3,
                        help="measured repetitions per engine and size")
    parser.add_argument("--warmups", type=int, default=1,
                        help="discarded warm-up runs per engine and size")
    parser.add_argument("--engines", default="pandas,rdd",
                        help="comma separated subset of: pandas,rdd")
    parser.add_argument("--out", default=str(RESULTS_CSV))
    args = parser.parse_args(argv)

    sizes = [int(part) for part in args.months.split(",") if part.strip()]
    engines = {part.strip().lower() for part in args.engines.split(",") if part.strip()}
    unknown = engines - {"pandas", "rdd"}
    if unknown:
        parser.error(f"unknown engines: {sorted(unknown)}")

    records: list[dict] = []
    validations: list[dict] = []
    scans: dict[str, float] = {}
    spark_startup_s: dict[str, float] = {}
    environment = environment_info()

    for months in sizes:
        files = parquet_files(list(range(1, months + 1)))
        missing = [str(path) for path in files if not path.exists()]
        if missing:
            raise FileNotFoundError(f"missing parquet files: {missing}")

        stats = dataset_stats(files)
        print("\n" + "=" * 78)
        print(f"INPUT {months:>2} month(s): {stats['input_rows']:,} rows, "
              f"{stats['input_bytes'] / 1024**2:,.1f} MB")
        print("=" * 78)

        pandas_result: pd.DataFrame | None = None
        rdd_result: pd.DataFrame | None = None

        # ------------------------------------------------------------- Pandas
        if "pandas" in engines:
            for warmup in range(args.warmups):
                print(f"  pandas warm-up {warmup + 1}/{args.warmups} ...", flush=True)
                task_pandas.run(files)
                gc.collect()

            for repetition in range(1, args.repeats + 1):
                gc.collect()
                print(f"  pandas run {repetition}/{args.repeats} ...", flush=True)
                with PeakRSSMonitor() as monitor:
                    pandas_result, timings = task_pandas.run(files)
                records.append(_row("pandas", months, stats, repetition, timings, monitor.peak_mb))
                print(f"    total={timings['total_s']:.2f}s  "
                      f"read={timings['read_s']:.2f}s  "
                      f"clean={timings['clean_s']:.2f}s  "
                      f"agg={timings['aggregate_s']:.2f}s  "
                      f"peak={monitor.peak_mb:,.0f} MB  "
                      f"rows_kept={timings['cleaned_rows']:,}", flush=True)
                gc.collect()

            pandas_result.to_csv(OUTPUT_DIR / f"pandas_{months}m.csv", index=False)
            print(f"  saved {OUTPUT_DIR / f'pandas_{months}m.csv'}")

        # ---------------------------------------------------------------- RDD
        if "rdd" in engines:
            spark = None
            try:
                spark, startup = task_rdd.build_spark()
                spark_startup_s[str(months)] = round(startup, 3)
                print(f"  spark session ready in {startup:.2f}s "
                      f"({spark.version}, {spark.sparkContext.master})", flush=True)

                scans[str(months)] = round(task_rdd.scan_once(spark, files), 3)
                print(f"  parquet scan only: {scans[str(months)]:.2f}s", flush=True)

                for warmup in range(args.warmups):
                    print(f"  rdd warm-up {warmup + 1}/{args.warmups} ...", flush=True)
                    task_rdd.run(spark, files)

                for repetition in range(1, args.repeats + 1):
                    print(f"  rdd run {repetition}/{args.repeats} ...", flush=True)
                    with PeakRSSMonitor() as monitor:
                        rdd_result, timings = task_rdd.run(spark, files)
                    timings["scan_s"] = scans[str(months)]
                    records.append(_row("rdd", months, stats, repetition, timings, monitor.peak_mb))
                    print(f"    total={timings['total_s']:.2f}s  "
                          f"plan={timings['plan_s']:.2f}s  "
                          f"job={timings['job_s']:.2f}s  "
                          f"peak={monitor.peak_mb:,.0f} MB  "
                          f"rows_kept={timings['cleaned_rows']:,}", flush=True)
            finally:
                if spark is not None:
                    spark.stop()
                    print("  spark.stop() complete", flush=True)

            rdd_result.to_csv(OUTPUT_DIR / f"rdd_{months}m.csv", index=False)
            print(f"  saved {OUTPUT_DIR / f'rdd_{months}m.csv'}")

        # --------------------------------------------------------- validation
        if pandas_result is not None and rdd_result is not None:
            report = compare_frames(pandas_result, rdd_result)
            report["months"] = months
            report["input_rows"] = stats["input_rows"]
            validations.append(report)
            status = "PASS" if report["passed"] else "FAIL"
            print(f"  correctness {status}: pandas_rows={report['pandas_rows']:,} "
                  f"rdd_rows={report['rdd_rows']:,} "
                  f"matched_keys={report['matched_keys']:,}", flush=True)
            for column, details in report["columns"].items():
                print(f"    {column:<18} max_abs_diff={details['max_abs_diff']!r:<12} "
                      f"mismatches={details['mismatched_values']}", flush=True)

    # ------------------------------------------------------------- persist
    results_frame = pd.DataFrame(records, columns=FIELDNAMES)
    results_frame.to_csv(args.out, index=False)
    print(f"\nwrote {args.out} ({len(results_frame)} measured runs)")

    write_json(RESULTS_DIR / "validation.json", {
        "task": TASK_SPEC,
        "results": validations,
        "all_passed": all(item["passed"] for item in validations) if validations else None,
    })
    write_json(RESULTS_DIR / "config.json", {
        "environment": environment,
        "spark": {
            "master": SPARK_CORES,
            "startup_seconds": spark_startup_s,
            "scan_seconds": scans,
        },
        "benchmark": {
            "months": sizes,
            "repeats": args.repeats,
            "warmups": args.warmups,
            "engines": sorted(engines),
        },
        "task": TASK_SPEC,
    })

    _print_summary(results_frame)
    if validations and not all(item["passed"] for item in validations):
        print("\nWARNING: at least one correctness check failed.")
        return 1
    return 0


def _print_summary(results: pd.DataFrame) -> None:
    if results.empty:
        return
    print("\n" + "=" * 78)
    print("MEDIAN TOTAL TIME PER ENGINE AND INPUT SIZE")
    print("=" * 78)
    summary = (
        results.groupby(["months", "engine"])["total_s"]
        .agg(["median", "min", "max"])
        .reset_index()
        .sort_values(["months", "engine"])
    )
    print(summary.to_string(index=False))


if __name__ == "__main__":
    raise SystemExit(main())
