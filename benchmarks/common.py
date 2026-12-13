"""Shared configuration, cleaning rules and helpers for the Phase 3 benchmark.

Analytical task (implemented identically in Pandas and in a PySpark RDD job):

    For every (pickup_hour, PULocationID) pair produce:
        trips             - number of cleaned trips
        avg_distance      - mean trip_distance (miles)
        avg_duration_min  - mean trip duration (minutes)
        avg_speed_mph     - mean trip speed (mph)
        total_revenue     - sum of total_amount (USD)
        avg_tip_pct       - mean(tip_amount / fare_amount * 100), fare > 0 only

Cleaning rules (identical for both engines, applied before aggregation):
    * pickup and dropoff timestamps are not null
    * pickup happened in 2024
    * trip_distance > 0
    * 60 s <= duration <= 6 h
    * fare_amount >= 0
    * total_amount > 0
    * tip_amount >= 0
    * speed <= 80 mph (GPS / meter outliers)

Averages are computed as sum / count in both engines so the two
implementations accumulate exactly the same quantities.
"""

from __future__ import annotations

import json
import os
import platform
import threading
import time
from pathlib import Path

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = REPO_ROOT / "data"
RESULTS_DIR = REPO_ROOT / "benchmarks" / "results"
OUTPUT_DIR = RESULTS_DIR / "outputs"
CHART_DIR = RESULTS_DIR / "charts"
LOG_DIR = REPO_ROOT / "logs"

for _directory in (RESULTS_DIR, OUTPUT_DIR, CHART_DIR, LOG_DIR):
    _directory.mkdir(parents=True, exist_ok=True)

# --------------------------------------------------------------------------
# Workload definition
# --------------------------------------------------------------------------
COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "total_amount",
]

KEY_COLUMNS = ["hour", "PULocationID"]
VALUE_COLUMNS = [
    "trips",
    "avg_distance",
    "avg_duration_min",
    "avg_speed_mph",
    "total_revenue",
    "avg_tip_pct",
]

YEAR = 2024
MIN_DURATION_S = 60
MAX_DURATION_S = 6 * 3600
MAX_SPEED_MPH = 80.0

# Spark shuffle parallelism (12 logical cores on the benchmark machine).
PARTITIONS = 6
SPARK_CORES = "local[6]"


def parquet_files(months: list[int]) -> list[Path]:
    """Return the monthly parquet files for the given month numbers."""
    return [DATA_DIR / f"yellow_tripdata_2024-{month:02d}.parquet" for month in months]


def dataset_stats(files: list[Path]) -> dict:
    """Row count and byte size from the parquet footer (no data read)."""
    import pyarrow.parquet as pq

    rows = 0
    size = 0
    for path in files:
        rows += pq.ParquetFile(path).metadata.num_rows
        size += path.stat().st_size
    return {
        "input_rows": int(rows),
        "input_bytes": int(size),
        "input_files": [str(Path(p).name) for p in files],
    }


# --------------------------------------------------------------------------
# Peak memory sampling (pandas process and any JVM/gateway children)
# --------------------------------------------------------------------------
class PeakRSSMonitor:
    """Background thread that samples the peak RSS of this process + children."""

    def __init__(self, interval: float = 0.2):
        self.interval = interval
        self.peak_mb = 0.0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._process_tree_mb = None

    @staticmethod
    def _tree_rss_bytes() -> int:
        import psutil

        process = psutil.Process(os.getpid())
        total = process.memory_info().rss
        for child in process.children(recursive=True):
            try:
                total += child.memory_info().rss
            except Exception:  # child may exit between listing and reading
                pass
        return total

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.peak_mb = max(self.peak_mb, self._tree_rss_bytes() / (1024**2))
            except Exception:
                pass
            self._stop.wait(self.interval)

    def __enter__(self) -> "PeakRSSMonitor":
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)


# --------------------------------------------------------------------------
# Correctness validation
# --------------------------------------------------------------------------
def compare_frames(expected: pd.DataFrame, actual: pd.DataFrame,
                   rtol: float = 1e-6, atol: float = 1e-6,
                   key_columns: list[str] | None = None,
                   value_columns: list[str] | None = None) -> dict:
    """Compare the Pandas and RDD aggregate outputs on the shared keys."""
    key_columns = list(key_columns or KEY_COLUMNS)
    value_columns = list(value_columns or VALUE_COLUMNS)

    left = expected.copy()
    right = actual.copy()
    for frame in (left, right):
        for column in key_columns:
            frame[column] = frame[column].astype("int64")

    merged = left.merge(
        right,
        on=key_columns,
        how="outer",
        suffixes=("_pandas", "_rdd"),
        indicator=True,
    )

    report: dict = {
        "pandas_rows": int(len(left)),
        "rdd_rows": int(len(right)),
        "matched_keys": int((merged["_merge"] == "both").sum()),
        "pandas_only_keys": int((merged["_merge"] == "left_only").sum()),
        "rdd_only_keys": int((merged["_merge"] == "right_only").sum()),
        "columns": {},
        "passed": True,
    }

    for column in value_columns:
        a = merged[f"{column}_pandas"].to_numpy(dtype="float64")
        b = merged[f"{column}_rdd"].to_numpy(dtype="float64")
        same = np.isclose(a, b, rtol=rtol, atol=atol, equal_nan=True)
        abs_diff = np.abs(a - b)
        with np.errstate(invalid="ignore", divide="ignore"):
            rel_diff = abs_diff / np.maximum(np.abs(a), 1e-12)
        column_ok = bool(np.all(same))
        report["columns"][column] = {
            "max_abs_diff": float(np.nanmax(abs_diff)) if np.isfinite(abs_diff).any() else None,
            "max_rel_diff": float(np.nanmax(rel_diff)) if np.isfinite(rel_diff).any() else None,
            "mismatched_values": int((~same).sum()),
            "passed": column_ok,
        }
        report["passed"] = report["passed"] and column_ok

    report["passed"] = (
        report["passed"]
        and report["pandas_only_keys"] == 0
        and report["rdd_only_keys"] == 0
        and report["matched_keys"] > 0
    )
    return report


# --------------------------------------------------------------------------
# Environment / run metadata
# --------------------------------------------------------------------------
def environment_info() -> dict:
    import psutil

    info = {
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "pandas_version": pd.__version__,
        "physical_cores": psutil.cpu_count(logical=False),
        "logical_cores": psutil.cpu_count(logical=True),
        "ram_gb": round(psutil.virtual_memory().total / (1024**3), 1),
        "java_home": os.environ.get("JAVA_HOME"),
        "hadoop_home": os.environ.get("HADOOP_HOME"),
        "timestamp_utc": pd.Timestamp.utcnow().isoformat(),
    }
    try:
        import pyarrow

        info["pyarrow_version"] = pyarrow.__version__
    except ImportError:
        pass
    return info


def spark_info(spark) -> dict:
    return {
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "driver_memory": spark.conf.get("spark.driver.memory"),
    }


def write_json(path: Path, payload: dict) -> None:
    path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    print(f"wrote {path}")


def now() -> float:
    return time.perf_counter()
