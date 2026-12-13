"""PySpark RDD implementation of the shared Phase 3 aggregation.

The parquet input is read with the Spark DataFrame reader (the only sane way
to read Parquet on Spark 3.x) and immediately converted to an RDD. All
cleaning, projection, aggregation and sorting are then expressed with RDD
transformations: ``flatMap`` -> ``reduceByKey`` -> ``map`` -> ``collect``.

The worker-side functions live in ``benchmarks.rdd_ops`` (no pandas import)
so each Python worker starts fast; pandas is only imported on the driver when
the collected aggregates are turned into a DataFrame for validation.
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

from . import rdd_ops
from .common import (
    COLUMNS,
    KEY_COLUMNS,
    PARTITIONS,
    SPARK_CORES,
    VALUE_COLUMNS,
    now,
)


def build_spark(app_name: str = "bda-pandas-vs-rdd") -> tuple[SparkSession, float]:
    """Create the local SparkSession and return it with its startup time."""
    # PySpark defaults to the ``python3`` command, which on Windows resolves to
    # the Microsoft Store stub and makes Python workers fail to connect back.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    # Workers must be able to import benchmarks.rdd_ops even when the driver
    # runs from a different working directory (e.g. inside a notebook).
    repo_root = str(Path(__file__).resolve().parents[1])
    pythonpath = os.environ.get("PYTHONPATH", "")
    if repo_root not in pythonpath.split(os.pathsep):
        os.environ["PYTHONPATH"] = os.pathsep.join(
            [repo_root] + ([pythonpath] if pythonpath else [])
        )

    started = now()
    builder = (
        SparkSession.builder.appName(app_name)
        .master(SPARK_CORES)
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "14g"))
        .config("spark.driver.maxResultSize", "2g")
        .config("spark.sql.shuffle.partitions", str(PARTITIONS))
        .config("spark.default.parallelism", str(PARTITIONS))
        .config("spark.sql.files.maxPartitionBytes", "134217728")
        .config("spark.python.worker.reuse", "true")
        # The PySpark daemon imports signal.SIGHUP, which does not exist on
        # Windows; disabling it avoids a failed daemon spawn on every task.
        .config("spark.python.use.daemon", "false")
        .config("spark.ui.enabled", "false")
    )
    local_dir = os.environ.get("SPARK_LOCAL_DIR")
    if local_dir:
        builder = builder.config("spark.local.dir", local_dir)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark, now() - started


def _to_frame(rows):
    import pandas as pd

    result = pd.DataFrame(rows, columns=KEY_COLUMNS + VALUE_COLUMNS)
    result = result.sort_values(KEY_COLUMNS, kind="mergesort").reset_index(drop=True)
    result["hour"] = result["hour"].astype("int64")
    result["PULocationID"] = result["PULocationID"].astype("int64")
    return result[KEY_COLUMNS + VALUE_COLUMNS]


def scan_once(spark: SparkSession, files: list[Path]) -> float:
    """Time a pure parquet scan (input phase, measured once per input size)."""
    started = now()
    spark.read.parquet(*[str(path) for path in files]).select(*COLUMNS).count()
    return now() - started


def run(spark: SparkSession, files: list[Path]):
    """Execute the full RDD pipeline and return (aggregates, timings)."""
    paths = [str(path) for path in files]
    timings: dict = {}

    started = now()
    # A single ~50 MB parquet file yields a single input split, which would
    # leave 11 of the 12 cores idle. Repartition to a fixed parallelism so
    # every engine sees the same 12-way split regardless of input size.
    frame = spark.read.parquet(*paths).select(*COLUMNS).repartition(PARTITIONS)
    rdd = frame.rdd
    timings["plan_s"] = now() - started

    started = now()
    rows = (
        rdd.flatMap(rdd_ops.emit)
        .reduceByKey(rdd_ops.add, numPartitions=PARTITIONS)
        .map(rdd_ops.finalize)
        .collect()
    )
    timings["job_s"] = now() - started
    timings["total_s"] = timings["plan_s"] + timings["job_s"]
    timings["cleaned_rows"] = int(sum(row[2] for row in rows))

    return _to_frame(rows), timings
