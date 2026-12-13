"""PySpark RDD implementation of the zone-level workload (mirrors the Hadoop job)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from . import zone_ops
from .common import PARTITIONS, now
from .task_rdd import build_spark  # noqa: F401  (re-exported for the runner)
from .zone_ops import COLUMNS, KEY_COLUMNS, VALUE_COLUMNS


def _to_frame(rows) -> pd.DataFrame:
    result = pd.DataFrame(rows, columns=KEY_COLUMNS + VALUE_COLUMNS)
    result = result.sort_values(KEY_COLUMNS, kind="mergesort").reset_index(drop=True)
    result["PULocationID"] = result["PULocationID"].astype("int64")
    return result[KEY_COLUMNS + VALUE_COLUMNS]


def run(spark, files: list[Path]):
    """Execute the RDD pipeline and return (aggregates, timings)."""
    paths = [str(path) for path in files]
    timings: dict = {}

    started = now()
    frame = spark.read.parquet(*paths).select(*COLUMNS).repartition(PARTITIONS)
    rdd = frame.rdd
    timings["plan_s"] = now() - started

    started = now()
    rows = (
        rdd.flatMap(zone_ops.emit)
        .reduceByKey(zone_ops.add, numPartitions=PARTITIONS)
        .map(zone_ops.finalize)
        .collect()
    )
    timings["job_s"] = now() - started
    timings["total_s"] = timings["plan_s"] + timings["job_s"]
    timings["cleaned_rows"] = int(sum(row[1] for row in rows))

    return _to_frame(rows), timings
