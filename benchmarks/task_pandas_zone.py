"""Pandas implementation of the zone-level workload (mirrors the Hadoop job)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from .common import now
from .zone_ops import COLUMNS, KEY_COLUMNS, VALUE_COLUMNS, MAX_DISTANCE, MAX_DURATION_S


def _mask(df: pd.DataFrame) -> pd.Series:
    pickup = df["tpep_pickup_datetime"]
    dropoff = df["tpep_dropoff_datetime"]
    duration_s = (dropoff - pickup).dt.total_seconds()

    return (
        pickup.notna()
        & dropoff.notna()
        & (pickup.dt.year == 2024)
        & (duration_s > 0)
        & (duration_s <= MAX_DURATION_S)
        & (df["trip_distance"] > 0)
        & (df["trip_distance"] <= MAX_DISTANCE)
        & (df["fare_amount"] >= 0)
        & (df["total_amount"] >= 0)
        & (df["tip_amount"].notna())
        & (df["PULocationID"].between(1, 265))
        & (df["DOLocationID"].between(1, 265))
    )


def run(files: list[Path]) -> tuple[pd.DataFrame, dict]:
    timings: dict = {}

    started = now()
    raw = pd.read_parquet([str(path) for path in files], columns=COLUMNS, engine="pyarrow")
    timings["read_s"] = now() - started

    started = now()
    df = raw.loc[_mask(raw)]
    df = df[["PULocationID", "fare_amount", "trip_distance", "tip_amount", "total_amount"]]
    timings["clean_s"] = now() - started

    started = now()
    grouped = df.groupby("PULocationID", sort=True)
    aggregated = grouped.agg(
        total_revenue=("total_amount", "sum"),
        fare_sum=("fare_amount", "sum"),
        distance_sum=("trip_distance", "sum"),
        tip_sum=("tip_amount", "sum"),
    )
    aggregated["trip_count"] = grouped.size()
    result = pd.DataFrame(
        {
            "trip_count": aggregated["trip_count"].astype("int64"),
            "total_revenue": aggregated["total_revenue"],
            "avg_fare": aggregated["fare_sum"] / aggregated["trip_count"],
            "avg_distance": aggregated["distance_sum"] / aggregated["trip_count"],
            "avg_tip": aggregated["tip_sum"] / aggregated["trip_count"],
        }
    ).reset_index()
    result = result[KEY_COLUMNS + VALUE_COLUMNS]
    result["PULocationID"] = result["PULocationID"].astype("int64")
    timings["aggregate_s"] = now() - started

    timings["total_s"] = timings["read_s"] + timings["clean_s"] + timings["aggregate_s"]
    timings["rows_read"] = int(len(raw))
    timings["cleaned_rows"] = int(len(df))

    del raw, df, aggregated, grouped
    return result, timings
