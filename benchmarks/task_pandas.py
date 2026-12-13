"""Pandas implementation of the shared Phase 3 aggregation.

The function returns the aggregate table plus a per-phase timing breakdown
(parquet read, cleaning/feature derivation, group-by aggregation).
"""

from __future__ import annotations

import time
from pathlib import Path

import numpy as np
import pandas as pd

from .common import (
    COLUMNS,
    KEY_COLUMNS,
    MAX_DURATION_S,
    MAX_SPEED_MPH,
    MIN_DURATION_S,
    VALUE_COLUMNS,
    YEAR,
    now,
)


def _clean_and_derive(df: pd.DataFrame) -> tuple[pd.DataFrame, int, int]:
    """Apply the shared cleaning rules and derive hour / duration / speed / tip%."""
    pickup = df["tpep_pickup_datetime"]
    dropoff = df["tpep_dropoff_datetime"]
    duration_s = (dropoff - pickup).dt.total_seconds()

    mask = (
        pickup.notna()
        & dropoff.notna()
        & (pickup.dt.year == YEAR)
        & (df["trip_distance"] > 0)
        & (duration_s >= MIN_DURATION_S)
        & (duration_s <= MAX_DURATION_S)
        & (df["fare_amount"] >= 0)
        & (df["total_amount"] > 0)
        & (df["tip_amount"] >= 0)
    )
    rows_after_base = int(mask.sum())
    df = df.loc[mask]
    pickup = pickup.loc[mask]
    duration_s = duration_s.loc[mask]

    distance = df["trip_distance"]
    speed = distance * 3600.0 / duration_s
    speed_mask = speed <= MAX_SPEED_MPH
    if not speed_mask.all():
        df = df.loc[speed_mask]
        pickup = pickup.loc[speed_mask]
        duration_s = duration_s.loc[speed_mask]
        distance = distance.loc[speed_mask]
        speed = speed.loc[speed_mask]

    fare = df["fare_amount"]
    with np.errstate(invalid="ignore", divide="ignore"):
        tip_pct = np.where(fare > 0, df["tip_amount"] / fare * 100.0, np.nan)

    derived = pd.DataFrame(
        {
            "hour": pickup.dt.hour.astype("int32"),
            "PULocationID": df["PULocationID"],
            "trip_distance": distance,
            "duration_min": duration_s / 60.0,
            "speed_mph": speed,
            "total_amount": df["total_amount"],
            "tip_pct": tip_pct,
        },
        index=df.index,
    )
    return derived, rows_after_base, int(len(derived))


def run(files: list[Path]) -> tuple[pd.DataFrame, dict]:
    """Execute the full Pandas pipeline and return (aggregates, timings)."""
    paths = [str(path) for path in files]
    timings: dict = {}

    started = now()
    raw = pd.read_parquet(paths, columns=COLUMNS, engine="pyarrow")
    timings["read_s"] = now() - started

    started = now()
    derived, rows_after_base, cleaned_rows = _clean_and_derive(raw)
    timings["clean_s"] = now() - started

    started = now()
    grouped = derived.groupby(["hour", "PULocationID"], sort=True)
    aggregated = grouped.agg(
        sum_distance=("trip_distance", "sum"),
        sum_duration=("duration_min", "sum"),
        sum_speed=("speed_mph", "sum"),
        total_revenue=("total_amount", "sum"),
        tip_sum=("tip_pct", "sum"),
        tip_count=("tip_pct", "count"),
    )
    aggregated["trips"] = grouped.size()

    result = pd.DataFrame(
        {
            "trips": aggregated["trips"].astype("int64"),
            "avg_distance": aggregated["sum_distance"] / aggregated["trips"],
            "avg_duration_min": aggregated["sum_duration"] / aggregated["trips"],
            "avg_speed_mph": aggregated["sum_speed"] / aggregated["trips"],
            "total_revenue": aggregated["total_revenue"],
            "avg_tip_pct": aggregated["tip_sum"]
            / aggregated["tip_count"].replace(0, np.nan),
        }
    ).reset_index()
    result = result[KEY_COLUMNS + VALUE_COLUMNS]
    result["hour"] = result["hour"].astype("int64")
    result["PULocationID"] = result["PULocationID"].astype("int64")
    timings["aggregate_s"] = now() - started

    timings["total_s"] = (
        timings["read_s"] + timings["clean_s"] + timings["aggregate_s"]
    )
    timings["rows_read"] = int(len(raw))
    timings["rows_after_base_filter"] = rows_after_base
    timings["cleaned_rows"] = cleaned_rows

    # Release the large frame before the caller records peak memory.
    del raw, derived, aggregated, grouped
    return result, timings
