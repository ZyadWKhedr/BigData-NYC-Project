"""Worker functions for the zone-level workload that mirrors the Hadoop job.

This reproduces the MapReduce task exactly (see ``documentation/mapreduce_analysis.md``):

    Group by PULocationID and compute:
        trip_count, total_revenue, avg_fare, avg_distance, avg_tip

Cleaning rules (identical to ``mapreduce/prepare_csv_data.py``):
    * pickup and dropoff not null, pickup in 2024
    * 0 < trip_duration_seconds <= 86,400
    * 0 < trip_distance <= 100
    * fare_amount >= 0, total_amount >= 0, tip_amount not null
    * 1 <= PULocationID <= 265 and 1 <= DOLocationID <= 265

No heavy imports: PySpark ships these functions to the workers by import path.
"""

from __future__ import annotations

COLUMNS = [
    "PULocationID",
    "DOLocationID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "total_amount",
]

KEY_COLUMNS = ["PULocationID"]
VALUE_COLUMNS = [
    "trip_count",
    "total_revenue",
    "avg_fare",
    "avg_distance",
    "avg_tip",
]

YEAR = 2024
MAX_DURATION_S = 86_400
MAX_DISTANCE = 100.0
MIN_ZONE = 1
MAX_ZONE = 265


def valid(row) -> bool:
    """Return True when the record passes the shared cleaning rules."""
    pu, do, pickup, dropoff, distance, fare, tip, total = row[:8]

    if pickup is None or dropoff is None:
        return False
    if pickup.year != YEAR:
        return False
    if distance is None or distance <= 0 or distance > MAX_DISTANCE:
        return False
    if fare is None or fare < 0:
        return False
    if total is None or total < 0:
        return False
    if tip is None:
        return False
    if pu is None or do is None or pu < MIN_ZONE or pu > MAX_ZONE or do < MIN_ZONE or do > MAX_ZONE:
        return False

    duration_s = (dropoff - pickup).total_seconds()
    return 0 < duration_s <= MAX_DURATION_S


def emit(row):
    """Emit (PULocationID, (1, fare, distance, tip, total)) for valid trips."""
    if not valid(row):
        return ()
    return ((int(row[0]), (1, row[5], row[4], row[6], row[7])),)


def add(left, right):
    """Sum counts and the four monetary / distance sums."""
    return (
        left[0] + right[0],
        left[1] + right[1],
        left[2] + right[2],
        left[3] + right[3],
        left[4] + right[4],
    )


def finalize(item):
    """Turn sums into counts and averages."""
    zone, (count, fare_sum, distance_sum, tip_sum, total_sum) = item
    return (
        zone,
        count,
        total_sum,
        fare_sum / count,
        distance_sum / count,
        tip_sum / count,
    )
