"""Pure-Python operators for the PySpark RDD pipeline.

This module deliberately imports **nothing** heavy. PySpark ships the functions
below to every Python worker by import path, so keeping this file free of
pandas/numpy avoids paying a pandas import in each worker process (a
measurable startup cost on local mode).
"""

from __future__ import annotations

YEAR = 2024
MIN_DURATION_S = 60
MAX_DURATION_S = 6 * 3600
MAX_SPEED_MPH = 80.0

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


def emit(row):
    """Clean one raw row and emit ((hour, zone), partial aggregates).

    Returns an empty tuple for rejected rows so a single ``flatMap`` performs
    both the filtering and the projection.
    """
    pickup = row[0]
    dropoff = row[1]
    zone = row[2]
    distance = row[3]
    fare = row[4]
    tip = row[5]
    total = row[6]

    if pickup is None or dropoff is None:
        return ()
    if pickup.year != YEAR:
        return ()
    if distance is None or distance <= 0:
        return ()
    if fare is None or fare < 0:
        return ()
    if total is None or total <= 0:
        return ()
    if tip is None or tip < 0:
        return ()

    duration_s = (dropoff - pickup).total_seconds()
    if duration_s < MIN_DURATION_S or duration_s > MAX_DURATION_S:
        return ()

    speed = distance * 3600.0 / duration_s
    if speed > MAX_SPEED_MPH:
        return ()

    tip_pct = (tip / fare * 100.0) if fare > 0 else 0.0
    tip_count = 1 if fare > 0 else 0

    return (
        (
            (pickup.hour, int(zone)),
            (1, distance, duration_s / 60.0, speed, total, tip_pct, tip_count),
        ),
    )


def add(left, right):
    """Combiner / reducer: element-wise addition of partial aggregates."""
    return (
        left[0] + right[0],
        left[1] + right[1],
        left[2] + right[2],
        left[3] + right[3],
        left[4] + right[4],
        left[5] + right[5],
        left[6] + right[6],
    )


def finalize(item):
    """Convert summed quantities into the final averages (sum / count)."""
    (hour, zone), (count, sum_distance, sum_duration, sum_speed,
                   sum_revenue, sum_tip, tip_count) = item
    return (
        hour,
        zone,
        count,
        sum_distance / count,
        sum_duration / count,
        sum_speed / count,
        sum_revenue,
        (sum_tip / tip_count) if tip_count else None,
    )
