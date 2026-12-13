#!/usr/bin/env python3
"""
Hadoop Streaming Mapper for NYC Yellow Taxi 2024 Zone Revenue & Trip Summary.

Input (CSV via stdin):
    PULocationID,fare_amount,trip_distance,tip_amount,total_amount

Output (TSV via stdout):
    PULocationID\t1,fare_amount,trip_distance,tip_amount,total_amount

Design notes:
- Uses Python standard library only (sys) for zero external dependencies and high speed.
- Performs defensive validation (skips header, blank, malformed, non-numeric, NaN/Inf,
  or out-of-range records).
- Does NOT round values to avoid floating-point rounding drift before aggregation.
- Emits one record per valid trip so the explicit Combiner's shuffle reduction can be
  measured accurately in Hadoop Job Counters.
"""

import sys


def main() -> None:
    write = sys.stdout.write
    for line in sys.stdin:
        line = line.strip()
        if not line or line.startswith("PULocationID"):
            continue

        parts = line.split(",")
        if len(parts) != 5:
            continue

        try:
            pu_id = int(parts[0])
            fare = float(parts[1])
            dist = float(parts[2])
            tip = float(parts[3])
            total = float(parts[4])
        except ValueError:
            continue

        # Defensive checks: valid NYC zone, positive distance <= 100, non-negative fares, finite floats
        if pu_id < 1 or pu_id > 265:
            continue
        if dist <= 0.0 or dist > 100.0 or fare < 0.0 or total < 0.0:
            continue
        # Fast finite check without importing math: x - x == 0.0 is False for NaN and +/-Inf
        if (fare - fare) != 0.0 or (dist - dist) != 0.0 or (tip - tip) != 0.0 or (total - total) != 0.0:
            continue

        write(f"{pu_id}\t1,{fare},{dist},{tip},{total}\n")


if __name__ == "__main__":
    main()
