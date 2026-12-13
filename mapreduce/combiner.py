#!/usr/bin/env python3
"""
Hadoop Streaming Combiner for NYC Yellow Taxi 2024 Zone Revenue & Trip Summary.

Input (sorted TSV via stdin from mapper):
    PULocationID\tcount,fare_sum,dist_sum,tip_sum,total_sum

Output (TSV via stdout to shuffle/reducer):
    PULocationID\tpartial_count,partial_fare_sum,partial_dist_sum,partial_tip_sum,partial_total_sum

Design notes:
- Uses Python standard library only (sys).
- Aggregates associative & commutative partial sums and counts ONLY (never computes averages).
- Preserves full floating-point precision (no rounding) so reducer results match
  without-combiner execution identically.
"""

import sys


def main() -> None:
    write = sys.stdout.write

    current_key = None
    count = 0
    fare_sum = 0.0
    dist_sum = 0.0
    tip_sum = 0.0
    total_sum = 0.0

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue

        tab_idx = line.find("\t")
        if tab_idx == -1:
            continue

        key = line[:tab_idx]
        vals = line[tab_idx + 1 :].split(",")
        if len(vals) != 5:
            continue

        try:
            c = int(vals[0])
            f = float(vals[1])
            d = float(vals[2])
            t = float(vals[3])
            tot = float(vals[4])
        except ValueError:
            continue

        if key == current_key:
            count += c
            fare_sum += f
            dist_sum += d
            tip_sum += t
            total_sum += tot
        else:
            if current_key is not None:
                write(f"{current_key}\t{count},{fare_sum},{dist_sum},{tip_sum},{total_sum}\n")
            current_key = key
            count = c
            fare_sum = f
            dist_sum = d
            tip_sum = t
            total_sum = tot

    if current_key is not None:
        write(f"{current_key}\t{count},{fare_sum},{dist_sum},{tip_sum},{total_sum}\n")


if __name__ == "__main__":
    main()
