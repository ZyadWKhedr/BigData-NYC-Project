#!/usr/bin/env python3
"""
Hadoop Streaming Reducer for NYC Yellow Taxi 2024 Zone Revenue & Trip Summary.

Input (sorted TSV via stdin, either directly from mapper or from combiner):
    PULocationID\tcount,fare_sum,dist_sum,tip_sum,total_sum

Output (TSV via stdout):
    PULocationID\ttrip_count,total_revenue,avg_fare,avg_distance,avg_tip

Design notes:
- Uses Python standard library only (sys).
- Works identically with or without combiner.py.
- Computes final averages and formats decimals (4 decimal places) ONLY at final output.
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
            if current_key is not None and count > 0:
                write(
                    f"{current_key}\t{count},{total_sum:.4f},"
                    f"{fare_sum / count:.4f},{dist_sum / count:.4f},{tip_sum / count:.4f}\n"
                )
            current_key = key
            count = c
            fare_sum = f
            dist_sum = d
            tip_sum = t
            total_sum = tot

    if current_key is not None and count > 0:
        write(
            f"{current_key}\t{count},{total_sum:.4f},"
            f"{fare_sum / count:.4f},{dist_sum / count:.4f},{tip_sum / count:.4f}\n"
        )


if __name__ == "__main__":
    main()
