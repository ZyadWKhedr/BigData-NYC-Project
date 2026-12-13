#!/usr/bin/env python3
"""
Correctness Verification Script for Hadoop MapReduce Outputs (Person 4).

Computes exact reference aggregations from the same CSV dataset using Pandas
(streaming in chunks to keep RAM usage low) and compares every PULocationID
against the Hadoop MapReduce reducer output TSV.

Verification thresholds:
  - Zone keys:     exact set match
  - trip_count:    exact integer match (diff == 0)
  - total_revenue: abs diff <= 1e-2 (default)
  - avg_fare, avg_distance, avg_tip: abs diff <= 1e-4 (default)

Usage:
  .venv/bin/python mapreduce/verify_correctness.py \
      --csv data/csv/trips_1m.csv \
      --mr-output logs/mr_output_1m_with_combiner.tsv
"""

import argparse
import json
import sys
from pathlib import Path

import pandas as pd


def load_mr_output(mr_path: Path) -> pd.DataFrame:
    """Parse reducer TSV output: PULocationID\\ttrip_count,total_revenue,avg_fare,avg_distance,avg_tip."""
    rows = []
    with open(mr_path, "r", encoding="utf-8") as f:
        for line_num, line in enumerate(f, start=1):
            line = line.strip()
            if not line:
                continue
            parts = line.split("\t")
            if len(parts) != 2:
                raise ValueError(f"Malformed MR output at line {line_num}: {line!r}")
            pu_id = int(parts[0])
            vals = parts[1].split(",")
            if len(vals) != 5:
                raise ValueError(f"Expected 5 comma-separated metrics at line {line_num}: {line!r}")
            rows.append(
                {
                    "PULocationID": pu_id,
                    "mr_trip_count": int(vals[0]),
                    "mr_total_revenue": float(vals[1]),
                    "mr_avg_fare": float(vals[2]),
                    "mr_avg_distance": float(vals[3]),
                    "mr_avg_tip": float(vals[4]),
                }
            )
    return pd.DataFrame(rows).sort_values("PULocationID").reset_index(drop=True)


def compute_pandas_reference(csv_path: Path, max_rows: int | None = None, chunksize: int = 1_000_000) -> pd.DataFrame:
    """Compute ground-truth zone summary by streaming CSV chunks with Pandas."""
    accum: pd.DataFrame | None = None
    remaining = max_rows

    reader = pd.read_csv(
        csv_path,
        chunksize=chunksize,
        dtype={
            "PULocationID": "int32",
            "fare_amount": "float64",
            "trip_distance": "float64",
            "tip_amount": "float64",
            "total_amount": "float64",
        },
    )

    for chunk in reader:
        if remaining is not None:
            if remaining <= 0:
                break
            if len(chunk) > remaining:
                chunk = chunk.iloc[:remaining]
            remaining -= len(chunk)

        # Apply the same defensive validation as mapper.py
        valid = (
            chunk["PULocationID"].between(1, 265)
            & (chunk["trip_distance"] > 0.0)
            & (chunk["trip_distance"] <= 100.0)
            & (chunk["fare_amount"] >= 0.0)
            & (chunk["total_amount"] >= 0.0)
            & chunk["fare_amount"].notna()
            & chunk["trip_distance"].notna()
            & chunk["tip_amount"].notna()
            & chunk["total_amount"].notna()
        )
        chunk = chunk.loc[valid]

        grp = chunk.groupby("PULocationID", as_index=True).agg(
            pd_trip_count=("total_amount", "count"),
            pd_fare_sum=("fare_amount", "sum"),
            pd_dist_sum=("trip_distance", "sum"),
            pd_tip_sum=("tip_amount", "sum"),
            pd_total_revenue=("total_amount", "sum"),
        )

        if accum is None:
            accum = grp
        else:
            accum = accum.add(grp, fill_value=0)

    if accum is None:
        return pd.DataFrame(
            columns=["PULocationID", "pd_trip_count", "pd_total_revenue", "pd_avg_fare", "pd_avg_distance", "pd_avg_tip"]
        )

    accum["pd_trip_count"] = accum["pd_trip_count"].astype("int64")
    accum["pd_avg_fare"] = accum["pd_fare_sum"] / accum["pd_trip_count"]
    accum["pd_avg_distance"] = accum["pd_dist_sum"] / accum["pd_trip_count"]
    accum["pd_avg_tip"] = accum["pd_tip_sum"] / accum["pd_trip_count"]

    return (
        accum[["pd_trip_count", "pd_total_revenue", "pd_avg_fare", "pd_avg_distance", "pd_avg_tip"]]
        .reset_index()
        .sort_values("PULocationID")
        .reset_index(drop=True)
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify MapReduce zone summary against Pandas.")
    parser.add_argument("--csv", required=True, type=Path, help="Input CSV file path")
    parser.add_argument("--mr-output", required=True, type=Path, help="MapReduce output TSV file path")
    parser.add_argument("--max-rows", type=int, default=None, help="Optional row limit for sample tests")
    parser.add_argument("--sum-tol", type=float, default=1e-2, help="Tolerance for total_revenue (default: 1e-2)")
    parser.add_argument("--avg-tol", type=float, default=1e-4, help="Tolerance for averages (default: 1e-4)")
    parser.add_argument("--json-out", type=Path, default=None, help="Optional path to save JSON report")
    args = parser.parse_args()

    mr_df = load_mr_output(args.mr_output)
    pd_df = compute_pandas_reference(args.csv, max_rows=args.max_rows)

    mr_keys = set(mr_df["PULocationID"])
    pd_keys = set(pd_df["PULocationID"])
    keys_match = mr_keys == pd_keys

    merged = pd.merge(mr_df, pd_df, on="PULocationID", how="outer")

    max_count_diff = int((merged["mr_trip_count"] - merged["pd_trip_count"]).abs().max()) if keys_match else -1
    max_rev_diff = float((merged["mr_total_revenue"] - merged["pd_total_revenue"]).abs().max()) if keys_match else float("inf")
    max_fare_diff = float((merged["mr_avg_fare"] - merged["pd_avg_fare"]).abs().max()) if keys_match else float("inf")
    max_dist_diff = float((merged["mr_avg_distance"] - merged["pd_avg_distance"]).abs().max()) if keys_match else float("inf")
    max_tip_diff = float((merged["mr_avg_tip"] - merged["pd_avg_tip"]).abs().max()) if keys_match else float("inf")

    passed = (
        keys_match
        and max_count_diff == 0
        and max_rev_diff <= args.sum_tol
        and max_fare_diff <= args.avg_tol
        and max_dist_diff <= args.avg_tol
        and max_tip_diff <= args.avg_tol
    )

    report = {
        "csv": str(args.csv),
        "mr_output": str(args.mr_output),
        "max_rows": args.max_rows,
        "zones_mr": len(mr_keys),
        "zones_pandas": len(pd_keys),
        "keys_exact_match": keys_match,
        "total_trips_mr": int(mr_df["mr_trip_count"].sum()),
        "total_trips_pandas": int(pd_df["pd_trip_count"].sum()),
        "max_abs_diff": {
            "trip_count": max_count_diff,
            "total_revenue": round(max_rev_diff, 8),
            "avg_fare": round(max_fare_diff, 8),
            "avg_distance": round(max_dist_diff, 8),
            "avg_tip": round(max_tip_diff, 8),
        },
        "tolerances": {"trip_count": 0, "total_revenue": args.sum_tol, "averages": args.avg_tol},
        "status": "PASS" if passed else "FAIL",
    }

    print("=== MAPREDUCE CORRECTNESS VERIFICATION ===")
    print(f"Input CSV          : {args.csv} (max_rows={args.max_rows or 'ALL'})")
    print(f"MR Output          : {args.mr_output}")
    print(f"Zones Checked      : MR={len(mr_keys)} | Pandas={len(pd_keys)} | Exact Match={keys_match}")
    print(f"Total Trips        : MR={report['total_trips_mr']:,} | Pandas={report['total_trips_pandas']:,}")
    print(f"Max Diff trip_count: {max_count_diff} (required: == 0)")
    print(f"Max Diff revenue   : {max_rev_diff:.6f} (tol: <= {args.sum_tol})")
    print(f"Max Diff avg_fare  : {max_fare_diff:.6f} (tol: <= {args.avg_tol})")
    print(f"Max Diff avg_dist  : {max_dist_diff:.6f} (tol: <= {args.avg_tol})")
    print(f"Max Diff avg_tip   : {max_tip_diff:.6f} (tol: <= {args.avg_tol})")
    print(f"STATUS             : {report['status']}")

    if passed:
        top5 = mr_df.sort_values("mr_trip_count", ascending=False).head(5)
        print("\nTop 5 Zones by Trip Count:")
        print(top5.to_string(index=False))

    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print(f"\nSaved verification report to: {args.json_out}")

    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
