#!/usr/bin/env python3
"""
Memory-efficient month-by-month preprocessor for Hadoop MapReduce (Person 4).

Reads each monthly 2024 NYC Yellow Taxi Parquet file individually, applies the
exact cleaning rules used by Person 3 (04_exploratory_data_analysis.ipynb):
  - 0 < trip_seconds <= 86400
  - 0 < trip_distance <= 100
  - fare_amount >= 0 and total_amount >= 0
  - 1 <= PULocationID <= 265 and 1 <= DOLocationID <= 265
  - year(tpep_pickup_datetime) == 2024
  - exact duplicate removal (all 19 columns)

Exports ONLY the 5 analytical-task columns:
  PULocationID,fare_amount,trip_distance,tip_amount,total_amount

Produces 4 scalability CSV files in one streaming pass:
  - trips_1m.csv  (Month 01)
  - trips_3m.csv  (Months 01-03)
  - trips_6m.csv  (Months 01-06)
  - trips_12m.csv (Months 01-12)
"""

import gc
import json
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
CSV_DIR = DATA_DIR / "csv"

TASK_COLUMNS = [
    "PULocationID",
    "fare_amount",
    "trip_distance",
    "tip_amount",
    "total_amount",
]

SPLITS = {
    "1m": (1, CSV_DIR / "trips_1m.csv"),
    "3m": (3, CSV_DIR / "trips_3m.csv"),
    "6m": (6, CSV_DIR / "trips_6m.csv"),
    "12m": (12, CSV_DIR / "trips_12m.csv"),
}


def clean_month(df: pd.DataFrame) -> tuple[pd.DataFrame, int, int]:
    """Apply Person 3's exact cleaning rules to a single month DataFrame."""
    raw_count = len(df)

    # 1. Compute trip duration in seconds (matches Spark unix_timestamp diff)
    trip_seconds = (
        df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]
    ).dt.total_seconds()

    # 2. Apply exact Person 3 validity filters
    valid_mask = (
        df["tpep_pickup_datetime"].notna()
        & df["tpep_dropoff_datetime"].notna()
        & (trip_seconds > 0)
        & (trip_seconds <= 86400)
        & df["trip_distance"].notna()
        & (df["trip_distance"] > 0)
        & (df["trip_distance"] <= 100)
        & df["fare_amount"].notna()
        & (df["fare_amount"] >= 0)
        & df["total_amount"].notna()
        & (df["total_amount"] >= 0)
        & df["tip_amount"].notna()
        & df["PULocationID"].between(1, 265)
        & df["DOLocationID"].between(1, 265)
        & (df["tpep_pickup_datetime"].dt.year == 2024)
    )

    filtered = df.loc[valid_mask]
    after_filter_count = len(filtered)
    invalid_removed = raw_count - after_filter_count

    # 3. Exact duplicate removal across all columns (within month)
    deduped = filtered.drop_duplicates()
    dups_removed = after_filter_count - len(deduped)

    # Keep only the 5 columns needed for the MapReduce analytical task
    out = deduped[TASK_COLUMNS].copy()
    out["PULocationID"] = out["PULocationID"].astype("int32")

    return out, invalid_removed, dups_removed


def main() -> None:
    CSV_DIR.mkdir(parents=True, exist_ok=True)

    parquet_files = sorted(DATA_DIR.glob("yellow_tripdata_2024-*.parquet"))
    if len(parquet_files) != 12:
        raise FileNotFoundError(
            f"Expected 12 monthly Parquet files in {DATA_DIR}, found {len(parquet_files)}"
        )

    # Remove any old outputs and initialize fresh CSV files with headers
    split_counts = {name: {"raw_rows": 0, "clean_rows": 0, "months": max_m} for name, (max_m, _) in SPLITS.items()}
    for _, (_, path) in SPLITS.items():
        with open(path, "w", encoding="utf-8") as f:
            f.write(",".join(TASK_COLUMNS) + "\n")

    monthly_stats = []
    total_raw = 0
    total_clean = 0
    total_invalid = 0
    total_dups = 0

    print(f"{'Month':<7} {'Raw Rows':>12} {'Invalid':>10} {'Dups':>6} {'Clean Rows':>12} {'Retain%':>8}")
    print("-" * 62)

    for idx, pfile in enumerate(parquet_files, start=1):
        # Read single monthly Parquet file
        table = pq.read_table(pfile)
        df = table.to_pandas()
        del table

        raw_rows = len(df)
        clean_df, invalid_removed, dups_removed = clean_month(df)
        del df

        clean_rows = len(clean_df)
        retain_pct = (clean_rows / raw_rows) * 100.0 if raw_rows else 0.0

        # Stream-append in 500k-row chunks to keep peak RAM very low
        target_paths = [
            (name, out_path)
            for name, (max_m, out_path) in SPLITS.items()
            if idx <= max_m
        ]
        chunk_size = 500_000
        open_files = [(name, open(out_path, "a", encoding="utf-8")) for name, out_path in target_paths]
        try:
            for start in range(0, clean_rows, chunk_size):
                csv_part = clean_df.iloc[start : start + chunk_size].to_csv(
                    index=False, header=False
                )
                for _, fh in open_files:
                    fh.write(csv_part)
        finally:
            for _, fh in open_files:
                fh.close()

        for name, _ in target_paths:
            split_counts[name]["raw_rows"] += raw_rows
            split_counts[name]["clean_rows"] += clean_rows

        del clean_df
        gc.collect()

        total_raw += raw_rows
        total_clean += clean_rows
        total_invalid += invalid_removed
        total_dups += dups_removed

        monthly_stats.append(
            {
                "month": f"{idx:02d}",
                "file": pfile.name,
                "raw_rows": raw_rows,
                "invalid_removed": invalid_removed,
                "dups_removed": dups_removed,
                "clean_rows": clean_rows,
                "retention_pct": round(retain_pct, 2),
            }
        )
        print(f"{idx:02d}      {raw_rows:>12,} {invalid_removed:>10,} {dups_removed:>6,} {clean_rows:>12,} {retain_pct:>7.2f}%")

    print("-" * 62)
    overall_retain = (total_clean / total_raw) * 100.0
    print(f"{'TOTAL':<7} {total_raw:>12,} {total_invalid:>10,} {total_dups:>6,} {total_clean:>12,} {overall_retain:>7.2f}%\n")

    print("Generated Scalability CSVs:")
    for name, (_, out_path) in SPLITS.items():
        size_mb = out_path.stat().st_size / (1024 * 1024)
        split_counts[name]["size_mb"] = round(size_mb, 2)
        split_counts[name]["size_bytes"] = out_path.stat().st_size
        split_counts[name]["file"] = out_path.name
        print(f"  - {out_path.name:<15} | {split_counts[name]['clean_rows']:>11,} clean rows | {size_mb:>7.2f} MB")

    stats_path = CSV_DIR / "dataset_stats.json"
    with open(stats_path, "w", encoding="utf-8") as f:
        json.dump(
            {
                "task_columns": TASK_COLUMNS,
                "totals": {
                    "raw_rows": total_raw,
                    "invalid_removed": total_invalid,
                    "dups_removed": total_dups,
                    "clean_rows": total_clean,
                    "retention_pct": round(overall_retain, 2),
                },
                "splits": split_counts,
                "monthly": monthly_stats,
            },
            f,
            indent=2,
        )
    print(f"\nSaved stats to {stats_path}")


if __name__ == "__main__":
    main()
