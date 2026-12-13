"""Build report charts for the Hadoop MapReduce pipeline (Person 4).

Reads ``logs/mapreduce_benchmarks.csv`` and ``logs/mr_output_12m_with_combiner.tsv``
and writes charts under ``mapreduce/charts/``.
"""

from __future__ import annotations

from pathlib import Path
import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOGS_DIR = PROJECT_ROOT / "logs"
DATA_DIR = PROJECT_ROOT / "data"
CHART_DIR = Path(__file__).resolve().parent / "charts"


def chart_combiner_impact(df: pd.DataFrame) -> None:
    """Compare 1m MapReduce without vs with Combiner on runtime and shuffle."""
    sub = df[df["split"] == "1m"].set_index("combiner").loc[["no_combiner", "with_combiner"]]
    labels = ["Without Combiner", "With Combiner"]
    colors = ["#d62728", "#2ca02c"]

    fig, axes = plt.subplots(1, 2, figsize=(10.5, 4.5))

    bars0 = axes[0].bar(labels, sub["wall_time_sec"], color=colors, width=0.5)
    axes[0].bar_label(bars0, fmt="%.2f s", padding=3, fontsize=9)
    axes[0].set_ylabel("Wall-clock time (s)")
    axes[0].set_title("1M Execution Time (-13.9%)")
    axes[0].set_ylim(0, sub["wall_time_sec"].max() * 1.2)
    axes[0].grid(True, axis="y", alpha=0.3)

    shuffle_mb = sub["reduce_shuffle_bytes"] / (1024 ** 2)
    bars1 = axes[1].bar(labels, shuffle_mb, color=colors, width=0.5)
    axes[1].bar_label(
        bars1,
        labels=[f"{shuffle_mb.iloc[0]:.2f} MB", f"{sub['reduce_shuffle_bytes'].iloc[1] / 1024:.1f} KB"],
        padding=3,
        fontsize=9,
    )
    axes[1].set_ylabel("Reduce shuffle volume (MB)")
    axes[1].set_title("Reduce Shuffle Bytes (-99.96%)")
    axes[1].set_ylim(0, shuffle_mb.max() * 1.2)
    axes[1].grid(True, axis="y", alpha=0.3)

    fig.suptitle("Hadoop MapReduce Combiner Impact (trips_1m.csv — 2.87M trips)", fontsize=12)
    fig.tight_layout()
    fig.savefig(CHART_DIR / "combiner_impact.png", dpi=150)
    plt.close(fig)


def chart_scalability(df: pd.DataFrame) -> None:
    """Plot MapReduce wall-clock time and effective throughput across 1m..12m."""
    sub = df[df["combiner"] == "with_combiner"].copy()
    order = {"1m": 1, "3m": 3, "6m": 6, "12m": 12}
    sub["months"] = sub["split"].map(order)
    sub = sub.sort_values("months")
    sub["rows_m"] = sub["map_output_records"] / 1e6
    sub["throughput_k"] = (sub["map_output_records"] / sub["wall_time_sec"]) / 1e3

    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))

    axes[0].plot(sub["rows_m"], sub["wall_time_sec"], marker="o", linewidth=2, color="#1f77b4")
    for _, r in sub.iterrows():
        axes[0].annotate(
            f"{r['split']}: {r['wall_time_sec']:.1f}s",
            (r["rows_m"], r["wall_time_sec"]),
            textcoords="offset points",
            xytext=(0, 8),
            ha="center",
            fontsize=8,
        )
    axes[0].set_xlabel("Cleaned input records (millions)")
    axes[0].set_ylabel("Wall-clock time (s)")
    axes[0].set_title("Sub-Linear Execution Time Scaling")
    axes[0].set_ylim(0, sub["wall_time_sec"].max() * 1.2)
    axes[0].grid(True, alpha=0.3)

    bars = axes[1].bar(sub["split"], sub["throughput_k"], color="#2ca02c", width=0.55)
    axes[1].bar_label(bars, fmt="%.0f k/s", padding=3, fontsize=9)
    axes[1].set_xlabel("Cumulative dataset split")
    axes[1].set_ylabel("Effective throughput (thousand rows/s)")
    axes[1].set_title("Throughput Scaling Across Splits")
    axes[1].set_ylim(0, sub["throughput_k"].max() * 1.2)
    axes[1].grid(True, axis="y", alpha=0.3)

    fig.suptitle("Hadoop Streaming MapReduce Scalability (With Combiner)", fontsize=12)
    fig.tight_layout()
    fig.savefig(CHART_DIR / "mapreduce_scalability.png", dpi=150)
    plt.close(fig)


def chart_top_zones() -> None:
    """Plot Top 10 pickup zones by total revenue from full-year MapReduce output."""
    mr_path = LOGS_DIR / "mr_output_12m_with_combiner.tsv"
    rows = []
    with open(mr_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            pu_id, rest = line.split("\t")
            cnt, rev, fare, dist, tip = rest.split(",")
            rows.append(
                {
                    "PULocationID": int(pu_id),
                    "trip_count": int(cnt),
                    "total_revenue": float(rev),
                }
            )
    mr_df = pd.DataFrame(rows)

    lookup_path = DATA_DIR / "taxi_zone_lookup.csv"
    if lookup_path.exists():
        zones = pd.read_csv(lookup_path)[["LocationID", "Zone", "Borough"]]
        mr_df = mr_df.merge(zones, left_on="PULocationID", right_on="LocationID", how="left")
        mr_df["label"] = mr_df["Zone"].fillna("Zone " + mr_df["PULocationID"].astype(str))
    else:
        mr_df["label"] = "Zone " + mr_df["PULocationID"].astype(str)

    top10 = mr_df.sort_values("total_revenue", ascending=False).head(10).iloc[::-1]
    rev_m = top10["total_revenue"] / 1e6

    fig, ax = plt.subplots(figsize=(10, 5.2))
    bars = ax.barh(top10["label"], rev_m, color="#1f77b4")
    ax.bar_label(bars, fmt="$%.1fM", padding=4, fontsize=8.5)
    ax.set_xlabel("Total revenue (USD, millions)")
    ax.set_title("Top 10 NYC Taxi Pickup Zones by 2024 Revenue (Hadoop MapReduce Output)")
    ax.set_xlim(0, rev_m.max() * 1.18)
    ax.grid(True, axis="x", alpha=0.3)
    fig.tight_layout()
    fig.savefig(CHART_DIR / "top10_revenue_zones.png", dpi=150)
    plt.close(fig)


def main() -> None:
    CHART_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.read_csv(LOGS_DIR / "mapreduce_benchmarks.csv")
    chart_combiner_impact(df)
    chart_scalability(df)
    chart_top_zones()
    print(f"Saved MapReduce charts to {CHART_DIR}")


if __name__ == "__main__":
    main()
