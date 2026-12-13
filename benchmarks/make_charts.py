"""Build the comparison charts for the report from benchmarks.csv.

Usage (from the repository root):

    .venv\\Scripts\\python.exe -m benchmarks.make_charts
"""

from __future__ import annotations

import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from benchmarks.common import CHART_DIR, RESULTS_DIR  # noqa: E402

RESULTS_CSV = RESULTS_DIR / "benchmarks.csv"
ENGINE_COLORS = {"pandas": "#1f77b4", "rdd": "#d62728"}


def _median(results: pd.DataFrame) -> pd.DataFrame:
    grouped = results.groupby(["months", "engine"], as_index=False).agg(
        median_s=("total_s", "median"),
        min_s=("total_s", "min"),
        max_s=("total_s", "max"),
        rows=("input_rows", "first"),
    )
    return grouped.sort_values(["months", "engine"])


def chart_time_vs_size(median: pd.DataFrame) -> None:
    fig, ax = plt.subplots(figsize=(8, 5))
    for engine, frame in median.groupby("engine"):
        frame = frame.sort_values("rows")
        ax.plot(frame["rows"], frame["median_s"], marker="o", linewidth=2,
                color=ENGINE_COLORS.get(engine), label=engine.upper())
        for _, row in frame.iterrows():
            ax.annotate(f"{row['median_s']:.1f}s", (row["rows"], row["median_s"]),
                        textcoords="offset points", xytext=(0, 8),
                        ha="center", fontsize=8)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("Input size (rows, log scale)")
    ax.set_ylabel("Median total execution time (s, log scale)")
    ax.set_title("Pandas vs PySpark RDD: execution time vs input size")
    ax.grid(True, which="both", alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(CHART_DIR / "time_vs_size.png", dpi=150)
    plt.close(fig)


def chart_grouped_bars(median: pd.DataFrame) -> None:
    pivot = median.pivot(index="months", columns="engine", values="median_s")
    ax = pivot.plot(kind="bar", figsize=(8, 5), color=[
        ENGINE_COLORS.get(column, "#777777") for column in pivot.columns
    ])
    ax.set_xlabel("Input size (cumulative months of 2024)")
    ax.set_ylabel("Median total execution time (s)")
    ax.set_title("Median execution time per input size")
    ax.grid(True, axis="y", alpha=0.3)
    ax.legend(title="Engine")
    for container in ax.containers:
        ax.bar_label(container, fmt="%.1fs", fontsize=8, padding=2)
    ax.figure.tight_layout()
    ax.figure.savefig(CHART_DIR / "grouped_bars.png", dpi=150)
    plt.close(ax.figure)


def chart_phase_breakdown(results: pd.DataFrame) -> None:
    medians = results.groupby(["months", "engine"], as_index=False).median(numeric_only=True)
    labels = sorted(medians["months"].unique())
    width = 0.38
    positions = range(len(labels))

    fig, ax = plt.subplots(figsize=(9, 5))
    pandas_median = medians[medians["engine"] == "pandas"].set_index("months")
    rdd_median = medians[medians["engine"] == "rdd"].set_index("months")

    pandas_bottom = [0.0] * len(labels)
    rdd_bottom = [0.0] * len(labels)

    pandas_parts = [
        ("read_s", "Pandas read", "#1f77b4"),
        ("clean_s", "Pandas clean/derive", "#6baed6"),
        ("aggregate_s", "Pandas group-by", "#c6dbef"),
    ]
    rdd_parts = [
        ("plan_s", "Spark plan", "#f4a6a6"),
        ("job_s", "Spark RDD job (read+compute)", "#d62728"),
    ]

    for column, label, color in pandas_parts:
        values = [float(pandas_median.loc[m, column]) if m in pandas_median.index else 0.0
                  for m in labels]
        ax.bar([p - width / 2 for p in positions], values, width,
               bottom=pandas_bottom, label=label, color=color)
        pandas_bottom = [bottom + value for bottom, value in zip(pandas_bottom, values)]

    for column, label, color in rdd_parts:
        values = [float(rdd_median.loc[m, column]) if m in rdd_median.index else 0.0
                  for m in labels]
        ax.bar([p + width / 2 for p in positions], values, width,
               bottom=rdd_bottom, label=label, color=color)
        rdd_bottom = [bottom + value for bottom, value in zip(rdd_bottom, values)]

    ax.set_xticks(list(positions))
    ax.set_xticklabels([f"{m} month(s)" for m in labels])
    ax.set_ylabel("Median time (s)")
    ax.set_title("Where the time goes (median of measured runs)")
    ax.grid(True, axis="y", alpha=0.3)
    ax.legend(fontsize=8, ncol=2)
    fig.tight_layout()
    fig.savefig(CHART_DIR / "phase_breakdown.png", dpi=150)
    plt.close(fig)


def chart_speedup(median: pd.DataFrame) -> None:
    pivot = median.pivot(index="months", columns="engine", values="median_s")
    if not {"pandas", "rdd"}.issubset(pivot.columns):
        return
    ratio = (pivot["pandas"] / pivot["rdd"]).sort_index()
    ax = ratio.plot(kind="bar", figsize=(7, 4.5), color="#2ca02c")
    ax.axhline(1.0, color="black", linewidth=1, linestyle="--")
    ax.set_xlabel("Input size (cumulative months of 2024)")
    ax.set_ylabel("Pandas time / RDD time")
    ax.set_title("Speed ratio (>1 means Spark RDD is faster)")
    ax.grid(True, axis="y", alpha=0.3)
    for container in ax.containers:
        ax.bar_label(container, fmt="%.2fx", fontsize=9, padding=2)
    ax.figure.tight_layout()
    ax.figure.savefig(CHART_DIR / "speedup.png", dpi=150)
    plt.close(ax.figure)


def main() -> int:
    if not RESULTS_CSV.exists():
        raise FileNotFoundError(
            f"{RESULTS_CSV} not found - run benchmarks.run_benchmarks first"
        )
    results = pd.read_csv(RESULTS_CSV, usecols=[
        "engine", "months", "input_rows", "total_s", "read_s", "clean_s",
        "aggregate_s", "plan_s", "job_s",
    ])
    median = _median(results)

    chart_time_vs_size(median)
    chart_grouped_bars(median)
    chart_phase_breakdown(results)
    chart_speedup(median)

    median.to_csv(RESULTS_DIR / "summary_median.csv", index=False)
    print(f"charts written to {CHART_DIR}")
    print(median.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
