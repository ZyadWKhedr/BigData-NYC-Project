"""Build the three-way chart for the unified zone task (Person 4's task).

Reads ``benchmarks/results/three_way_comparison.csv`` produced by
``benchmarks.run_zone_benchmark`` and writes ``charts/zone_three_way.png``.

Usage (from the repository root):

    .venv\\Scripts\\python.exe -m benchmarks.make_zone_chart
"""

from __future__ import annotations

import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from benchmarks.common import CHART_DIR, RESULTS_DIR  # noqa: E402

COMPARISON_CSV = RESULTS_DIR / "three_way_comparison.csv"
COLORS = {"pandas_s": "#1f77b4", "rdd_s": "#d62728", "mapreduce_s": "#2ca02c"}
LABELS = {"pandas_s": "Pandas", "rdd_s": "PySpark RDD", "mapreduce_s": "Hadoop MapReduce"}


def main() -> int:
    if not COMPARISON_CSV.exists():
        raise FileNotFoundError(
            f"{COMPARISON_CSV} not found - run benchmarks.run_zone_benchmark first"
        )

    comparison = pd.read_csv(COMPARISON_CSV).set_index("months").sort_index()
    engines = [column for column in ("pandas_s", "rdd_s", "mapreduce_s")
               if column in comparison.columns]

    fig, ax = plt.subplots(figsize=(9, 5))
    comparison[engines].plot(
        kind="bar",
        ax=ax,
        color=[COLORS[column] for column in engines],
        width=0.78,
    )
    ax.set_yscale("log")
    ax.set_xlabel("Input size (cumulative months of 2024)")
    ax.set_ylabel("Median execution time (s, log scale)")
    ax.set_title("Unified zone task: Pandas vs PySpark RDD vs Hadoop MapReduce")
    ax.grid(True, axis="y", which="both", alpha=0.3)
    ax.legend([LABELS[column] for column in engines], title="Engine")

    for container, column in zip(ax.containers, engines):
        values = comparison[column].tolist()
        ax.bar_label(container, labels=[f"{value:.1f}s" for value in values],
                     fontsize=8, padding=2)

    fig.tight_layout()
    CHART_DIR.mkdir(parents=True, exist_ok=True)
    fig.savefig(CHART_DIR / "zone_three_way.png", dpi=150)
    plt.close(fig)

    print(f"chart written to {CHART_DIR / 'zone_three_way.png'}")
    print(comparison.to_string())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
