"""Render the release charts from the archived paired qualification JSONL."""

import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[3]
RAW = Path(__file__).parent / "results/performance-qualification"
OUTPUT = ROOT / "docs/images"
SCALES = (10, 30, 50)
BLUE, TEAL, SLATE = "#2459ad", "#087c75", "#58697e"


def records(scale):
    return [
        json.loads(line) for line in (RAW / str(scale) / "paired.jsonl").read_text().splitlines()
    ]


def etl(scale, case):
    return [
        row
        for row in records(scale)
        if row["kind"] == "etl" and row["case"] == f"{case}_full_attach" and not row["failed"]
    ]


def style(axis):
    for edge in ("top", "right", "left"):
        axis.spines[edge].set_visible(False)
    axis.spines["bottom"].set_color("#cbd5e1")
    axis.tick_params(length=0)
    axis.set_axisbelow(True)
    axis.grid(axis="y", color="#e2e8f0", linewidth=0.8)


def publication_chart():
    fig, axes = plt.subplots(1, 3, figsize=(11.2, 3.95), layout="constrained")
    fig.suptitle("Full refresh on physical PostgreSQL heaps", fontweight="bold", fontsize=17)
    for axis, (title, unit, metric) in zip(
        axes,
        (
            ("Full ETL", "Median seconds", lambda runs: median(r["seconds"] for r in runs)),
            (
                "Publication",
                "Median seconds",
                lambda runs: median(r["publish_after_last_quality_seconds"] for r in runs),
            ),
            (
                "Sampled spill",
                "Peak GiB",
                lambda runs: max(r["sampled_file_peak_bytes"]["spill"] for r in runs) / 2**30,
            ),
        ),
        strict=True,
    ):
        for case, offset, color, hatch in (
            ("baseline", -0.19, BLUE, "//"),
            ("optimized", 0.19, TEAL, ""),
        ):
            values = [metric(etl(n, case)) for n in SCALES]
            bars = axis.bar(
                [i + offset for i in range(3)],
                values,
                width=0.36,
                color=color,
                edgecolor=color,
                hatch=hatch,
                label=case.capitalize(),
            )
            axis.bar_label(bars, labels=[f"{v:.1f}" if v else "0" for v in values], padding=4)
        style(axis)
        axis.set(title=title, ylabel=unit, xticks=range(3), xticklabels=["10M", "30M", "50M"])
        axis.margins(y=0.2)
    axes[0].legend(loc="upper left", frameon=False)
    fig.savefig(OUTPUT / "paired-etl.png", dpi=160, facecolor="white")
    plt.close(fig)


def analytical_chart():
    data = records(50)
    queries = ["count", "filtered", "grouped", "distinct", "joined_daily"]
    labels = ["COUNT", "Filtered aggregate", "Grouped aggregate", "Exact distinct", "Joined daily"]
    constrained = {
        r["query"]: r["median_s"]
        for r in data
        if r["kind"] == "query" and r["engine"] == "postgres"
    }
    native = {
        r["query"]: r["median_s"] for r in data if r["kind"] == "query" and r["engine"] == "duckdb"
    }
    parallel = {r["query"]: r["seconds"] for r in data if r["kind"] == "postgres_parallel"}
    fig, axis = plt.subplots(figsize=(10.5, 4.6), layout="constrained")
    axis.set_title("On-demand analytics · 50M physical facts", fontweight="bold", fontsize=16)
    for results, offset, color, marker, label in (
        (constrained, -0.22, SLATE, "s", "PostgreSQL constrained"),
        (parallel, 0, BLUE, "D", "PostgreSQL parallel-enabled"),
        (native, 0.22, TEAL, "o", "DuckDB"),
    ):
        values = [results[q] for q in queries]
        heights = [i + offset for i in range(len(queries))]
        axis.scatter(values, heights, color=color, marker=marker, s=44, label=label)
        for v, y in zip(values, heights, strict=True):
            axis.annotate(
                f"{v:.3f}" if v < 1 else f"{v:.2f}",
                (v, y),
                xytext=(6, 0),
                textcoords="offset points",
                va="center",
                fontsize=8,
            )
    style(axis)
    axis.set(
        xscale="log",
        xlim=(0.001, 420),
        yticks=range(len(queries)),
        yticklabels=labels,
        xlabel="Elapsed seconds · logarithmic scale",
    )
    axis.invert_yaxis()
    axis.grid(axis="x", color="#e2e8f0", linewidth=0.8)
    axis.legend(loc="upper center", bbox_to_anchor=(0.5, -0.16), ncols=3, frameon=False)
    fig.savefig(OUTPUT / "paired-analytics-50m.png", dpi=160, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "text.color": "#17283b",
            "axes.labelcolor": "#334155",
            "xtick.color": "#334155",
            "ytick.color": "#334155",
        }
    )
    publication_chart()
    analytical_chart()
