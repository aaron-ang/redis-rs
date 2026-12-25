#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib"]
# ///
"""
Generate latency percentile chart from memtier_benchmark HDR histogram output.
Reproduces the chart from https://hdrhistogram.github.io/HdrHistogram/plotFiles.html

Usage:
    uv run benches/macro/plot_latency.py [--output FILE] FILE1 [FILE2 ...]
    # or just: ./benches/macro/plot_latency.py FILE1 [FILE2 ...]

Each FILE should be a .txt percentile distribution file produced by
memtier_benchmark --hdr-file-prefix. The format is:
    Value   Percentile   TotalCount   1/(1-Percentile)
"""

import argparse
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def parse_hdr_file(path):
    """Parse a memtier HDR percentile .txt file, return (percentiles, values)."""
    percentiles = []
    values = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith(("#", "Value")):
                continue
            parts = line.split()
            if len(parts) < 4:
                continue
            try:
                value = float(parts[0])
                percentile = float(parts[1])
                if percentile >= 1.0:
                    continue
                percentiles.append(percentile)
                values.append(value)
            except ValueError:
                continue
    return percentiles, values


def label_from_path(path):
    """Derive a run label from the file path."""
    base = os.path.basename(path)
    name = os.path.splitext(base)[0]
    for suffix in ("_FULL_RUN_1", "_GET_command_run_1", "_SET_command_run_1"):
        name = name.replace(suffix, "")
    return name


def split_label(label):
    """Split "redis-rs io-threads 5" into ("redis-rs", "--io-threads 5")."""
    name, sep, threads = label.partition(" io-threads ")
    return name, f"--io-threads {threads}" if sep else "1 thread"


# Categorical slots in fixed order: one color per server, the same in every panel.
SERVER_COLORS = [
    "#257de0",
    "#f47230",
    "#00b894",
    "#f2a600",
    "#ee7fac",
    "#008a17",
    "#6a4ce2",
    "#ec4647",
]
TEXT = "#191919"
TEXT_SECONDARY = "#666666"
GRID = "#e5e5e5"


def server_name(name):
    return "redis-rs" if name == "redis-rs" else name.replace("redis v", "Redis ")


def main():
    parser = argparse.ArgumentParser(description="Plot HDR latency percentile chart")
    parser.add_argument("files", nargs="+", help="HDR percentile .txt files")
    parser.add_argument(
        "-o",
        "--output",
        default="assets/latency.png",
        help="Output image path (default: assets/latency.png)",
    )
    parser.add_argument(
        "--title", default="Latency by Percentile Distribution", help="Chart title"
    )
    args = parser.parse_args()

    # One panel per thread setting, so each panel holds a pair to compare.
    runs = {}
    for path in args.files:
        percentiles, values = parse_hdr_file(path)
        if not percentiles:
            print(f"Warning: no data in {path}", file=sys.stderr)
            continue
        name, threads = split_label(label_from_path(path))
        runs.setdefault(threads, []).append((name, percentiles, values))
    if not runs:
        sys.exit("No data to plot")

    panels = sorted(runs, key=lambda t: (t != "1 thread", t))
    names = sorted({name for series in runs.values() for name, _, _ in series})
    names.sort(key=lambda n: n != "redis-rs")
    if len(names) > len(SERVER_COLORS):
        sys.exit(f"At most {len(SERVER_COLORS)} servers can be told apart")
    colors = dict(zip(names, SERVER_COLORS))

    plt.rcParams.update({"text.color": TEXT, "axes.labelcolor": TEXT})
    fig, axes = plt.subplots(
        1, len(panels), figsize=(6.5 * len(panels), 5.5), squeeze=False
    )
    percentile_ticks = [1, 10, 100, 1000, 10000, 100000]
    percentile_labels = ["0%", "90%", "99%", "99.9%", "99.99%", "99.999%"]

    for ax, threads in zip(axes[0], panels):
        for name, percentiles, values in sorted(
            runs[threads], key=lambda r: names.index(r[0])
        ):
            # X-axis: 1/(1-percentile), log scale, as on the HdrHistogram website.
            inv = [1.0 / (1.0 - p) for p in percentiles]
            ax.plot(
                inv, values, linewidth=2, color=colors[name], label=server_name(name)
            )
        ax.set_title(threads, fontsize=12, color=TEXT)
        ax.set_xscale("log")
        ax.set_xticks(percentile_ticks)
        ax.set_xticklabels(percentile_labels)
        ax.set_xticks([], minor=True)
        ax.set_xlim(left=1)
        ax.set_ylim(bottom=0)
        ax.set_xlabel("Percentile")
        ax.grid(axis="y", color=GRID, linewidth=1)
        ax.set_axisbelow(True)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        for side in ("left", "bottom"):
            ax.spines[side].set_color(GRID)
        ax.tick_params(colors=TEXT_SECONDARY, length=0)
    axes[0][0].set_ylabel("Latency (ms)")
    # One legend for every panel, as each may show a different set of servers.
    handles = {}
    for ax in axes[0]:
        for handle, label in zip(*ax.get_legend_handles_labels()):
            handles.setdefault(label, handle)
    axes[0][0].legend(handles.values(), handles.keys(), frameon=False, loc="upper left")

    fig.suptitle(args.title, fontsize=14, color=TEXT)
    fig.tight_layout()
    os.makedirs(os.path.dirname(args.output) or ".", exist_ok=True)
    fig.savefig(args.output, dpi=150, bbox_inches="tight", facecolor="white")
    print(f"Saved to {args.output}")


if __name__ == "__main__":
    main()
