#!/usr/bin/env python3
"""Plot eager vs rendezvous throughput from the CSVs written by rank 0 of rdma_allreduce.

Usage: python3 plot_results.py <out.png> <eager.csv> <rndv.csv> [more.csv ...]

One chart: message size on x, throughput (message bytes / time per all-reduce) on y,
one line per CSV.
"""
import csv
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

SURFACE = "#fcfcfb"
TEXT_PRIMARY = "#0b0b0b"
TEXT_SECONDARY = "#52514e"
GRID = "#e4e3df"
COLORS = {"eager": "#eb6834", "rndv": "#2a78d6"}  # orange, blue
NAMES = {"eager": "Eager", "rndv": "Rendezvous"}


def human_size(b, _pos=None):
    b = int(b)
    if b >= 1 << 20:
        return f"{b >> 20}MB"
    if b >= 1 << 10:
        return f"{b >> 10}KB"
    return f"{b}B"


def load(path):
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        sys.exit(f"No rows in {path}")
    return {
        "protocol": rows[0]["protocol"],
        "num_nodes": int(rows[0]["num_nodes"]),
        "bytes": [int(r["bytes"]) for r in rows],
        "mbps": [float(r["throughput_MBps"]) for r in rows],
        "errors": sum(int(r["errors"]) for r in rows),
    }


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    png_path, runs = sys.argv[1], [load(p) for p in sys.argv[2:]]

    fig, ax = plt.subplots(figsize=(9, 5.4), facecolor=SURFACE)
    for d in runs:
        ax.plot(d["bytes"], d["mbps"], color=COLORS.get(d["protocol"], TEXT_SECONDARY),
                label=f"{NAMES.get(d['protocol'], d['protocol'])}, {d['num_nodes']} nodes",
                linewidth=2, marker="o", markersize=5, markeredgecolor=SURFACE, markeredgewidth=1.5)

    ax.set_facecolor(SURFACE)
    ax.set_xlabel("Message size", color=TEXT_SECONDARY)
    ax.set_ylabel("Throughput (MB/s)", color=TEXT_SECONDARY)
    ax.set_xscale("log", base=2)
    ax.xaxis.set_major_formatter(FuncFormatter(human_size))
    ax.set_ylim(bottom=0)
    ax.grid(True, which="major", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=TEXT_SECONDARY, labelsize=9)
    for label in ax.get_xticklabels():
        label.set_rotation(45)
        label.set_ha("right")
    leg = ax.legend(loc="upper left", frameon=False, fontsize=10)
    for t in leg.get_texts():
        t.set_color(TEXT_PRIMARY)

    errors = sum(d["errors"] for d in runs)
    status = "all results verified" if errors == 0 else f"{errors} WRONG ELEMENTS"
    fig.suptitle(f"RDMA ring all-reduce · eager vs rendezvous · int32 SUM · {status}",
                 x=0.01, ha="left", color=TEXT_PRIMARY, fontsize=13)
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    fig.savefig(png_path, dpi=150, facecolor=SURFACE)
    print(f"Saved {png_path}")


if __name__ == "__main__":
    main()
