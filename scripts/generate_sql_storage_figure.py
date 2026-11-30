"""Plot both physical promotions for every storage model and cold WAL size."""
import argparse
import json
from pathlib import Path
from statistics import mean

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams["pdf.fonttype"] = 42


def plot(root, output):
    sizes = (4, 16, 32, 64, 160)
    models = [
        ("shared-bytes", "Shared 10.5 MiB/s", "#a5492d", "o"),
        ("isolated-bytes", "10.5 MiB/s per device", "#246b91", "s"),
        ("shared-iops", "Shared 500 read IOPS", "#42754b", "^"),
    ]
    fig, (time_axis, sql_axis) = plt.subplots(1, 2, figsize=(7, 2.45), layout="constrained")
    for model, label, color, marker in models:
        trials = [[json.loads((root / f"{block}-{model}" / f"{size}.json").read_text())
                   for block in (1, 2)] for size in sizes]
        for axis, key in [(time_axis, "decoder_s"), (sql_axis, "timely")]:
            values = [[r[key] if key == "decoder_s" else 100 * r[key] / r["offered"]
                       for r in pair] for pair in trials]
            axis.plot(sizes, [mean(pair) for pair in values], color=color, marker=marker,
                      markersize=3.5, linewidth=1.2, label=label)
            for size, pair in zip(sizes, values):
                axis.vlines(size, min(pair), max(pair), color=color, linewidth=2.5)
    for axis in (time_axis, sql_axis):
        axis.tick_params(labelsize=7)
        axis.set_xticks([4, 32, 64, 160])
        axis.spines[["top", "right"]].set_visible(False)
        axis.set_xlabel("Cold WAL scanned (MiB)", fontsize=8)
        axis.grid(axis="y", alpha=.35, linewidth=.45)
    time_axis.set_ylabel("Decoder elapsed time (s)", fontsize=8)
    time_axis.legend(loc="upper left", fontsize=6.5, frameon=False)
    sql_axis.set_ylabel("SQL lookups within 75 ms (%)", fontsize=8)
    sql_axis.set_ylim(-4, 106)
    fig.savefig(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("observations", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    plot(args.observations, args.output)
