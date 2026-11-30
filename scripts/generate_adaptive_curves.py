"""Rebuild foreground timing curves and primary contrasts from the scored campaign."""
import argparse
import csv
import json
from pathlib import Path
from statistics import mean
from bisect import bisect_right

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams["pdf.fonttype"] = 42


REGIMES = {"resident-high": "Resident, high", "cold-high": "Cold, high", "cold-spare": "Cold, low"}
POLICIES = {"demand12": ("Demand SQL", "#434343", "--"), "page": ("Guarded page", "#975522", "-."),
            "hardened": ("Always WAL", "#72559a", ":"), "adaptive": ("Adaptive", "#176b90", "-")}
METRICS = {"deadline_pp": "Deadline change (pp)", "companion_gain_pct": "Companion gain (\\%)",
           "winner_read_saving_pct": "FG read saving (\\%)"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("run", "score", "out"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    report = json.loads(args.score.read_text())
    if not report["counted"] or report["missing"]:
        raise ValueError("Need full ledger")
    fig, axes = plt.subplots(1, 3, figsize=(7, 2.25), layout="constrained", sharey=True)
    cuts = [i/10 for i in range(82)]
    for axis, (regime, name) in zip(axes, REGIMES.items()):
        for policy, (label, color, style) in POLICIES.items():
            records = [r for r in report["episodes"] if r["regime"] == regime and r["policy"] == policy]
            percentages = []
            for row in records:
                path = args.run / regime / f"{row['block']}-{policy}" / "offers.csv"
                times = []
                with path.open(newline="") as raw:
                    for request in csv.DictReader(raw):
                        finish = request["finished_s"]
                        if finish and float(finish) <= float(request["arrived_s"]) + .075:
                            times.append(float(finish))
                times.sort()
                assert len(times) == row["on_time"] and (not times or times[-1] < cuts[-1])
                percentages.append([100*bisect_right(times, t)/row["offered"] for t in cuts])
            axis.plot(cuts, [mean(v) for v in zip(*percentages)], label=label, color=color,
                      linestyle=style, linewidth=1.3 if policy == "adaptive" else 1)
        axis.set_title(name, fontsize=8.5)
        axis.axvspan(2, 7, zorder=-5, color=".94")
        axis.set_xticks([0, 2, 4, 6, 8])
        axis.tick_params(labelsize=7)
        axis.spines[["top", "right"]].set_visible(False)
        axis.grid(axis="y", linewidth=.4, alpha=.4)
    axes[0].set_ylabel("All offers answered on time (%)", fontsize=8)
    axes[0].legend(fontsize=5.8, loc="upper left", frameon=False)
    fig.supxlabel("Seconds after the crash request", fontsize=8)
    fig.savefig(args.out/"adaptive-curves.pdf")

    lines = [r"\begin{tabular}{@{}llrrrrr@{}}\toprule",
             r"WAL and demand & Paired metric & Mean & Bootstrap interval & Positive/all & At target/all & Sign $p$ \\ \midrule"]
    pairlines = [r"\begin{tabular}{@{}lrrrrrrrrrr@{}}\toprule",
                 r"Block & \multicolumn{3}{c}{Resident, high} && \multicolumn{3}{c}{Cold, high} && \multicolumn{2}{c}{Cold, low} \\",
                 r"& Deadline & Queries & Reads && Deadline & Queries & Reads && Deadline & Reads \\ \midrule"]
    grouped = {}
    for regime, name in REGIMES.items():
        cmp = report["contrasts"][f"{regime}:adaptive-demand12"]
        grouped[regime] = {m: dict(zip(cmp["blocks"],cmp[m]["values"],strict=True)) for m in METRICS}
        for i, (field, label) in enumerate(METRICS.items()):
            info = cmp[field]
            lo, hi = info["paired_bootstrap95"]
            gate = cmp["criteria"][field]["pairs_meeting"]
            cells = [name if i == 0 else "", label, f'{info["mean"]:+.2f}',
                     f"[{lo:+.2f}, {hi:+.2f}]", f'{info["positive"]}/{info["n"]}',
                     f'{gate}/{info["n"]}', f'{info["sign_p"]:.3f}']
            lines.append(" & ".join(cells) + r" \\")
        lines.append(r"\addlinespace")
    for block in report["contrasts"]["resident-high:adaptive-demand12"]["blocks"]:
        cells = [str(block)]
        for regime in REGIMES:
            if len(cells) > 1:
                cells.append("")
            metrics = METRICS if regime != "cold-spare" else ("deadline_pp", "winner_read_saving_pct")
            cells.extend(f"{grouped[regime][m][block]:+.2f}" for m in metrics)
        pairlines.append(" & ".join(cells) + r" \\")
    for name, data in [("adaptive-pair-summary.tex", lines), ("adaptive-block-table.tex", pairlines)]:
        (args.out/name).write_text("\n".join(data+[r"\bottomrule\end{tabular}"])+"\n")


if __name__ == "__main__":
    main()
