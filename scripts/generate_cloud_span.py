"""Plot measured end-to-end cold-tail comparisons from the controlled cloud cohort."""
import argparse
import json
from pathlib import Path
from statistics import mean
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams["pdf.fonttype"] = 42
POLICIES = {"demand12": ("Demand SQL", "#474747", "o"), "page": ("Guarded page", "#99562c", "s"),
            "hardened": ("Always WAL", "#71639a", "^"), "adaptive": ("Adaptive", "#176a87", "D")}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run",type=Path);parser.add_argument("output",type=Path)
    args = parser.parse_args()
    result=json.loads((args.run/"controlled-decision.json").read_bytes())
    assert result["profile"]=="bandwidth" and result["episodes"]==40 and not result["missing_or_failed"]
    fig, axes = plt.subplots(1,2,figsize=(7.1,2.35),layout="constrained")
    for arm,(label,color,symbol) in POLICIES.items():
        x=[];deadlines=[];companions=[]
        for target in (4,16,32,64,160):
            g=result["groups"][str(target)][arm]
            assert g["n"]==2 and g["wrong"]==0
            x.append(mean(g["actual_span_MiB"]))
            deadlines.append(100*g["median_foreground_on_time"])
            companions.append(g["median_companion_qps"])
            for branch in (args.run/f"span-{target}"/"cold-high").glob(f"*-{arm}"):
                met=json.loads((branch/"metrics.json").read_bytes())
                axis_x=json.loads((branch/"controlled-span.json").read_bytes())["actual_span_B"]/2**20
                axes[0].plot(axis_x,100*met["on_time"]/met["offered"],marker=symbol,
                             color=color,ms=3,mfc="none",lw=0,alpha=.65)
        for axis,y in zip(axes,[deadlines,companions]):
            axis.plot(x,y,marker=symbol,ms=3.4,linewidth=1.25,color=color,label=label)
    for axis in axes:
        axis.spines[["top","right"]].set_visible(False)
        axis.grid(axis="y",lw=.4,alpha=.35)
        axis.set_xticks([4,32,64,160]);axis.tick_params(labelsize=7)
        axis.set_xlabel("Measured uncovered WAL (MiB)",fontsize=8)
    axes[0].set_ylabel("Foreground within 75 ms (%)",fontsize=8)
    axes[1].set_ylabel("Companion completions/s",fontsize=8)
    axes[1].legend(fontsize=6,frameon=False)
    fig.savefig(args.output)


if __name__=="__main__":
    main()
