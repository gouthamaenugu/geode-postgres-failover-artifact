"""Rebuild the operating-challenge figures and block diagnostics from released traces.

Usage: python generate_trace_revision.py RUN_DIRECTORY OUTPUT_DIRECTORY
Requires Python 3.10+ and matplotlib. The extracted review archive's run/ is supported.
"""
import argparse
import csv
import json
from collections import Counter, defaultdict
from itertools import groupby
from math import comb
from pathlib import Path
from statistics import mean, median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter, MultipleLocator

MIB = 2**20
BLOCKS = range(931, 935)
REGIMES = ("resident-high", "cold-high", "cold-spare")
COLORS = {"hardened": "#006785", "trusted": "#47999a", "page": "#9f511d",
          "demand12": "#332833", "demand4": "#94699a"}
STYLES = {"hardened": "-", "trusted": (0, (1, 1)), "page": (0, (4, 1.4)),
          "demand12": "-", "demand4": (0, (6, 2, 1, 2))}
LABELS = {"hardened": "Bound WAL", "trusted": "Original WAL", "page": "Guarded page",
          "demand12": "SQL 12 ms", "demand4": "SQL 4 ms"}


def load(path):
    return json.loads(path.read_text())


def read_episode(path):
    metrics = load(path / "metrics.json")
    topology = load(path / "topology.json")
    comp = load(path / "companion.json")
    data = load(path / "serving.json")
    oracle = load(path / "oracle.json")
    with (path / "offers.csv").open(newline="") as source:
        rows = list(csv.DictReader(source))
    resolved = [(float(r["finished_s"]), float(r["arrived_s"])) for r in rows if r["finished_s"]]
    assert all(json.loads(r["value_json"]) == oracle[r["key"]] for r in rows if r["finished_s"])
    timely = Counter(t for t, a in resolved if t <= a + .075)
    assert sum(timely.values()) == metrics["on_time"] and len(resolved) == metrics["completed"]
    assert len(rows) == metrics["offered"] and len(rows) - len(resolved) == metrics["expired"]
    batches = []
    for (end, group), batch in zip(groupby(resolved, key=lambda pair: pair[0]), data["batches"], strict=True):
        arrivals = [a for _, a in group]
        start = batch["started_s"]
        assert max(arrivals) <= start <= end
        batches.append((start, end))
    before = topology["resource_before_fault"]
    points = [before, *comp["resource_points"], comp["resource_after_service"]]
    device = [(s["time_s"] - comp["clock_origin"], (s["host_device_read_bytes"] -
               before["host_device_read_bytes"]) / MIB) for s in points]
    assert all(t0 <= t1 and b0 <= b1 for (t0,b0),(t1,b1) in zip(device,device[1:]))
    fg = comp["resource_at_foreground_finish"]
    diag = {"offered":len(rows), "completed":len(resolved), "on_time":sum(timely.values()),
            "expired":metrics["expired"], "service_s":metrics["service_started_s"],
            "activation_s":metrics["activated_s"], "batch_count":len(batches),
            "pre2_slow_batches":sum(start < 2 and end-start > .075 for start,end in batches),
            "pre2_slowest_ms":max((end-start)*1000 for start,end in batches if start<2),
            "first_batch_ms":1000*(batches[0][1]-batches[0][0]),
            "first_reply_s":batches[0][1], "backend_read_s":metrics["source_backend_read_ms"]/1000,
            "timely_before2":sum(n for t,n in timely.items() if t<2),
            "timely_2to7":sum(n for t,n in timely.items() if 2<=t<7),
            "timely_after7":sum(n for t,n in timely.items() if t>=7),
            "batches_2to7":sum(2<=end<7 for _,end in batches),
            "foreground_snapshot_s":fg["time_s"]-comp["clock_origin"],
            "device_foreground_mib":(fg["host_device_read_bytes"]-before["host_device_read_bytes"])/MIB,
            "device_drain_mib":device[-1][1], "drain_s":device[-1][0]}
    native = []
    sidecars = list(path.glob("wal-io-*.json"))
    if metrics["policy"] in ("hardened","trusted"):
        (sidecar,) = sidecars
        s = load(sidecar)
        bg = load(path / "background.json")
        (attempt,) = load(path / "decoded-attempts.json")
        capture = attempt["capture"]
        assert (s["floor"],s["cut"]) == (capture["floor"],capture["end"])
        assert bg["binding"]["floor"] + bg["staging"]["covered_lsn_bytes"] == s["floor"]
        tags = defaultdict(set)
        for block in capture["blocks"]:
            tags[block["start"]].add(block["relation"])
        record_lengths = Counter()
        for record in capture["records"]:
            kind = (record["rmgr"], record["type"], tuple(sorted(tags[record["start"]])))
            record_lengths[kind] += record["end"] - record["start"]
        heap = (bg["binding"]["relation"],)
        origin = comp["clock_origin"]
        start = s["start_ns"] / 1e9 - origin
        stop = s["end_ns"] / 1e9 - origin
        charged = (s["proc_read_after"] - s["proc_read_before"])/MIB
        native = [(start, 0)]
        for point in comp["resource_points"]:
            for r in point["native"]["readers"]:
                if r["pid"] == s["pid"] and s["start_ns"] <= r["before_ns"] <= r["after_ns"] <= s["end_ns"]:
                    time_s = (r["before_ns"]+r["after_ns"])/2e9-origin
                    native.append((time_s,(r["read_bytes"]-s["proc_read_before"])/MIB))
        native.append((stop,charged))
        assert all(t0 <= t1 and b0 <= b1 for (t0,b0),(t1,b1) in zip(native,native[1:]))
        diag.update(prefix_mib=bg["staging"]["covered_lsn_bytes"]/MIB,
                    tail_mib=(s["cut"]-s["floor"])/MIB,
                    hint_fpi_target_mib=record_lengths["XLOG","FPI_FOR_HINT",heap]/MIB,
                    lock_target_mib=record_lengths["Heap","LOCK",heap]/MIB,
                    btree_insert_leaf_mib=sum(v for (rmgr,op,_),v in record_lengths.items()
                                              if (rmgr,op)==("Btree","INSERT_LEAF"))/MIB,
                    native_request_mib=capture["read_bytes"]/MIB, native_charged_mib=charged,
                    native_start_s=start, native_end_s=stop,publication_s=bg["result"]["published_s"],
                    native_resident_pages=s["range_resident"],native_survey_pages=s["range_pages"])
        if (path / "wal-conditioning.json").exists():
            condition = load(path / "wal-conditioning.json")
            seg_size = condition["segment_size"]
            diag.update(condition_files=len(condition["segments"]),
                        receipt_to_cut_mib=(s["cut"]-condition["floor"])/MIB,
                        tail_files=(s["cut"]-1)//seg_size-s["floor"]//seg_size+1)
    else:
        assert not sidecars
    return {"timely":timely, "device":device, "native":native, "diagnostics":diag}


def axis_style(ax):
    ax.tick_params(length=2.5, width=.55, pad=2.5)
    ax.spines[["right", "top"]].set_visible(False)
    ax.grid(axis="y", color="#dadde0", linewidth=.5)
    ax.set_axisbelow(True)


def completion_plot(episodes, out):
    fig, axes = plt.subplots(1, 3, figsize=(7.15, 2.4))
    fig.subplots_adjust(left=.084,right=.994,bottom=.32,top=.88,wspace=.38)
    for ax, regime, title in zip(axes, REGIMES, ("(a) Resident, high", "(b) Cold, high", "(c) Cold, low")):
        ax.axvspan(2,7, color="#eef1f2", lw=0)
        for arm in ("demand12","demand4","page","trusted","hardened"):
            runs = [v for (r,b,a),v in episodes.items() if r==regime and a==arm]
            if not runs:
                continue
            assert len(runs)==4
            merged = sum((v["timely"] for v in runs), Counter())
            times, values = [0], [0]
            for time, count in sorted(merged.items()):
                times.append(time)
                values.append(values[-1]+count/4)
            times.append(8.075)
            values.append(values[-1])
            ax.step(times,values,where="post",color=COLORS[arm],ls=STYLES[arm],lw=1.3,
                    zorder=4 if arm=="hardened" else 2)
        ax.set(xlim=(0,8.1),xticks=(0,2,4,6,8),title=title)
        if regime == "cold-high":
            ax.text(3.32,650,"WAL: 1 of 160,000",color=COLORS["hardened"],fontsize=7.4)
        ymax = 22000 if regime!="cold-spare" else 1600
        ax.set_ylim(-ymax*.026, ymax)
        ax.yaxis.set_major_locator(MultipleLocator(5000 if regime!="cold-spare" else 400))
        if regime!="cold-spare":
            ax.yaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x/1000:g}k" if x else "0"))
        axis_style(ax)
    axes[0].set_ylabel("Timely replies per episode")
    fig.text(.53,.155,"Seconds after crash request",ha="center")
    handles = [Line2D([],[],color=COLORS[k],ls=STYLES[k],lw=1.7,label=v) for k,v in LABELS.items()]
    fig.legend(handles=handles,ncol=5,loc="lower center",frameon=False,fontsize=7,
               columnspacing=1.45,handlelength=2.4)
    fig.savefig(out/"trace-completions.pdf")
    plt.close(fig)


def io_plot(episodes, out):
    fig, axes = plt.subplots(1, 2, figsize=(7.15,2.25))
    fig.subplots_adjust(left=.08,right=.98,bottom=.29,top=.86,wspace=.37)
    ax = axes[0]
    ax.axvspan(2,7,color="#eef1f2",lw=0)
    for b in BLOCKS:
        for a in ("demand12","page","hardened"):
            row=episodes["cold-high",b,a]
            ax.plot(*zip(*row["device"]),color=COLORS[a],lw=.95,ls=STYLES[a])
            if a=="hardened":
                ax.plot(*zip(*row["native"]),color="#588352",ls=(0,(2,1.2)),lw=.95)
    ax.axvline(8,color=".45",lw=.65,ls=":")
    ax.set(xlim=(0,18),ylim=(-3,183),xticks=(0,4,8,12,16),yticks=(0,40,80,120,160),
           title="(a) Observed reads, cold high",xlabel="Seconds after crash request",ylabel="Cumulative reads (MiB)")
    axis_style(ax)
    ax = axes[1]
    for cap,color in [(3.5,"#90959b"),(10.5,COLORS["hardened"])]:
        ax.plot([0,180],[0,180/cap],color=color,lw=1.45)
        x=98 if cap==3.5 else 122
        ax.text(x,x/cap+2.0,f"{cap} MiB/s",color=color,fontsize=7.8,ha="center")
    ax.axhline(8,color=".4",lw=.8,ls="--")
    ax.text(4,9.6,"8 s horizon",color=".25",fontsize=7.8)
    ax.plot(160,160/10.5,marker="o",color=COLORS["hardened"],ms=4)
    ax.text(176,160/10.5+2.8,"15.24 s",ha="right",fontsize=7.7,color=COLORS["hardened"])
    ax.set(xlim=(0,180),ylim=(0,51),xticks=(0,40,80,120,160),yticks=(0,8,16,32,48),
           title="(b) Idealized scan time",xlabel="Bytes required from storage (MiB)",ylabel="Minimum transfer time (s)")
    axis_style(ax)
    handles=[Line2D([],[],color=COLORS[k],ls=STYLES[k],lw=1.4,label=t)
             for k,t in [("hardened","WAL arm, device"),("demand12","SQL 12 ms, device"),("page","Page arm, device")]]
    handles.append(Line2D([],[],color="#588352",ls=(0,(2,1.2)),lw=1.4,label="WAL reader alone"))
    fig.legend(handles=handles,ncol=4,loc="lower center",fontsize=7,frameon=False,columnspacing=1.5)
    fig.savefig(out/"trace-io-bound.pdf")
    plt.close(fig)


def paired_statistics(episodes):
    results = {}
    for regime in REGIMES:
        comparators = ("demand12","page","trusted") if regime=="resident-high" else ("demand12","page","demand4")
        for control in comparators:
            points = []
            for block in BLOCKS:
                def rate(arm):
                    d = episodes[regime,block,arm]["diagnostics"]
                    return 100*d["on_time"]/d["offered"]
                points.append(rate("hardened")-rate(control))
            nonzero = sum(p!=0 for p in points)
            minority = min(sum(p>0 for p in points),sum(p<0 for p in points))
            pvalue = min(1,2*sum(comb(nonzero,i) for i in range(minority+1))/2**nonzero)
            leave_one_out = [mean(points[:i]+points[i+1:]) for i in range(4)]
            results[f"{regime}/{control}"] = {"paired_deadline_pp":points,"mean_pp":mean(points),
                "min_leave_one_out_mean_pp":min(leave_one_out),"max_leave_one_out_mean_pp":max(leave_one_out),
                "exact_two_sided_sign_p":pvalue}
    return results


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run",type=Path)
    parser.add_argument("out",type=Path)
    args=parser.parse_args()
    args.out.mkdir(exist_ok=True,parents=True)
    episodes={}
    for regime in REGIMES:
        for p in sorted((args.run/regime).iterdir()):
            b,arm=p.name.split("-")
            episodes[regime,int(b),arm]=read_episode(p)
    assert len(episodes)==48
    report={"episodes":{f"{r}/{b}-{a}":v["diagnostics"] for (r,b,a),v in episodes.items()},
            "paired_deadlines":paired_statistics(episodes)}
    (args.out/"trace-diagnostics.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    plt.rcParams.update({"font.family":"DejaVu Sans","font.size":8,"axes.titlesize":9,
                         "axes.titleweight":"regular","axes.titlepad":6,"axes.linewidth":.58,
                         "xtick.labelsize":7.2,"ytick.labelsize":7.2,"pdf.fonttype":42})
    completion_plot(episodes,args.out)
    io_plot(episodes,args.out)


if __name__=="__main__":
    main()
