"""Publish paired estimates and all block-level deadline differences from an audited cohort."""
import argparse
import json
import math
from pathlib import Path
from statistics import mean, median, stdev
from collections import Counter
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams["pdf.fonttype"] = 42

REGIMES={"resident-high":"Resident, high","cold-high":"Cold, high","cold-spare":"Cold, low"}
ARMS={"demand12":"Demand SQL","page":"Guarded page","hardened":"Always WAL","adaptive":"Adaptive"}
T975={1:12.7062,2:4.3027,3:3.1824,4:2.7764,5:2.5706,6:2.4469,7:2.3646,8:2.3060,9:2.2622,10:2.2281}


def series(rows,field,scale=1):
    return [r[field]/scale for r in rows if r.get(field) is not None]


def avg(rows,key,scale=1):
    values=series(rows,key,scale)
    return f"{mean(values):.2f}" if len(values)==len(rows) and values else "--"


def build(source,out):
    record=json.loads(source.read_text())
    if not record["counted"] or record["missing"]:
        raise ValueError("Await all scheduled outcomes and an explicit failed-attempt ledger")
    episodes=record["episodes"]
    if any(r["wrong"] or r["companion_wrong"] for r in episodes):
        raise ValueError("Investigate incorrect answers before drafting performance conclusions")
    cells=Counter((r["regime"],r["policy"]) for r in episodes)
    if any(cells[(r,p)]==0 for r in REGIMES for p in ARMS):
        raise ValueError("At least one comparison is absent")
    cols=[r'\begin{tabular}{@{}llrrrrrr@{}}\toprule',
          r'WAL and demand & Policy & $n$ & Timely (\%) & Companion (/s) & FG reads (MiB) & DB CPU (s) & Cache CPU (s) \\ \midrule']
    for regime,rname in REGIMES.items():
        for i,(arm,label) in enumerate(ARMS.items()):
            rows=[r for r in episodes if r["regime"]==regime and r["policy"]==arm]
            cols.append(' & '.join((rname if not i else '',label,str(len(rows)),avg(rows,'deadline_pct'),
                avg(rows,'companion_completed',5),avg(rows,'winner_disk_read_bytes',2**20),
                avg(rows,'winner_postgres_cpu_ns',1e9),avg(rows,'cache_jvm_cpu_ns',1e9)))+r' \\')
        cols.append(r'\addlinespace')
    cols.extend([r'\bottomrule\end{tabular}'])
    (out/'adaptive-results-table.tex').write_text('\n'.join(cols)+'\n')
    fig,axes=plt.subplots(1,3,figsize=(7,2.2),layout='constrained')
    sensitivity=[]
    report={}
    for axis,(regime,rname) in zip(axes,REGIMES.items()):
        rdata={}
        for y,(arm,label) in enumerate([("demand12","SQL"),("page","Page"),("hardened","WAL")]):
            cell=record["contrasts"][f"{regime}:adaptive-{arm}"]
            d=cell["deadline_pp"]["values"]
            assert len(d)==len(cell["blocks"])
            avgdiff=mean(d);width=T975[len(d)-1]*stdev(d)/math.sqrt(len(d))
            rdata[arm]=dict(mean=avgdiff,t95=[avgdiff-width,avgdiff+width],
                percentile=cell["deadline_pp"]["paired_bootstrap95"],sign=cell["deadline_pp"]["sign_p"],
                by_block=list(zip(cell["blocks"],d)))
            axis.plot(d,[y+.05*(idx%5-2) for idx in range(len(d))],"o",
                      markersize=3.4,alpha=.72,color="#296c8c")
            axis.errorbar(avgdiff,y,xerr=width,color="#a3462e",fmt="D",markersize=4,capsize=2)
            if arm=="demand12":
                sensitivity.append((rname,len(d),avgdiff,avgdiff-width,avgdiff+width,cell["deadline_pp"]["sign_p"]))
        axis.axvline(0,lw=.7,color="0.4",ls="--")
        axis.set_title(rname,fontsize=8)
        axis.set_yticks([0,1,2],["SQL","Page","WAL"] if regime=="resident-high" else ["","",""])
        axis.tick_params(labelsize=7)
        axis.set_ylim(-.45,2.45)
        axis.spines[['top','right']].set_visible(False)
        axis.grid(axis="x",lw=.4,alpha=.3)
        report[regime]=rdata
    axes[0].set_ylabel("Comparator",fontsize=8)
    fig.supxlabel("Adaptive minus comparator, timely foreground replies (percentage points)",fontsize=8)
    fig.savefig(out/'adaptive-blocks.pdf')
    (out/'adaptive-deadline-sensitivity.json').write_text(json.dumps(report,indent=2)+'\n')
    digest=dict(
        audited=len(episodes),skipped=record['failed'],
        completed=sum(r['completed'] for r in episodes),offered=sum(r['offered'] for r in episodes),
        decisions={regime:dict(Counter(r['selected'] for r in episodes if r['regime']==regime and r['policy']=='adaptive')) for regime in REGIMES},
        selection_ms={regime:[min(s),median(s),max(s)] for regime in REGIMES if (s:=[r['admission_s']*1000 for r in episodes if r['regime']==regime and r['policy']=='adaptive'])},
        adaptive_sql_deadline=sensitivity)
    (out/'adaptive-verified-summary.json').write_text(json.dumps(digest,indent=2)+'\n')


if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('score',type=Path)
    ap.add_argument('output',type=Path)
    args=ap.parse_args()
    build(args.score,args.output)
