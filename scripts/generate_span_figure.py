"""Plot every actual decoder/probe replicate in the Linux storage ablation."""
import argparse
from pathlib import Path
import json
from statistics import mean
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

m=Path(__file__).resolve().parent
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument("--input",type=Path,default=m.parent/'results/tail-span-revision',metavar="TRACE_DIRECTORY")
parser.add_argument("--output",type=Path,default=m/'span-storage.pdf',metavar="PDF")
args=parser.parse_args()
root=args.input
meta=json.loads((root/'raw-sample/fixture.json').read_text())
rows=[json.loads(line) for line in (root/'observations.jsonl').read_text().splitlines()]
fig,axes=plt.subplots(1,2,figsize=(7,2.55),layout='constrained')
models=[('shared','Shared 10.5 MiB/s','#ad4b30','o'),('isolated','Two 10.5 MiB/s devices','#246b91','s'),('iops','Shared 500 IOPS','#42754b','^')]
for model,label,color,marker in models:
    sizes=(4,16,32,64,160)
    x=[(meta['cut']-meta['starts'][str(s)])/2**20 for s in sizes]
    for axis,metric in zip(axes,('decoder_s','timely_75ms')):
        vals=[[r[metric] * (100/256 if metric=='timely_75ms' else 1) for r in rows
               if r['model']==model and r['target_mib']==s] for s in sizes]
        y=[mean(v) for v in vals]
        axis.plot(x,y,color=color,linewidth=1.15,marker=marker,markersize=3,label=label)
        for pos,v in zip(x,vals):
            axis.vlines(pos,min(v),max(v),color=color,lw=2.7)
for a in axes:
    a.set_xticks([4,32,64,160])
    a.tick_params(labelsize=7,pad=1.5)
    a.spines[['top','right']].set_visible(False)
    a.grid(axis='y',lw=.4,alpha=.45)
    a.set_xlabel('Uncovered WAL (MiB)',fontsize=8)
axes[0].set_ylabel('Native decoder time (s)',fontsize=8)
axes[1].set_ylabel('Probes within 75 ms (%)',fontsize=8)
axes[1].set_ylim(-3,106)
axes[0].legend(fontsize=6.35,frameon=False,loc='upper left')
args.output.parent.mkdir(exist_ok=True,parents=True)
fig.savefig(args.output)
