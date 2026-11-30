import argparse
from pathlib import Path
import json
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

plt.rcParams["pdf.fonttype"] = 42

folder=Path(__file__).resolve().parent
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument("--input",type=Path,default=folder.parent/'results/primary-steady/20261130T161050292163Z/results.json',metavar="RESULTS_JSON")
parser.add_argument("--output",type=Path,default=folder/'primary-fills.pdf',metavar="PDF")
args=parser.parse_args()
report=args.input
data=json.loads(report.read_text())
fig,axes=plt.subplots(1,3,figsize=(7,2.17),layout='constrained')
for axis,side,metric,scale,label in zip(axes,('read','read','write'),('tps','p99_ms','tps'),(1000,1,1000),
 ('Fills (thousands/s)','Fill p99 (ms)','Writes (thousands/s)')):
    for center,clients,color in [(0,16,'#276780'),(2,64,'#9d4d2d')]:
        for block in range(1,5):
            values={r['arm']:r[side][metric]/scale for r in data if r['clients']==clients and r['block']==block}
            axis.plot([center,center+.72],[values['plain'],values['receipt']],marker='o',lw=1,markersize=3,
                      color=color,alpha=.78)
    axis.set_ylabel(label,fontsize=8)
    axis.set_xticks([0,.72,2,2.72],['Plain','Receipt','Plain','Receipt'])
    axis.set_xlabel('16 clients            64 clients',fontsize=7)
    axis.tick_params(labelsize=7)
    axis.spines[['top','right']].set_visible(False)
    axis.grid(axis='y',alpha=.3,lw=.5)
args.output.parent.mkdir(exist_ok=True,parents=True)
fig.savefig(args.output)
