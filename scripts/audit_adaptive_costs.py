"""Bound missing outcomes and count measured service up to fixed times after the crash."""
import argparse
import csv
import json
from pathlib import Path
from statistics import mean


def audit(run):
    spec = json.loads((run/"protocol.json").read_bytes())
    cells = {}
    costs = {}
    for block, regime, arm in spec["schedule"]:
        folder = run/regime/f"{block}-{arm}"
        if not (folder/"metrics.json").is_file():
            assert (folder/"failure.txt").exists()
            continue
        m = json.loads((folder/"metrics.json").read_bytes())
        comp = json.loads((folder/"companion.json").read_bytes())
        before = json.loads((folder/"topology.json").read_bytes())["resource_before_fault"]
        after = comp["resource_after_service"]
        costs[(regime,arm,block)] = dict(
            device_MiB=(after["host_device_read_bytes"]-before["host_device_read_bytes"])/2**20,
            winner_cpu_s=(after["cpu"]["usage_usec"]-before["cpu"]["usage_usec"])/1e6,
            deadline=100*m["on_time"]/m["offered"])
        if regime != "resident-high" or arm not in ("adaptive","demand12"):
            continue
        fence_times = (1,2,4,8,8.075)
        series = {t:dict(timely=0, first=0) for t in fence_times}
        seen = set()
        with (folder/"offers.csv").open(newline="") as raw:
            for row in csv.DictReader(raw):
                if not row["finished_s"]:
                    continue
                end = float(row["finished_s"])
                timely = end <= float(row["arrived_s"]) + .075
                first = row["key"] not in seen and row["path"]=="certified"
                seen.add(row["key"])
                for t in fence_times:
                    if end<=t:
                        series[t]["timely"]+=timely
                        series[t]["first"]+=first
        assert series[8.075]["timely"]==m["on_time"] 
        cells[(block,arm)] = series
    assert len(costs)==118 and len(cells)==20
    means = {}
    for reg,arm,_ in sorted(costs):
        tag=f"{reg}/{arm}"
        if tag in means:
            continue
        rows=[v for (r,p,b),v in costs.items() if (r,p)==(reg,arm)]
        means[tag] = {k:mean(x[k] for x in rows) for k in ("device_MiB","winner_cpu_s")}
    bounds = {}
    for reg in ("cold-high","cold-spare"):
        diffs=[]
        for b in range(951,961):
            adaptive = costs[reg,"adaptive",b]["deadline"]
            control = costs.get((reg,"hardened",b))
            diffs.append([adaptive-control["deadline"]]*2 if control else [adaptive-100,adaptive])
        bounds[reg] = [mean(v) for v in zip(*diffs)]
    prefixes = {t:{p:{k:mean(row[t][k] for (b,a),row in cells.items() if a==p)
                      for k in ("timely","first")} for p in ("adaptive","demand12")}
                for t in (1,2,4,8,8.075)}
    return dict(costs=means,missing_deadline_bounds=bounds,observed_prefixes=prefixes,
                paired_prefixes={str(b):{p:cells[b,p] for p in ("adaptive","demand12")} for b in range(951,961)})


if __name__=="__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("run",type=Path)
    ap.add_argument("output",type=Path)
    args=ap.parse_args()
    args.output.write_text(json.dumps(audit(args.run),indent=2)+"\n")
