"""Cross-check three-host paired endpoints directly from offers, SQL, and process samples.

The checker uses the Python standard library and does not import study scorers.
An optional --partial report describes only completed episodes. An unqualified
run accounts for all scheduled assignments as scored episodes or archived failures.
"""
import argparse
from collections import Counter
import csv
import json
from math import comb, isclose
from pathlib import Path
from random import Random
from statistics import mean


def load(path):
    return json.loads(path.read_bytes())


def insist(ok, what):
    if not ok:
        raise ValueError(what)


def sample_delta(resources, component):
    def pids(sample):
        return {(r["pid"],r["start_abstime"],r["role"]):r for r in sample["processes"]
                if r["component"]==component}
    start=pids(resources["before"])
    end=pids(resources["after"])
    if start.keys()!=end.keys() or not start:
        return None
    return {k[2]:sum(sum(end[p][name]-start[p][name] for name in ("user_ns","system_ns"))
                      for p in start if p[2]==k[2]) for k in start}


def check_routes(folder, metrics, serving, oracle, memo):
    binding=load(folder/"background.json")["binding"]
    page=load(folder/"page.json")["page_lsns"] if (folder/"page.json").is_file() else {}
    expected={}
    seen_owners=set()
    for reply in serving["geode"]:
        insist(set(reply["keys"])==set(reply["result"]),"complete owner reply")
        insist(reply["epoch"]==metrics["epoch"],"requested recovery epoch")
        for key,result in reply["result"].items():
            insist(key not in seen_owners,"duplicate first owner lookup")
            seen_owners.add(key)
            insist(result["epoch"]==metrics["epoch"],"returned recovery epoch")
            if reply["mode"]=="certify":
                ok=result["certified"]
                value=result["value"]
            else:
                insist(reply["mode"]=="raw","owner mode")
                rec=result.get("receipt")
                ok=bool(rec and rec["origin"]==binding["origin"] and rec["relation"]==binding["relation"]
                        and rec["xmax"]==0 and binding["floor"]<=rec["lo"]<=rec["hi"]<=binding["replay_end"]
                        and 0<page.get(str(rec["block"]),0)<=rec["lo"])
                value=rec["value"] if rec else None
            if ok:
                insist(result["member"] in ("member-a","member-b") and value==oracle[key],"owner-certified value")
                expected[key]="certified"
    for group in serving["sql"]:
        for key in group:
            insist(key not in expected,"duplicate SQL first lookup or certified fallback")
            expected[key]="source"
    insist(expected==memo,"independent first-route and memo reconstruction")


def audit(folder,expected_epoch,expected_assignment):
    m=load(folder/"metrics.json")
    o=load(folder/"oracle.json")
    s=load(folder/"serving.json")
    comp=load(folder/"companion.json")
    resources=load(folder/"resources.json")
    topology=load(folder/"topology.json")
    block,regime,policy=m["block"],m["regime"],m["policy"]
    insist((block,regime,policy)==expected_assignment and m["epoch"]==expected_epoch,"episode assignment or recovery epoch")
    denominator=1600 if regime=="cold-spare" else 40000
    counts=Counter()
    memo={}
    previous_finish=-1
    batches=iter(s["batches"])
    routes=Counter()
    first_keys=set()
    with (folder/"offers.csv").open(newline="") as source:
        for row in csv.DictReader(source):
            idx=counts["offered"]
            counts["offered"]+=1
            t=float(row["arrived_s"])
            insist(abs(t-idx*8/denominator)<1e-8,"foreground offer clock")
            if not row["finished_s"]:
                insist(row["path"]=="expired","expiry classification")
                counts["expired"]+=1
                continue
            end=float(row["finished_s"])
            key=row["key"]
            value=json.loads(row["value_json"])
            insist(t<=end and o[key]==value,"foreground oracle or clock")
            if end!=previous_finish:
                batch=next(batches)
                insist(previous_finish<=batch["started_s"]<=end,"serial batch ordering")
                first_keys=set(batch["first"])
                counts["batches"]+=1
                previous_finish=end
            insist(key in batch["keys"],"batch membership")
            route=row["path"]
            if key not in memo:
                insist(key in first_keys,"first key missing from batch")
                memo[key]=route
                routes[route]+=1
            else:
                insist(route==memo[key],"answer memo changed route")
            counts["completed"]+=1
            counts["on_time"]+=end<=t+.075
    insist(next(batches,None) is None,"surplus serving batches")
    insist(counts["offered"]==denominator,"foreground denominator")
    for key in ("completed","expired","offered","on_time"):
        insist(counts[key]==m[key],f"foreground {key}")
    insist(m["wrong"]==0 and m["write_ok"] and m["target_fence"],"fence, probe or oracle")
    completed=0
    for worker in comp["workers"]:
        lane=worker["worker"]
        rate=1 if regime=="cold-spare" else 128
        insist(worker["offered"]==5*rate,"companion lane offer denominator")
        for index,q in enumerate(worker["requests"]):
            keys=[1+lane*65536+(40503*(16*index+j)+1009*block+8191*lane)%65536 for j in range(16)]
            insist(q["number"]==index and q["count"]==16 and q["sum"]==sum(keys) and q["bytes"]==8192,
                   "companion oracle")
            insist(q["arrival"]==2+index/rate and q["arrival"]<=q["start"]<=q["end"],"companion clock")
            completed+=q["end"]<=7
    triple=m["three_host"]
    machines={triple[k+"_machine_sha256"] for k in ("cache","primary","winner")}
    insist(len(machines)==3,"three distinct machine observations")
    jvms=sample_delta(resources,"geode")
    insist(jvms is not None and set(jvms)=={"gateway","locator","member-a","member-b"},"JVM process census")
    insist(sum(jvms.values())==triple["cache_jvm_cpu_ns"],"cache JVM CPU")
    pg=sample_delta(resources,"postgres")
    insist((sum(pg.values()) if pg else None)==triple["winner_postgres_cpu_ns"],"winner PostgreSQL CPU")
    for point in (resources["before"],resources["after"]):
        for process in point["processes"]:
            if process["component"]=="geode":
                insist(process["machine_sha256"]==triple["cache_machine_sha256"],"cache process placement")
    first=next(p for p in resources["before"]["processes"] if p["role"]=="winner:backend")
    last=next(p for p in resources["after"]["processes"] if p["role"]=="winner:backend")
    insist((first["pid"],first["start_abstime"])==(last["pid"],last["start_abstime"]),"winner backend identity")
    sql_read=last["disk_read_bytes"]-first["disk_read_bytes"]
    insist(m["winner_disk_read_bytes"]==sql_read,"foreground backend storage")
    after=comp["resource_after_service"]
    before=topology["resource_before_fault"]
    device=after["host_device_read_bytes"]-before["host_device_read_bytes"]
    cgroup_cpu=(after["cpu"]["usage_usec"]-before["cpu"]["usage_usec"])*1000
    check_routes(folder,m,s,o,memo)
    actual={"hybrid":"wal","demand":"sql","page":"page"}[m["arm"]]
    if policy=="adaptive":
        admission=load(folder/"admission.json")
        insist(admission["route"]==actual,"selected and executed adapter")
    return {"offered":denominator,"on_time":counts["on_time"],"deadline_pct":counts["on_time"]*100/denominator,
            "completed":counts["completed"],"expired":counts["expired"],"batches":counts["batches"],
            "companion_completed":completed,"companion_offered":sum(w["offered"] for w in comp["workers"]),
            "device_to_drain_B":device,"winner_disk_read_bytes":sql_read,"winner_cgroup_cpu_ns":cgroup_cpu,
            "winner_postgres_cpu_ns":triple["winner_postgres_cpu_ns"],"cache_jvm_cpu_ns":sum(jvms.values()),
            "cache_cpu_by_role_ns":jvms,"actual_arm":actual,"distinct_first_routes":dict(routes),
            "activated_s":m["activated_s"]}


def distribution(numbers):
    if not numbers:
        return None
    n=len(numbers)
    plus=sum(v>0 for v in numbers)
    minus=sum(v<0 for v in numbers)
    nonzero=plus+minus
    tail=sum(comb(nonzero,i) for i in range(min(plus,minus)+1))
    rng=Random(951960)
    sampled=sorted(sum(rng.choices(numbers,k=n))/n for _ in range(10_000))
    result={"values":numbers,"n":n,"positive":plus,"ties":n-nonzero,"mean":mean(numbers),
            "p_sign_two_sided":min(1.,2*tail/2**nonzero),"paired_bootstrap95":[sampled[249],sampled[9749]]}
    if n>1:
        jackknife=[mean(numbers[:i]+numbers[i+1:]) for i in range(n)]
        result["leave_one_block_out_range"]=[min(jackknife),max(jackknife)]
    return result


def report(run,partial):
    protocol=load(run/"protocol.json")
    plan=protocol["schedule"]
    rows={}
    failed=[]
    missing=[]
    supplemental=protocol.get("supplemental_block")==971
    if supplemental and not partial:
        insist(plan==[[971,"cold-high",a] for a in ("page","adaptive","hardened","demand12")],
               "supplemental schedule")
    if not partial and not supplemental:
        expected={(b,r,a) for b in range(951,961) for r in ("cold-high","cold-spare","resident-high")
                  for a in ("adaptive","page","hardened","demand12")}
        insist(len(plan)==120 and expected=={tuple(x) for x in plan} and not protocol["smoke"],
               "expected counted three-host schedule")
    for epoch,(b,r,a) in enumerate(plan,1):
        folder=run/r/f"{b}-{a}"
        if not (folder/"metrics.json").is_file():
            if (folder/"failure.txt").is_file():
                failed.append([b,r,a])
            elif partial:
                missing.append([b,r,a])
            else:
                raise ValueError(f"Unaccounted assignment: {b} {r} {a}")
            continue
        rows[b,r,a]=audit(folder,epoch,(b,r,a))
    contrasts={}
    for r in sorted({r for _,r,_ in rows}):
        for other in ("demand12","page","hardened"):
            blocks=sorted({b for b,regime,a in rows if regime==r and a==other and (b,r,"adaptive") in rows})
            if not blocks:
                continue
            metrics={}
            for field in ("deadline_pct","companion_completed","device_to_drain_B","winner_disk_read_bytes",
                          "winner_cgroup_cpu_ns","cache_jvm_cpu_ns","winner_postgres_cpu_ns"):
                usable=[b for b in blocks if rows[b,r,other][field] is not None and rows[b,r,"adaptive"][field] is not None]
                vals=[rows[b,r,"adaptive"][field]-rows[b,r,other][field] for b in usable]
                metrics[field]={"blocks":usable,"paired":distribution(vals)}
            contrasts[r+"/"+other]=metrics
    return {"scheduled":len(plan),"failed":failed,"missing":missing,
            "all_assignments_accounted":not missing,"supplemental":supplemental,"episodes":{f"{r}/{b}-{a}":v for (b,r,a),v in rows.items()},
            "contrasts":contrasts}


def compare(summary, reference):
    """Numerically compare a second implementation with the independently rebuilt endpoints."""
    episodes=summary["episodes"]
    insist(summary["failed"]==reference["failed"] and summary["missing"]==reference["missing"],"failure or missing assignment inventory")
    insist(len(episodes)==len(reference["episodes"]),"size of scored cohort")
    for r in reference["episodes"]:
        d=episodes[f"{r['regime']}/{r['block']}-{r['policy']}"]
        for key in ("offered","on_time","completed","companion_offered","companion_completed",
                    "winner_disk_read_bytes","cache_jvm_cpu_ns","winner_postgres_cpu_ns"):
            insist(d[key]==r[key],"different scored episode field "+key)
        insist(d["distinct_first_routes"].get("certified",0)==r["first_certified"],"different first certifications")
        insist(isclose(d["winner_cgroup_cpu_ns"]/1e9,r["cpu_through_drain_s"],abs_tol=1e-9),"winner cgroup CPU")
        if "selected" in r:
            insist(d["actual_arm"]==r["selected"],"different selected arm")
    for name,group in summary["contrasts"].items():
        r,control=name.split("/")
        other=reference["contrasts"][r+":adaptive-"+control]
        for field in ("deadline_pct","companion_completed","winner_disk_read_bytes",
                      "cache_jvm_cpu_ns","winner_postgres_cpu_ns"):
            values=group[field]["paired"]
            alias="deadline_pp" if field=="deadline_pct" else field
            if values is None:
                continue
            check=other[alias]
            for a,b in [("mean","mean"),("p_sign_two_sided","sign_p")]:
                insist(isclose(values[a],check[b],abs_tol=1e-10),"different paired "+a)
            for item in ("values","paired_bootstrap95"):
                insist(len(values[item])==len(check[item]) and all(isclose(a,b,abs_tol=1e-9)
                       for a,b in zip(values[item],check[item])),"different "+item)
            insist(values["positive"]==check["positive"] and values["ties"]==check["ties"],"different paired signs")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run",type=Path)
    parser.add_argument("--partial",action="store_true")
    parser.add_argument("--out",type=Path)
    parser.add_argument("--reference",type=Path,help="Cross-check the separately recomputed score_adaptive.py JSON")
    args=parser.parse_args()
    summary=report(args.run,args.partial)
    if args.reference:
        compare(summary,load(args.reference))
    text=json.dumps(summary,indent=2,sort_keys=True)+"\n"
    if args.out:
        args.out.write_text(text)
    else:
        print(text,end="")
