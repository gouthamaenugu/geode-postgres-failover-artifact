"""Replay new three-host episodes, summarize paired comparisons without pooling offers."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
import math
from pathlib import Path
import random
from statistics import mean

from adaptive_campaign import schedule
from adaptive_policy import Limits, MIB
from challenge_cold import segment_ranges
from challenge_workload import REGIMES
from score_operating import episode
from score_sensitivity import calibration_check
from study import write_json


def verify(test, reason):
    if not test:
        raise ValueError(reason)


def load(path):
    return json.loads(path.read_bytes())


def audit_selection(folder, metrics, limits):
    decision = load(folder/"admission.json")
    bg = load(folder/"background.json")
    route = {"hybrid":"wal","demand":"sql","page":"page"}[metrics["arm"]]
    verify(route==decision["route"] and decision["limits"]==limits, "Different decision or parameters")
    observed, finished = decision["observed_ns"],decision["finished_ns"]
    verify(finished >= observed and decision["remaining_s"] > 0, "Invalid admission clock")
    qps = 200 if metrics["regime"]=="cold-spare" else 5000
    verify(qps==decision["offered_qps"], "Forecast differs from declared rate")
    if qps <= limits["sql_capacity_qps"]:
        verify(route=="sql" and "survey" not in decision, "Spare demand launched unnecessary survey")
        return decision
    if "survey" not in decision:
        verify(route=="sql", "Unknown survey selected reuse")
        return decision
    survey = decision["survey"]
    binding = bg["binding"]
    verify((survey["start"],survey["cut"],survey["timeline"]) ==
           (binding["floor"],binding["replay_end"],metrics["promotion"]["origin_tli"]),
           "Admission span differs from pinned no-prefix treatment")
    size = survey["cut"]-survey["start"]
    verify(survey["span_B"]==size, "Span byte count differs")
    if size > limits["max_span_B"]:
        verify(route=="page", "Over-limit span launched decoder")
        return decision
    page = survey["page_B"]
    ranges=list(segment_ranges(survey["timeline"],survey["start"],survey["cut"])) if size else []
    rows=survey["segments"]
    verify(len(ranges)==len(rows), "Incomplete exact segment survey")
    cold=0
    for (name,lo,hi),row in zip(ranges,rows):
        pages = (hi+page-1)//page - lo//page
        verify((name,lo,hi,pages)==(row["name"],row["low"],row["high"],row["pages"]) and
               0<=row["resident"]<=pages, "Invalid per-segment page survey")
        cold+=(pages-row["resident"])*page
    forecast=limits["startup_s"]+size/limits["decode_Bps"]+(cold+limits["reserve_B"])/limits["scanner_Bps"]
    verify(cold==survey["cold_B"] and abs(forecast-decision["predicted_scan_s"])<1e-9,
           "Recorded scan forecast did not replay")
    if route=="wal":
        verify(cold<=limits["max_cold_B"] and forecast < decision["timeout_s"] <= limits["max_scan_s"],
               "Recovered WAL computation exceeded claim")
        native = [load(f) for f in folder.glob("wal-io-*.json")]
        result = bg["result"]
        if result["proof"]["complete"]:
            attestation=load(folder/"managed-binding.json")
            resource=load(folder/"resources.json")
            times=result["guard_timing"]
            cap=decision["cap"]
            observed_group="0::"+cap["group"].removeprefix("/sys/fs/cgroup")
            verify(attestation["staged"]==attestation["winner"] and
                   all(isinstance(times.get(k),int) and times[k]>=0 for k in
                       ("checked_binding_ns","verified_winner_before_ns","verified_winner_after_ns")) and
                   times["scanner_group"]==cap["group"] and times["scanner_Bps"]==limits["scanner_Bps"] and
                   resource["worker_after"]["cgroup"]==observed_group and
                   all(s["system_identifier"]==attestation["winner"]["system_identifier"] for s in native),
                   "Complete proof lacks source/cap attestation")
        verify(len(native)<=1 and all((s["timeline"],s["floor"],s["cut"]) ==
               (survey["timeline"],survey["start"],survey["cut"]) for s in native),
               "Native decoder exceeded admitted span")
    else:
        verify(route=="page" and (cold>limits["max_cold_B"] or
               forecast >= min(limits["max_scan_s"],decision["remaining_s"]-(finished-observed)/1e9)),
               "Feasible scan declined without recorded reason")
        verify(not list(folder.glob("wal-io-*.json")), "Page fallback spawned native scan")
    return decision


def paired(values):
    if not values:
        return {"n":0}
    n=len(values)
    positive=sum(v>0 for v in values)
    negative=sum(v<0 for v in values)
    nonzero=positive+negative
    sign=min(1.,2*sum(math.comb(nonzero,k) for k in range(min(positive,negative)+1))/2**nonzero)
    rng=random.Random(951960)
    samples=sorted(sum(rng.choices(values,k=n))/n for _ in range(10_000))
    return {"n":n,"values":values,"mean":mean(values),"positive":positive,"ties":n-nonzero,
            "sign_p":sign,"paired_bootstrap95":[samples[249],samples[9749]]}


def score(run):
    design=load(run/"protocol.json")
    if design.get("supplemental_block")==971:
        verify(design["schedule"]==[[971,"cold-high",p] for p in ("page","adaptive","hardened","demand12")],
               "Supplemental schedule drift")
    elif not design["smoke"]:
        verify(design["schedule"]==[list(v) for v in schedule()], "Counted schedule drift")
    for name,digest in design["source_sha256"].items():
        verify(sha256((run/"frozen-source"/name).read_bytes()).hexdigest()==digest, "Frozen source mismatch")
    calibration=calibration_check(run)
    cap=load(run/"scanner-calibration.json")
    verify(cap["requested_B"]==4*MIB and cap["charged_B"] >=4*MIB and 3<=cap["elapsed_s"]<=9
           and cap["rate_Bps"]==MIB, "Scanner device cap unverified")
    rows=[]
    pending=[]
    errors=[]
    for epoch,(block,regime,policy) in enumerate(design["schedule"],1):
        folder=run/regime/f"{block}-{policy}"
        if not (folder/"metrics.json").is_file():
            (errors if (folder/"failure.txt").exists() else pending).append([block,regime,policy])
            continue
        m=load(folder/"metrics.json")
        bg=load(folder/"background.json")
        verify(bg["staging"]["prefix_policy"]=="no staged summary contents" and
               not bg["staging"].get("selected") and not bg["summaries"], "Unpinned summary state")
        row=episode(run,design,block,regime,policy,epoch)
        result={k:row[k] for k in ("block","regime","policy","arm","offered","completed","wrong","on_time",
            "companion_wrong","companion_offered","companion_completed","winner_disk_read_bytes",
            "companion_read_bytes","first_certified","proof_route","activated_s","proof_ready_s",
            "cpu_through_drain_s","write_ack_s","service_finish_s")}
        result.update(m["three_host"])
        result["deadline_pct"]=100*row["on_time"]/row["offered"]
        result["span_B"]=bg["binding"]["replay_end"]-bg["binding"]["floor"]
        if policy=="adaptive":
            d=audit_selection(folder,m,design["adaptive_limits"])
            result.update(selected=d["route"],reason=d["reason"],forecast_s=d.get("predicted_scan_s"),
                          cold_B=d.get("survey",{}).get("cold_B"),
                          admission_s=(d["finished_ns"]-d["observed_ns"])/1e9)
        result["actual_closed_summaries"]=len(bg["staging"]["available_ranges"])
        result["checks"]=row["checks"]
        result["window"]=row["window"]
        result["wal_exposure"]=row["wal_exposure"]
        rows.append(result)
    contrasts={}
    for regime in REGIMES:
        for control in ("demand12","page","hardened"):
            values=defaultdict(list)
            blocks=[]
            for block in [971] if design.get("supplemental_block")==971 else range(951,961):
                arms={r["policy"]:r for r in rows if r["block"]==block and r["regime"]==regime}
                if "adaptive" not in arms or control not in arms:
                    continue
                a,b=arms["adaptive"],arms[control]
                blocks.append(block)
                values["deadline_pp"].append(a["deadline_pct"]-b["deadline_pct"])
                for metric in ("companion_completed","winner_disk_read_bytes","cache_jvm_cpu_ns","winner_postgres_cpu_ns"):
                    if a[metric] is not None and b[metric] is not None:
                        values[metric].append(a[metric]-b[metric])
                if b["companion_completed"]:
                    values["companion_gain_pct"].append(100*(a["companion_completed"]/b["companion_completed"]-1))
                if b["winner_disk_read_bytes"]:
                    values["winner_read_saving_pct"].append(100*(1-a["winner_disk_read_bytes"]/b["winner_disk_read_bytes"]))
            contrasts[f"{regime}:adaptive-{control}"]={"blocks":blocks,**{k:paired(v) for k,v in values.items()}}
            if len(blocks)==10 and all(len(values[key])==10 for key in
                                        ("deadline_pp","companion_gain_pct","winner_read_saving_pct")):
                contrasts[f"{regime}:adaptive-{control}"]["criteria"]={
                    key:dict(threshold=threshold,mean_meets=mean(values[key])>=threshold,
                             pairs_meeting=sum(v>=threshold for v in values[key]))
                    for key,threshold in (("deadline_pp",-2),("companion_gain_pct",5),
                                          ("winner_read_saving_pct",20))}

    return dict(counted=not design["smoke"] and not design.get("supplemental_block"),
                supplemental_block=design.get("supplemental_block"),calibration=calibration,scanner_calibration=cap,
                episodes=rows,missing=pending,failed=errors,contrasts=contrasts)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("run",type=Path)
    p.add_argument("output",type=Path)
    args=p.parse_args()
    write_json(args.output,score(args.run))
