"""Independent scoring of the fixed four-block operating-envelope challenge."""
import argparse
import collections
import csv
from dataclasses import asdict
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
from statistics import mean

from challenge_workload import CAP, lane_rate, plan, workload
from challenge_page_audit import audit_page
from companion_workload import WORKERS, request_keys
from distributed_companion import OPEN, CLOSE
from distributed_trial import parameters
from hybrid_recovery import (verify_trial, keys_for, load, score_trace, exact_cut, expected_value, delta, audit_io)
from score_distributed import require, measured_window, check_foreground_hold
from score_sensitivity import calibration_check
from linux_budget import MIB, CPU_LIMIT
from pg_lab import lsn_int
from audit_natural_recovery import extract_capture

def score_shared(path, block, arm, epoch, rate, design, protocol, per_lane_hz, tr):
    per_lane = int((CLOSE-OPEN)*per_lane_hz)
    check_foreground_hold(path, protocol.batch_hold_s)
    topology = load(path / "topology.json")
    comp = load(path / "companion.json")
    raw = load(path / "resources.json")
    counts = delta(raw["before"], raw["after"])
    before, after = topology["resource_before_fault"], comp["resource_after_service"]
    limits = comp["settings"]
    require(topology["limits_at_fault"] == limits and f"rbps={rate}" in limits["io_max"].split()
            and limits["cpu_max"] == CPU_LIMIT, "Fault-to-service resource limits differ")
    cg = limits["group"]
    remote = bool(tr.get("three_host"))
    if remote:
        cg = cg + "/foreground"
    expected_member = "0::" + cg.removeprefix("/sys/fs/cgroup")
    for snap in (raw["before"], raw["after"]):
        processes = snap["processes"]
        if remote:
            identity = tr["three_host"]
            hosts = [identity[k+"_machine_sha256"] for k in ("primary","winner","cache")]
            require(len(set(hosts))==3, "Three distinct hosts required")
            jvms = [p for p in processes if p["component"]=="geode"]
            require(len(jvms)==4 and {p["role"] for p in jvms}=={"locator","member-a","member-b","gateway"}
                    and all(p["machine_sha256"]==hosts[2] for p in jvms), "Cache JVM placement differs")
            processes = [p for p in processes if p["component"]!="geode"]
        require(all(p["cgroup"] == expected_member for p in processes), "Census outside budget")
    if arm == "hybrid":
        require(raw["worker_before"]["cgroup"] == expected_member, "Worker outside CPU and I/O budget")
    require(set(comp["member_groups"].values()) == {cg}, "Companion outside budget")
    require(topology["sender"] == ["streaming", "async", design["winner"], ""]
            and topology["receiver"] == ["streaming", design["primary"], 15432]
            and topology["primary_ip"] == design["primary"] and topology["winner_ip"] == design["winner"]
            and topology["primary_version"] == topology["winner_version"] == "postgres (PostgreSQL) 18.7"
            and topology["primary_machine_sha256"] != topology["winner_machine_sha256"]
            and topology["crash"]["signal"] == "SIGKILL" and topology["crash"]["confirmed_dead"]
            and tr["fault"]["writer"]["acknowledged"] > 0 and tr["fault"]["writer"]["disconnect_s"] >= 0,
            "Separate-host asynchronous crash evidence differs")
    require(tr["epoch"] == epoch and tr["offered"] == int(protocol.offers_per_second * protocol.duration_s), "Epoch or foreground schedule differs")
    require(comp["block"] == block and len(comp["workers"]) == WORKERS
            and len(set(comp["backend_pids"])) == WORKERS, "Incorrect companion identities")
    per_pid = {r["pid"]: r for r in counts["processes"] if r["component"] == "postgres"}
    workers = []
    wrong = 0
    for lane, w in enumerate(comp["workers"]):
        pid = w["backend_pid"]
        require(w["worker"] == lane and pid == comp["backend_pids"][lane] and w["offered"] == per_lane
                and len(w["requests"]) + w["undispatched"] == per_lane,
                "Companion stream/count mismatch")
        previous_end = 0
        done = 0
        for n, row in enumerate(w["requests"]):
            arrival = OPEN+n/per_lane_hz
            start, end = row["start"], row["end"]
            require(row["number"] == n and row["arrival"] == arrival and isfinite(end)
                    and max(arrival, previous_end) <= start < CLOSE and start <= end <= tr["resource_finished_s"],
                    "Invalid companion arrival or return")
            keys = request_keys(block, lane, n)
            wrong += (row["count"], row["sum"], row["bytes"]) != (16, sum(keys), 8192)
            previous_end = end
            done += end <= CLOSE
        backend = per_pid.get(pid)
        workers.append({"offered": per_lane, "started": len(w["requests"]), "completed": done,
                        "undispatched": w["undispatched"], "read_bytes": backend["disk_read_bytes"]
                        if backend and backend["role"] == "standby:child" else None})
    physical = [w["read_bytes"] for w in workers]
    comp_bytes = sum(physical) if None not in physical else None
    window = measured_window(comp["resource_points"], comp["clock_origin"], rate)
    correct = not wrong and not tr["wrong"]
    checks = {"correct": correct, "cold": all(x == {"heap": 0, "index": 0}
              for x in (tr["winner_residency"], comp["residency"])),
              "companion_progress": all(w["completed"] > 0 for w in workers),
              "companion_physical_reads": comp_bytes is not None and comp_bytes > 0,
              "demand_foreground_volume": arm != "demand" or (tr["winner_disk_read_bytes"] or 0) >= MIB,
              "proof_exercised": arm != "hybrid" or tr["first_certified"] > 0,
              "window_aligned": max(abs(window["start_error_s"]), abs(window["end_error_s"])) <= .150,
              "actual_bandwidth": .70 <= window["cap_fraction"] <= 1.30}
    completed = sum(w["completed"] for w in workers)
    return {**{k: tr[k] for k in ("offered", "completed", "expired", "on_time", "wrong", "certified",
                    "first_certified", "first_before", "first_after", "winner_disk_read_bytes",
                    "host_device_read_bytes", "source_revalidation_keys", "write_ack_s", "activated_s",
                    "worker_cpu_ns", "cpu_total_ns", "source_backend_read_ms")},
            "proof_route": tr["background"]["route"] if tr["background"] else "demand-sql",
            "proof_published_s": tr["background"]["published_s"] if tr["background"] else None,
            "promotion_s": tr["fault"]["promoted_s"], "window": window, "cpu_limit": limits["cpu_max"],
            "cpu_seconds_fault_through_service": (after["cpu"]["usage_usec"]-before["cpu"]["usage_usec"])/1e6,
            "cgroup_read_bytes_fault_through_service": after["io"]["rbytes"]-before["io"]["rbytes"],
            "companion_offered": per_lane*WORKERS, "companion_completed": completed,
            "companion_qps": completed/(CLOSE-OPEN), "companion_wrong": wrong,
            "companion_read_bytes": comp_bytes, "workers": workers, "checks": checks}




def wal_map(folder, background, promotion):
    result = background["result"]
    proof = result["proof"]
    good = [a for a in load(folder/"decoded-attempts.json") if not a.get("error")]
    if not proof["complete"]:
        require(not good and not proof["changed"] and result["published_s"] is None, "Incomplete proof admitted")
        return 0
    require(len(good)==1 and good[0]["route"]==result["route"], "Accepted native call mismatch")
    frontier = proof["floor"]
    changed = {}
    if result["route"] == "staged":
        for timeline,lo,hi in background["staging"]["selected"]:
            files=[f for f in background["summaries"] if [f["tli"],f["start"],f["end"]]==[timeline,lo,hi]]
            require(len(files)==1 and timeline==promotion["origin_tli"] and lo<=frontier<hi<=promotion["ancestor_end"],
                    "Discontinuous staged proof")
            for item in files[0]["contents"]:
                if item["fork"]==0 and item["relation"]==proof["relation"]:
                    require(not item["is_limit"],"Published lifecycle limit")
                    changed[str(item["block"])]=hi
            frontier=hi
    else:
        require(result["route"]=="full-wal","Unexpected accepted WAL route")
    tail=good[0]["capture"]
    for k,v in extract_capture(tail,promotion["origin_tli"],frontier,promotion["ancestor_end"],proof["relation"]).items():
        changed[k]=max(changed.get(k,0),v)
    require(changed==proof["changed"],"Rebuilt changed-page map differs")
    require(not any(v["rmgr"].lower() in {"relmap","tablespace","database","storage"} for v in tail["records"]),
            "Unproven lifecycle")
    return len(tail["records"])


def replay_deliveries(path, protocol, first_certified):
    oracle=load(path/"oracle.json")
    memo={}
    seen_in_group=set()
    prev=None
    counts=collections.Counter()
    with (path/"offers.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            arrival=float(row["arrived_s"])
            in_window = 2 <= arrival < 7
            counts["joint_offered"]+=in_window
            if not row["finished_s"]:
                continue
            end=float(row["finished_s"])
            counts["joint_on_time"] += (in_window and end<=arrival+protocol.deadline_s
                                       and json.loads(row["value_json"])==oracle[row["key"]])
            key,route=row["key"],row["path"]
            if end!=prev:
                memo.update({k:True for k in seen_in_group})
                seen_in_group=set()
                prev=end
            kind="prior_batch" if key in memo else "same_batch" if key in seen_in_group else "first"
            counts[f"{route}_{kind}"]+=1
            seen_in_group.add(key)
    require(counts["certified_first"]==first_certified, "Per-delivery first certification tally differs")
    return {name:counts[name] for name in ("joint_offered","joint_on_time","source_first","source_same_batch",
            "source_prior_batch","certified_first","certified_same_batch","certified_prior_batch")}


def episode(run, design, block, regime, policy, epoch):
    from challenge_cold_audit import audit_cold
    path=run/regime/f"{block}-{policy}"
    proto=workload(regime,policy)
    keys=keys_for("cold",proto.resident_keys)
    arm="hybrid" if policy in {"trusted","hardened"} else "page" if policy=="page" else "demand"
    metrics=load(path/"metrics.json")
    if policy=="adaptive":
        decision=load(path/"admission.json")
        arm={"wal":"hybrid","sql":"demand","page":"page"}[decision["route"]]
    promotion=metrics["promotion"]
    background=load(path/"background.json")
    if arm=="page":
        oracle=load(path/"oracle.json")
        require(metrics["arm"]=="page" and metrics["block"]==block and metrics["write_ok"] and exact_cut(promotion)
                and metrics["direct_mode"]=="data" and oracle=={str(k):expected_value(k) for k in keys},
                "Page trial context differs")
        observed=score_trace(path,proto,block,keys,metrics,oracle)
        routes=audit_page(path,metrics,observed,oracle)
        audit_io(path,metrics,None)
        tr={**metrics,**routes,"background":None}
    else:
        tr=verify_trial(path,proto,block,arm,keys)
    require(metrics["target_fence"] and metrics["policy"]==policy and metrics["regime"]==regime,
            "Wrong policy, regime or missing write fence")
    row=score_shared(path,block,arm,epoch,CAP,design,proto,lane_rate(regime),tr)
    row["exposures"]={k:row["checks"].pop(k) for k in ("actual_bandwidth","proof_exercised","demand_foreground_volume",
                                                        "companion_progress","companion_physical_reads")}
    deliveries=replay_deliveries(path,proto,tr["first_certified"])
    require(sum(deliveries[k] for k in ("certified_first","certified_same_batch","certified_prior_batch"))==metrics["certified"],
            "Certified-route delivery count differs")
    row.update(deliveries)
    lines=[line.split(None,2) for line in promotion["history"].splitlines() if line.strip() and not line.lstrip().startswith("#")]
    require(int(lines[-1][0])==promotion["origin_tli"] and lsn_int(lines[-1][1])==promotion["ancestor_end"]
            and promotion["target_tli"]==promotion["origin_tli"]+1 and
            metrics["fault"]["required_items_cut"]<=metrics["fault"]["pre_fault_replay"]<=promotion["ancestor_end"],
            "Target commit or promotion history mismatch")
    attestation=load(path/"managed-binding.json")
    records=wal_map(path,background,promotion) if arm=="hybrid" else 0
    if policy=="hardened" and background["result"]["proof"]["complete"]:
        require(attestation["staged"]==attestation["winner"], "Admitted evidence from different managed instances")
        times=background["result"]["guard_timing"]
        require(set(times)=={"checked_binding_ns","verified_winner_before_ns","verified_winner_after_ns"} and
                all(isinstance(ns,int) and ns>=0 for ns in times.values()),"Missing strengthened source checks")
    publication=load(path/"page.json")["publication"] if arm=="page" else background["result"]
    raw=load(path/"companion.json")
    origin=raw["clock_origin"]
    resource=load(path/"resources.json")
    b=load(path/"topology.json")["resource_before_fault"]
    f=raw["resource_at_foreground_finish"]
    e=raw["resource_after_service"]
    require(b["time_s"]<=f["time_s"]<=e["time_s"],"Resource timing mismatch")
    row.update(arm=arm,policy=policy,regime=regime,block=block,epoch=epoch,
            source_stage_s=metrics["binding_timing"]["stage_total_s"],source_winner_check_s=metrics["binding_timing"]["winner_check_s"],
            source_page_queries=metrics["source_page_queries"],source_page_blocks=metrics["source_page_blocks_requested"],
            worker_guard_timing_ns=(background["result"] or {}).get("guard_timing"),
            stock_summary_stage_s=background["staging"].get("seconds"),
            checked_wal_records=records,binding_matched=attestation.get("staged")==attestation.get("winner") if attestation else None,
            guard_errors={k:v for k,v in background["staging"].items() if k.endswith("error")},
            page_refusals=tr.get("page_refusals"),replay_cut={k:promotion[k] for k in ("origin_tli","target_tli","replay_end","fork_lsn","ancestor_end")},
            required_items_cut=metrics["fault"]["required_items_cut"],service_finish_s=metrics["service_finished_s"],
            backend_window_midpoints_s=[resource[k]["snapshot_ns"]/1e9-origin for k in ("before","after")],
            fault_to_drained_window_s=[b["time_s"]-origin,e["time_s"]-origin],
            foreground_finished_snapshot_s=f["time_s"]-origin,
            cpu_to_foreground_finish_s=(f["cpu"]["usage_usec"]-b["cpu"]["usage_usec"])/1e6,
            cpu_through_drain_s=(e["cpu"]["usage_usec"]-b["cpu"]["usage_usec"])/1e6,
            host_read_to_foreground_finish_B=f["host_device_read_bytes"]-b["host_device_read_bytes"],
            host_read_through_drain_B=e["host_device_read_bytes"]-b["host_device_read_bytes"],
            cgroup_read_to_foreground_finish_B=f["io"]["rbytes"]-b["io"]["rbytes"],
            cgroup_read_through_drain_B=e["io"]["rbytes"]-b["io"]["rbytes"],
            publication_s=publication.get("published_s") if publication else None,
            proof_ready_s=publication.get("proof_ready_s") if publication else None,
            reader_cpu_ns=publication.get("reader_cpu_ns") if publication else None,
            installed=bool(publication and publication.get("published_s") is not None),
            active_in_foreground=metrics["activated_s"] is not None,
            publication_after8=bool(publication and publication.get("published_s") is not None and publication["published_s"]>8),
            late_publication=bool(publication and publication.get("published_s") is not None
                                  and publication["published_s"]>metrics["service_finished_s"]))
    if arm=="page":
        row["proof_route"]="guarded-page" if row["installed"] else "demand-sql"
    row["wal_exposure"]=audit_cold(path,metrics,raw)
    if regime=="cold-spare" and policy.startswith("demand"):
        row["headroom"]={"companion":row["companion_completed"] >= .95*row["companion_offered"],
                         "foreground_joint":row["joint_on_time"] >= .95*row["joint_offered"],
                         "bandwidth":row["window"]["cap_fraction"]<.70,"cpu":row["window"]["achieved_cpus"]<1.4}
    return row


def contrast(candidate,control):
    def percent(key):
        return 100*(candidate[key]/control[key]-1) if control[key] else None
    return {"foreground_delta_pp":100*(candidate["on_time"]-control["on_time"])/candidate["offered"],
            "companion_gain_pct":percent("companion_completed"),
            "foreground_read_saving_pct":-percent("winner_disk_read_bytes") if control["winner_disk_read_bytes"] else None,
            "drained_cpu_change_s":candidate["cpu_through_drain_s"]-control["cpu_through_drain_s"],
            "drained_device_change_B":candidate["host_read_through_drain_B"]-control["host_read_through_drain_B"]}


def analyze(run):
    d=load(run/"protocol.json")
    frozen=run/"frozen-source"
    expected_schedule=plan(d["smoke"])
    expected_workloads={r:{a:asdict(workload(r,a)) for _,rr,a in expected_schedule if rr==r}
                        for r in ("resident-high","cold-high","cold-spare")}
    require(d["workloads"]==expected_workloads,"Wrong frozen per-policy workloads")
    require(d["rate_Bps"]==CAP and d["schedule"]==[list(z) for z in plan(d["smoke"])],"Incorrect schedule/budget")
    require(sha256((frozen/"challenge-base-digests.json").read_bytes()).hexdigest()==
            "96d763a21cedef926897228d65cdb36fe22ba3b19667106d7e429db9f5ad9a6c","Wrong historical code lineage")
    for n,sha in d["source_sha256"].items():
        require(sha256((frozen/n).read_bytes()).hexdigest()==sha,f"Source mismatch {n}")
    for n,sha in load(frozen/"challenge-base-digests.json").items():
        if n not in {"src/scale_wal.py","src/hybrid_recovery.py"}:
            require(d["source_sha256"][n]==sha,f"Unexpected baseline change {n}")
    calibration=calibration_check(run)
    data={}
    failed=load(run/"failures.json") if (run/"failures.json").is_file() else []
    for epoch,(b,r,a) in enumerate(plan(d["smoke"]),1):
        if any((f["block"],f["regime"],f["policy"])==(b,r,a) for f in failed):
            continue
        data.setdefault(r,{}).setdefault(str(b),{})[a]=episode(run,d,b,r,a,epoch)
    pairs={}
    overview={}
    for r,blocks in data.items():
        pairs[r]={}
        for b,arms in blocks.items():
            if "hardened" not in arms:
                continue
            pairs[r][b]={a:contrast(arms["hardened"],row) for a,row in arms.items() if a!="hardened"}
            if "demand4" in arms and "demand12" in arms:
                pairs[r][b]["demand4_vs_demand12"]=contrast(arms["demand4"],arms["demand12"])
        overview[r]={}
        comparators=sorted({a for groups in pairs[r].values() for a in groups})
        for comparator in comparators:
            rows=[p[comparator] for p in pairs[r].values() if comparator in p]
            summary={}
            for k in rows[0]:
                vs=[x[k] for x in rows if x[k] is not None]
                summary[k]={"mean":mean(vs) if vs else None,"positive":sum(v>0 for v in vs),
                            "noninferior":sum(v>=-2 for v in vs) if k=="foreground_delta_pp" else None}
            summary["pairs"]=len(rows)
            members = [a[p] for a in blocks.values() if "hardened" in a and comparator in a
                       for p in ("hardened",comparator)]
            if members:
                summary["all_correct"] = all(arm["checks"]["correct"] for arm in members)
                summary["all_aligned"] = all(arm["checks"]["window_aligned"] for arm in members)
                summary["all_initial_relation_cold"] = all(arm["checks"]["cold"] for arm in members)
            if r!="cold-spare" and comparator in {"demand12","demand4","page"} and len(rows)==4:
                summary["practical"]=summary["all_correct"] and all(summary[k]["mean"] is not None and summary[k]["mean"]>=v and
                    summary[k]["noninferior" if k=="foreground_delta_pp" else "positive"]>=3
                    for k,v in (("foreground_delta_pp",-2),("companion_gain_pct",5),("foreground_read_saving_pct",20)))
            overview[r][comparator]=summary
    return {"smoke":d["smoke"],"calibration":calibration,"failures":failed,"episodes":data,"paired":pairs,"overview":overview}


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run",type=Path)
    print(json.dumps(analyze(parser.parse_args().run),indent=2))
