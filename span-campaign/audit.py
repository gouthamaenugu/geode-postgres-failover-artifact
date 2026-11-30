"""Recompute serving, resource, cold-span, and placement outcomes from a frozen sweep."""
from argparse import ArgumentParser
from hashlib import sha256
import json
from pathlib import Path
from statistics import median
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from campaign import schedule
from score_operating import episode
from study import write_json


def load(p):
    return json.loads(p.read_text())


def audit(run):
    protocol=load(run/"protocol.json")
    profile=protocol["profile"]
    regime=protocol["regime"]
    smoke=len(protocol["schedule"])==1
    schedule_=schedule(profile,smoke,protocol["core_only"])
    assert [list(r) for r in schedule_]==protocol["schedule"]
    for label,h in protocol["sources"].items():
        assert sha256((run/"frozen-source"/label).read_bytes()).hexdigest()==h
    cap=load(run/"scanner-calibration.json")
    parent=load(run/"parent-calibration.json")
    assert parent["pass_gate"] and cap["charged_B"]>=cap["requested_B"] and cap["rate_Bps"]>0
    summaries=[]
    status={(r["block"],r["size"],r["policy"]):r for r in load(run/"status.json")}
    incomplete=[]
    for epoch,(block,size,policy) in enumerate(schedule_,1):
        status_row=status.get((block,size,policy))
        if status_row is None or status_row["outcome"]!="measured":
            incomplete.append({"block":block,"size":size,"policy":policy,"outcome":status_row})
            continue
        cutroot=run/f"span-{size}"
        path=cutroot/regime/f"{block}-{policy}"
        data=load(path/"controlled-span.json")
        met=load(path/"metrics.json")
        assert data["cut"]==met["promotion"]["fork_lsn"]==met["promotion"]["replay_end"]
        assert data["requested_mib"]==size and data["actual_span_B"]==data["cut"]-data["post_edit_boundary"]
        assert data["within_one_MiB"]==(abs(data["actual_span_B"]-size*1024**2)<1024**2)
        before=load(path/"background.json")
        assert before["staging"]["post_edit_boundary"]==data["post_edit_boundary"]
        assert before["staging"]["selected"][-1][2] == data["post_edit_boundary"]
        limits=load(path/"topology.json")["limits_at_fault"]
        assert limits["device"]==parent["results"]["capped"]["settings"]["device"] and limits["cpu_max"]=="200000 100000"
        assert f"riops={'500' if profile=='iops500' else 'max'}" in limits["io_max"].split()
        assert "rbps=11010048" in limits["io_max"].split()
        if profile=="split16":
            split=load(path/"topology.json")["separate_wal"]
            assert split["data_device"]==limits["device"] and split["wal_device"]==limits["wal_device"]
            assert split["data_device"]!=split["wal_device"] and split["data_st_dev"]!=split["wal_st_dev"]
            assert split["bind_st_ino"]==split["original_boot_st_ino"] and not split["wal_directory_is_symlink"]
            assert "rbps=11010048" in limits["wal_io_max"].split()
            boot=load(run/"boot-probe"/"parent-calibration.json")
            assert boot["pass_gate"] and boot["results"]["capped"]["settings"]["device"]==split["wal_device"]
            samples=load(path/"companion.json")["resource_points"]
            assert samples[-1]["wal_host_read_B"]>=samples[0]["wal_host_read_B"]
            assert samples[-1]["wal_io"].get("rbytes",0)>=samples[0]["wal_io"].get("rbytes",0)
        row=episode(cutroot,protocol,block,regime,policy,epoch)
        assert not row["wrong"] and not row["companion_wrong"]
        admission=load(path/"admission.json") if policy=="adaptive" else {}
        if regime in {"resident-high","partial-high"}:
            residency=load(path/"controlled-residency.json")
            expected=256*1024 if regime=="partial-high" else 0
            assert residency["requested_missing_B"]==residency["measured_missing_B"]==expected
            assert (residency["start"],residency["cut"])==(data["post_edit_boundary"],data["cut"])
            if admission.get("survey") is not None:
                # A drift is data, even when the initial conditioning was exact.
                admission["measured_cold_B_at_decision"]=admission["survey"]["cold_B"]
        if admission.get("survey") is not None:
            assert admission["survey"]["span_B"]==data["actual_span_B"]
        rec=dict(requested_MiB=size,actual_MiB=data["actual_span_B"]/1024**2,
                 within_one_MiB=data["within_one_MiB"],block=block,policy=policy,
                 profile=profile,selected=admission.get("route",met["arm"]),
                 reason=admission.get("reason"),admission_cold_B=admission.get("survey",{}).get("cold_B"),active_s=met["activated_s"],setup_s=data["setup_s"],
                 cache_jvm_cpu_ns=met["three_host"]["cache_jvm_cpu_ns"],**row)
        if profile=="split16":
            rec["wal_guest_read_B_sampled"]=samples[-1]["wal_host_read_B"]-samples[0]["wal_host_read_B"]
            rec["wal_group_read_B_sampled"]=samples[-1]["wal_io"].get("rbytes",0)-samples[0]["wal_io"].get("rbytes",0)
            rec["data_device"],rec["wal_device"]=split["data_device"],split["wal_device"]
        summaries.append(rec)
    write_json(run/"verified-episodes.json",summaries)
    grouped={}
    for n in sorted({r["requested_MiB"] for r in summaries}):
        rows=[r for r in summaries if r["requested_MiB"]==n]
        grouped[n]={}
        for a in sorted({r["policy"] for r in rows}):
            cells=[r for r in rows if r["policy"]==a]
            grouped[n][a]={"n":len(cells),"actual_span_MiB":[r["actual_MiB"] for r in cells],
                          "route":[r["selected"] for r in cells],"wrong":sum(r["wrong"]+r["companion_wrong"] for r in cells),
                          "median_foreground_on_time":median(r["on_time"]/r["offered"] for r in cells),
                          "median_companion_qps":median(r["companion_qps"] for r in cells)}
    write_json(run/"controlled-decision.json",{"profile":profile,"episodes":len(summaries),
                "within_one_MiB":sum(r["within_one_MiB"] for r in summaries),"missing_or_failed":incomplete,"groups":grouped})
    print("Verified",profile,len(summaries),flush=True)


if __name__=="__main__":
    p=ArgumentParser()
    p.add_argument("run",type=Path)
    audit(p.parse_args().run)
