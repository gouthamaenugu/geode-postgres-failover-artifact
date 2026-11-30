"""Replay application outcomes, native WAL counters and their clock alignment."""
import argparse
from dataclasses import asdict
from hashlib import sha256
import json
from pathlib import Path
from statistics import mean
import sys

from cap_sensitivity import BASE_ID, CAPS, plan
from distributed_trial import parameters
from hybrid_recovery import load
from linux_budget import CPU_LIMIT, MIB
from pg_lab import lsn_int
from score_distributed import require, score_arm


BASE_MANIFEST = "2727457669ffb16cde2a0cffae83e1550209740737b83fe67ae61b78fbd2b91f"


def calibration_check(run):
    calibration = load(run/"calibration.json")
    values = {}
    for cap in ("uncapped", *CAPS):
        record = load(run/f"fio-{cap}.json")
        job = record["jobs"][0]
        opts = {**record.get("global options", {}), **job["job options"]}
        require(opts["rw"] == "randread" and opts["bs"] == "8k" and opts["direct"] == "1"
                and opts["runtime"] == "6" and opts["iodepth"] == "32" and not job["error"],
                "Random-read calibration settings differ")
        measured = job["read"]["bw_bytes"]
        row = calibration[cap]
        require(measured == row["achieved_Bps"] and row["settings"]["cpu_max"] == CPU_LIMIT and
                row["after"]["io"]["rbytes"] > row["before"]["io"].get("rbytes", 0),
                "Fio readings and device-accounting mismatch")
        values[cap] = measured
        if cap in CAPS:
            rate = CAPS[cap]
            require(f"rbps={rate}" in row["settings"]["io_max"].split() and .8*rate <= measured <= 1.2*rate
                    and values["uncapped"] >= 1.25*rate, f"Unverified imposed limit at {cap}")
    cold, warm = [calibration["control"][m] for m in ("cold", "warm")]
    require(cold["proc_read_after"] - cold["proc_read_before"] >= 8*MIB
            and warm["proc_read_after"] == warm["proc_read_before"]
            and cold["range_resident"] < cold["range_pages"]
            and cold["range_pages"] == warm["range_resident"] == warm["range_pages"]
            and warm["page_size"]*warm["range_pages"] == 8*MIB
            and not cold["range_unavailable"] and not warm["range_unavailable"],
            "Native physical-read and mincore positive/negative controls disagree")
    return {**values, "counter_control_cold_B": cold["proc_read_after"]-cold["proc_read_before"],
            "counter_control_warm_B": warm["proc_read_after"]-warm["proc_read_before"]}


def measure(path, row, arm):
    metrics, raw, companion, topology = [load(path/f"{name}.json")
              for name in ("metrics", "resources", "companion", "topology")]
    origin = companion["clock_origin"]
    left, right = topology["resource_before_fault"], companion["resource_after_service"]
    fault_window = [left["time_s"]-origin, right["time_s"]-origin]
    backend_window = [raw[s]["snapshot_ns"]/1e9-origin for s in ("before", "after")]
    promo = metrics["promotion"]
    lineage = [ln.split(None, 2) for ln in promo["history"].splitlines()
               if ln.strip() and not ln.lstrip().startswith("#")]
    require(int(lineage[-1][0]) == promo["origin_tli"] and
            lsn_int(lineage[-1][1]) == promo["fork_lsn"] == promo["ancestor_end"] == promo["replay_end"]
            and promo["target_tli"] == promo["origin_tli"]+1, "Unverified promotion cut")
    require(fault_window[0] >= 0 and fault_window[0] <= metrics["fault"]["primary_down_s"] and
            metrics["fault"]["promoted_s"] <= backend_window[0] < fault_window[1] <= backend_window[1],
            "CPU/cgroup and sampled backend windows differ")
    scans = sorted([load(p) for p in path.glob("wal-io-*.json")], key=lambda s:s["start_ns"])
    attempts = load(path/"decoded-attempts.json") if arm == "hybrid" else []
    require(len(scans) == len(attempts), "Native invocation count differs from captured attempts")
    audit = []
    for scan, attempt in zip(scans, attempts, strict=True):
        t0, t1 = [scan[k]/1e9 - origin for k in ("start_ns","end_ns")]
        proc = scan["proc_read_after"]-scan["proc_read_before"]
        device = scan["host_read_after"]-scan["host_read_before"]
        require(backend_window[0] <= t0 <= t1 <= fault_window[1] and
                0 <= proc and 0 <= device and scan["system_identifier"] > 0
                and scan["timeline"] == promo["origin_tli"] and scan["cut"] == promo["ancestor_end"],
                "WAL process counters or timing differs")
        pgsize = scan["page_size"]
        counted_pages = (scan["cut"] + pgsize-1)//pgsize - scan["floor"]//pgsize
        require(scan["range_pages"] == counted_pages
                and 0 <= scan["range_resident"] <= counted_pages - scan["range_unavailable"]
                and 0 <= scan["range_unavailable"] <= counted_pages, "Malformed resident-page survey")
        capture = attempt.get("capture")
        if capture:
            require((capture["floor"], capture["end"], capture["timeline"]) ==
                    (scan["floor"], scan["cut"], scan["timeline"]), "Native scan not bound to decoded interval")
        if not attempt.get("error"):
            require(capture is not None and scan["completed_scan"], "Missing successful measured scan")
        audit.append({"native_pid":scan["pid"], "timeline":scan["timeline"], "floor":scan["floor"],
                      "cut":scan["cut"], "system_identifier":scan["system_identifier"], "route":attempt["route"],
                      "completed":scan["completed_scan"], "error":attempt.get("error"),
                      "logical_page_read_B":capture["read_bytes"] if capture else None,
                      "storage_charged_B":proc, "whole_device_read_B_during_scan":device,
                      "range_pages":counted_pages, "resident_before":scan["range_resident"],
                      "unavailable_before":scan["range_unavailable"], "os_page_bytes":pgsize,
                      "start_after_fault_s":t0, "end_after_fault_s":t1,
                      "overlap_companion_s":max(0,min(t1,7.)-max(t0,2.))})
    return {"cut":{k:promo[k] for k in ("origin_tli","target_tli","fork_lsn","replay_end","ancestor_end")},
            "required_items_cut":metrics["fault"]["required_items_cut"], "wal_calls":audit,
            "decoder_storage_charged_B":sum(s["storage_charged_B"] for s in audit),
            "decoder_logical_page_read_B":sum(s["logical_page_read_B"] for s in audit)
                 if all(s["logical_page_read_B"] is not None for s in audit) else None,
            "native_overlap_companion_s":sum(s["overlap_companion_s"] for s in audit),
            "fault_to_service_window_s":fault_window, "backend_census_midpoints_s":backend_window,
            "whole_device_read_B_fault_through_service":right["host_device_read_bytes"]-left["host_device_read_bytes"]}


def endpoint(pairs):
    gates = {}
    for field, threshold in (("companion_gain_pct",5),("foreground_change_pp",-2),("foreground_read_saving_pct",20)):
        values = [p["effects"][field] for p in pairs]
        avg = mean(values) if None not in values else None
        wins = sum(v is not None and (v >= -2 if field=="foreground_change_pp" else v>0) for v in values)
        gates[field] = {"mean":avg, "threshold":threshold, "qualifying":wins,
                        "pass":avg is not None and avg >= threshold and wins >= 5}
    return gates


def analyze(run):
    design = load(run/"protocol.json")
    smoke = design["smoke"]
    require(design["base_run"] == BASE_ID and design["caps_Bps"] == CAPS
            and design["parameters"] == asdict(parameters())
            and design["plan"] == [list(x) for x in plan(smoke)], "Frozen sensitivity design differs")
    frozen = run/"frozen-source"
    baseline = frozen/"baseline-source-digests.json"
    require(sha256(baseline.read_bytes()).hexdigest() == BASE_MANIFEST and
            all(design["source_sha256"].get(k)==v for k,v in load(baseline).items()),
            "Timed baseline differs from original frozen benchmark")
    for name, expected in design["source_sha256"].items():
        require(sha256((frozen/name).read_bytes()).hexdigest() == expected, f"Source digest differs: {name}")
    calibration = calibration_check(run)
    cells = {k:{} for k in CAPS}
    for epoch,(block,cap,arm) in enumerate(plan(smoke),1):
        folder = run/cap/f"{block}-{arm}"
        row = score_arm(folder,block,arm,epoch,CAPS[cap],design)
        row["within_own_band_70_130_pct"] = row["checks"].pop("actual_bandwidth")
        row.update(measure(folder,row,arm))
        cells[cap].setdefault(str(block),{})[arm]=row
    sys.path.insert(0,str(frozen/"scripts"))
    from replay_distributed_evidence import audit
    independent = {cap:audit(run/cap) for cap in cells if cells[cap]}
    pairs, outcomes = {}, {}
    for cap, blocks in cells.items():
        pairs[cap] = []
        for b, arms in blocks.items():
            if set(arms) != {"hybrid","demand"}:
                continue
            h,d=arms["hybrid"],arms["demand"]
            effects={"foreground_change_pp":100*(h["on_time"]-d["on_time"])/d["offered"],
                     "companion_gain_pct":100*(h["companion_completed"]/d["companion_completed"]-1)
                         if d["companion_completed"] else None,
                     "foreground_read_saving_pct":100*(1-h["winner_disk_read_bytes"]/d["winner_disk_read_bytes"])
                         if d["winner_disk_read_bytes"] and h["winner_disk_read_bytes"] is not None else None}
            pairs[cap].append({"block":int(b),"effects":effects})
        if pairs[cap]:
            gates = endpoint(pairs[cap])
            comparable = all(all(row["checks"].values()) for arms in blocks.values() for row in arms.values())
            outcomes[cap] = {"gates":gates,"comparable":comparable,"pass":not smoke and comparable
                             and all(g["pass"] for g in gates.values())}
    return {"smoke":smoke, "caps_Bps":CAPS, "calibration":calibration, "cells":cells,
            "independent_evidence":independent,"pairs":pairs,"outcomes":outcomes}


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("run",type=Path)
    print(json.dumps(analyze(p.parse_args().run),indent=2))
