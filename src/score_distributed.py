"""Replay held-out two-host answers, paired schedules and real pressure measurements."""
import argparse
from dataclasses import asdict
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
from statistics import mean

from analyze_companion import check_foreground_hold
from companion_workload import WORKERS, request_keys
from distributed_companion import CLOSE, OPEN, PER_LANE, PER_LANE_HZ
from distributed_trial import parameters, schedule
from hybrid_recovery import delta, keys_for, load, verify_trial
from linux_budget import CPU_LIMIT, MIB


def require(condition, label):
    if not condition:
        raise ValueError(label)


def validate_calibration(run):
    calibration = load(run / "calibration.json")
    raw = [load(run / f"fio-{kind}.json") for kind in ("uncapped", "capped")]
    uncapped, capped = [record["jobs"][0] for record in raw]
    u, c = uncapped["read"]["bw_bytes"], capped["read"]["bw_bytes"]
    rate = max(MIB, min(4*MIB, int(.15*u / (MIB/4)) * (MIB//4)))
    require(rate == calibration["cap_Bps"] and (u, c) ==
            (calibration["uncapped"]["achieved_Bps"], calibration["capped"]["achieved_Bps"]),
            "Calibration report differs from fio")
    for record, job in zip(raw, (uncapped, capped), strict=True):
        opts = {**record.get("global options", {}), **job["job options"]}
        require(opts["rw"] == "randread" and opts["bs"] == "8k" and opts["direct"] == "1"
                and opts["runtime"] == "6" and opts["iodepth"] == "32", "fio job parameters differ")
    phase = calibration["capped"]
    good = (not uncapped["error"] and not capped["error"] and u >= 2*rate and .80*rate <= c <= 1.20*rate
            and f"rbps={rate}" in phase["settings"]["io_max"].split()
            and phase["before"]["io"].get("rbytes", 0) < phase["after"]["io"].get("rbytes", 0))
    require(good and calibration["valid"], "Unqualified fio calibration")
    return rate, u, c


def measured_window(samples, origin, rate):
    require(len(samples) > 2 and all(a["time_s"] < b["time_s"] for a, b in zip(samples, samples[1:])),
            "unordered or missing resource samples")
    start, end = [min(samples, key=lambda r: abs(r["time_s"] - origin - t)) for t in (OPEN, CLOSE)]
    elapsed = end["time_s"] - start["time_s"]
    require(elapsed > 0, "empty companion measurement")
    reads = end["io"]["rbytes"] - start["io"]["rbytes"]
    cpu = (end["cpu"]["usage_usec"] - start["cpu"]["usage_usec"]) / 1e6
    return {"start_error_s": start["time_s"] - origin - OPEN, "end_error_s": end["time_s"] - origin - CLOSE,
            "seconds": elapsed, "read_bytes": reads, "read_Bps": reads/elapsed,
            "cap_fraction": reads/(elapsed*rate), "read_ops": end["io"]["rios"] - start["io"]["rios"],
            "cpu_seconds": cpu, "achieved_cpus": cpu/elapsed,
            "cpu_throttled_seconds": (end["cpu"]["throttled_usec"]-start["cpu"]["throttled_usec"])/1e6,
            "io_some_stall_seconds": (end["io_some_stall_us"] - start["io_some_stall_us"])/1e6}


def score_arm(path, block, arm, epoch, rate, design):
    protocol = parameters()
    tr = verify_trial(path, protocol, block, arm, keys_for("cold", protocol.resident_keys))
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
    expected_member = "0::" + cg.removeprefix("/sys/fs/cgroup")
    for snap in (raw["before"], raw["after"]):
        require(all(p["cgroup"] == expected_member for p in snap["processes"]), "Census outside budget")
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
    require(tr["epoch"] == epoch and tr["offered"] == 40000, "Epoch or foreground schedule differs")
    require(comp["block"] == block and len(comp["workers"]) == WORKERS
            and len(set(comp["backend_pids"])) == WORKERS, "Incorrect companion identities")
    per_pid = {r["pid"]: r for r in counts["processes"] if r["component"] == "postgres"}
    workers = []
    wrong = 0
    for lane, w in enumerate(comp["workers"]):
        pid = w["backend_pid"]
        require(w["worker"] == lane and pid == comp["backend_pids"][lane] and w["offered"] == PER_LANE
                and len(w["requests"]) + w["undispatched"] == PER_LANE,
                "Companion stream/count mismatch")
        previous_end = 0
        done = 0
        for n, row in enumerate(w["requests"]):
            arrival = OPEN+n/PER_LANE_HZ
            start, end = row["start"], row["end"]
            require(row["number"] == n and row["arrival"] == arrival and isfinite(end)
                    and max(arrival, previous_end) <= start < CLOSE and start <= end <= tr["resource_finished_s"],
                    "Invalid companion arrival or return")
            keys = request_keys(block, lane, n)
            wrong += (row["count"], row["sum"], row["bytes"]) != (16, sum(keys), 8192)
            previous_end = end
            done += end <= CLOSE
        backend = per_pid.get(pid)
        workers.append({"offered": PER_LANE, "started": len(w["requests"]), "completed": done,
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
            "companion_offered": PER_LANE*WORKERS, "companion_completed": completed,
            "companion_qps": completed/(CLOSE-OPEN), "companion_wrong": wrong,
            "companion_read_bytes": comp_bytes, "workers": workers, "checks": checks}


def analyze(run):
    design = load(run / "protocol.json")
    smoke = design["smoke"]
    require(type(smoke) is bool and design["orders"] == schedule(smoke) and
            design["parameters"] == asdict(parameters()), "Unexpected frozen design")
    frozen = run / "frozen-source"
    names = {str(p.relative_to(frozen)) for p in frozen.rglob("*") if p.is_file()}
    require(names == set(design["source_sha256"]) and
            {"DISTRIBUTED_TRIAL_PROTOCOL.md", "src/score_distributed.py", "src/distributed_trial.py",
             "src/distributed_lab.py", "src/distributed_companion.py", "src/linux_budget.py",
             "src/hybrid_recovery.py", "scripts/run_distributed.sh", "geode/GeodePilot.java",
             "wal_reader/read_tail.c"} <= names, "Incomplete frozen-source inventory")
    for name, digest in design["source_sha256"].items():
        require(sha256((frozen / name).read_bytes()).hexdigest() == digest, f"Hash differs for {name}")
    rate, uncapped, capped = validate_calibration(run)
    epoch = 0
    pairs = []
    qualified = True
    for block, order in schedule(smoke).items():
        arms = {}
        for arm in order:
            epoch += 1
            row = score_arm(run / f"{block}-{arm}", int(block), arm, epoch, rate, design)
            arms[arm] = row
            qualified &= all(row["checks"].values())
        d, h = arms["demand"], arms["hybrid"]
        effects = {"companion_gain_pct": 100*(h["companion_completed"]/d["companion_completed"]-1)
                   if d["companion_completed"] else None,
                   "foreground_change_pp": 100*(h["on_time"]-d["on_time"])/d["offered"],
                   "foreground_read_saving_pct": 100*(1-h["winner_disk_read_bytes"]/d["winner_disk_read_bytes"])
                   if d["winner_disk_read_bytes"] and h["winner_disk_read_bytes"] is not None else None}
        pairs.append({"block": int(block), "order": order, "arms": arms, "effects": effects})
    gates = {}
    for key, threshold in (("companion_gain_pct", 5), ("foreground_change_pp", -2),
                           ("foreground_read_saving_pct", 20)):
        values = [p["effects"][key] for p in pairs]
        avg = mean(values) if None not in values else None
        wins = sum(v is not None and (v >= -2 if key == "foreground_change_pp" else v > 0) for v in values)
        gates[key] = {"mean": avg, "threshold": threshold, "qualifying_pairs": wins,
                      "pass": avg is not None and avg >= threshold and wins >= 5}
    return {"smoke": smoke, "qualified": bool(qualified), "pass": not smoke and bool(qualified)
            and all(g["pass"] for g in gates.values()), "gates": gates, "pairs": pairs,
            "configured_read_Bps": rate, "uncapped_fio_Bps": uncapped, "capped_fio_Bps": capped}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    print(json.dumps(analyze(parser.parse_args().run), indent=2))
