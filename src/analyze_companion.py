"""Replay the foreground and companion evidence for a frozen failover run."""

import argparse
import csv
from dataclasses import asdict, replace
from fractions import Fraction
from hashlib import sha256
import json
import math
from pathlib import Path
from statistics import mean

from hybrid_recovery import MIN_BASELINE_BYTES, Protocol, delta, keys_for, load, verify_trial


START = 0.65
STOP = 1.85
LATEST_FIRST_START = 0.675
WINDOW = 1.20
ARM_FIELDS = (
    "offered", "completed", "on_time", "wrong", "expired", "certified", "first_certified",
    "first_before", "first_after", "geode_queries", "geode_keys", "source_revalidation_queries",
    "source_revalidation_keys", "source_backend_read_ms", "backend_relation_read_bytes",
    "winner_disk_read_bytes", "host_device_read_bytes", "cpu_total_ns", "worker_cpu_ns",
    "winner_residency", "write_ack_s", "service_started_s", "service_finished_s",
    "resource_finished_s", "activated_s",
)
TOTAL_FIELDS = (
    "offered", "completed", "on_time", "expired", "wrong", "certified", "first_certified",
    "geode_queries", "geode_keys", "source_revalidation_queries", "source_revalidation_keys",
    "companion_started", "companion_completed", "companion_wrong", "companion_straddlers",
    "winner_disk_read_bytes", "companion_disk_read_bytes", "backend_relation_read_bytes",
    "host_device_read_bytes", "cpu_total_ns", "geode_cpu_ns", "worker_cpu_ns",
)


def check_design(run):
    design = load(run / "protocol.json")
    smoke = design["smoke"]
    if type(smoke) is not bool:
        raise ValueError("Run must declare whether it is a smoke test")
    blocks = [800] if smoke else range(801, 807)
    orders = {str(b): ["demand", "hybrid"] if b % 2 else ["hybrid", "demand"] for b in blocks}
    protocol = replace(Protocol(), batch_hold_s=0.012)
    keys = keys_for("cold", protocol.resident_keys)
    if design["orders"] != orders or design["parameters"] != asdict(protocol) or design["keys"] != keys:
        raise ValueError("Unexpected schedule, foreground parameters or cold keys")
    frozen = run / "frozen-source"
    files = {str(file.relative_to(frozen)) for file in frozen.rglob("*") if file.is_file()}
    required = {"COMPANION_IO_PROTOCOL.md", "src/companion_io.py", "src/companion_workload.py",
                "src/hybrid_recovery.py", "src/scale_pilot.py", "src/scale_fixture.py",
                "src/matched_serving.py", "src/recovery_resource.py", "geode/GeodePilot.java",
                "wal_reader/read_tail.c"}
    hashes = design["source_sha256"]
    if files != set(hashes) or not required <= files:
        raise ValueError("Incomplete frozen source manifest")
    for name, digest in hashes.items():
        if sha256((frozen / name).read_bytes()).hexdigest() != digest:
            raise ValueError(f"Source digest mismatch for {name}")
    expected = {f"{b}-{arm}" for b, arms in orders.items() for arm in arms}
    actual = {p.name for p in run.iterdir() if p.is_dir() and p.name.split("-")[0].isdigit()}
    if actual != expected:
        raise ValueError(f"Trial directories disagree with schedule: {sorted(actual ^ expected)}")
    return smoke, orders, protocol, keys


def check_foreground_hold(folder, hold):
    """Replay the release rule on the first offered key of each completed batch."""
    batches = iter(load(folder / "serving.json")["batches"])
    last = None
    with (folder / "offers.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            if row["finished_s"] and row["finished_s"] != last:
                batch = next(batches)
                if batch["started_s"] < float(row["arrived_s"]) + hold:
                    raise ValueError(f"Foreground started before the 12 ms release at {folder}")
                last = row["finished_s"]


def worker_result(block, worker, record, backend, trial):
    requests = record["requests"]
    previous = trial["write_ack_s"]
    completed = wrong = 0
    for number, request in enumerate(requests):
        keys = [1 + worker * 65536 + (40503 * (16 * number + j) + 1009 * block + 8191 * worker) % 65536
                for j in range(16)]
        if request["request"] != number or request["keys"] != keys:
            raise ValueError(f"Wrong lookup stream at {block}/{trial['arm']}/{worker}/{number}")
        start, end = request["start_s"], request["end_s"]
        if (not all(map(math.isfinite, (start, end))) or not previous <= start <= end
                or not START <= start < STOP or end > trial["resource_finished_s"]):
            raise ValueError(f"Invalid query timing at {block}/{trial['arm']}/{worker}/{number}")
        previous = end
        completed += end <= STOP
        wrong += (request["count"], request["id_sum"], request["payload_bytes"]) != (16, sum(keys), 8192)
    return {
        "worker": worker, "backend_pid": record["backend_pid"],
        "start_abstime": backend["start_abstime"] if backend else None,
        "disk_read_bytes": backend["disk_read_bytes"] if backend else None,
        "started": len(requests), "completed": completed, "wrong": wrong,
        "first_start_s": requests[0]["start_s"] if requests else None,
        "last_end_s": requests[-1]["end_s"] if requests else None,
        "straddler": requests[-1] if requests and requests[-1]["end_s"] > STOP else None,
    }


def score_arm(folder, protocol, keys, block, arm, epoch):
    trial = verify_trial(folder, protocol, block, arm, keys)
    if trial["epoch"] != epoch or trial["offered"] != 10000:
        raise ValueError(f"Unexpected trial epoch or offer count at {folder}")
    check_foreground_hold(folder, protocol.batch_hold_s)
    raw = load(folder / "resources.json")
    usage = delta(raw["before"], raw["after"])
    companion = load(folder / "companion.json")
    pids = companion["backend_pids"]
    workers = companion["workers"]
    if (companion["block"] != block or len(workers) != 4 or len(pids) != 4 or len(set(pids)) != 4
            or any(type(pid) is not int or pid <= 0 for pid in pids)):
        raise ValueError(f"Invalid companion identities at {folder}")
    for snap in (raw["before"], raw["after"]):
        observed = [proc["pid"] for proc in snap["processes"]]
        if len(observed) != len(set(observed)):
            raise ValueError(f"Duplicate process identity in census at {folder}")
    postgres = {row["pid"]: row for row in usage["processes"] if row["component"] == "postgres"}
    winner = [row for row in postgres.values() if row["role"] == "winner:backend"]
    reports = []
    for i, worker in enumerate(workers):
        if worker["worker"] != i or worker["backend_pid"] != pids[i]:
            raise ValueError(f"Mismatch between worker and connection identities at {folder}")
        backend = postgres.get(pids[i])
        if backend is not None and backend["role"] != "standby:child":
            raise ValueError(f"Companion PID mapped to an unexpected PostgreSQL role at {folder}")
        reports.append(worker_result(block, i, worker, backend, trial))
    reads = [w["disk_read_bytes"] for w in reports]
    combined = sum(reads) if None not in reads else None
    complete = (all(group["complete"] for group in usage["groups"].values())
                and not usage["sampling_errors"] and len(winner) == 1 and combined is not None
                and trial["cpu_total_ns"] is not None and trial["host_device_read_bytes"] is not None)
    cold = {"heap": 0, "index": 0}
    checks = {
        "cold_winner": trial["winner_residency"] == cold, "cold_companion": companion["residency"] == cold,
        "complete_census": complete,
        "companion_volume": combined is not None and combined >= MIN_BASELINE_BYTES,
        "demand_volume": arm != "demand" or (
            trial["winner_disk_read_bytes"] is not None and trial["winner_disk_read_bytes"] >= MIN_BASELINE_BYTES),
        "timely_starts": all(w["first_start_s"] is not None and w["first_start_s"] <= LATEST_FIRST_START
                             for w in reports),
        "all_workers_progressed": all(w["completed"] > 0 for w in reports),
        "hybrid_certified": arm != "hybrid" or trial["first_certified"] > 0,
    }
    proof = trial["background"]
    finished = sum(w["completed"] for w in reports)
    return {
        **{k: trial[k] for k in ARM_FIELDS}, "epoch": epoch, "checks": checks,
        "route": proof["route"] if proof else "demand-sql",
        "proof_started_s": proof["proof_started_s"] if proof else None,
        "proof_ready_s": proof["proof_ready_s"] if proof else None,
        "published_s": proof["published_s"] if proof else None,
        "census_groups": usage["groups"], "geode_cpu_ns": usage["groups"]["geode"]["cpu_ns"],
        "companion_residency": companion["residency"], "companion_disk_read_bytes": combined,
        "companion_started": sum(w["started"] for w in reports), "companion_completed": finished,
        "companion_qps": finished / WINDOW, "companion_wrong": sum(w["wrong"] for w in reports),
        "companion_straddlers": sum(w["straddler"] is not None for w in reports), "workers": reports,
    }


def paired_effects(demand, hybrid):
    def change(key, sign):
        a, b = demand[key], hybrid[key]
        return Fraction(sign * 100 * (b - a), a) if a and b is not None else None

    return {
        "companion_gain_pct": change("companion_completed", 1),
        "foreground_on_time_delta_pp": Fraction(100 * (hybrid["on_time"] - demand["on_time"]), 10000),
        "winner_read_savings_pct": change("winner_disk_read_bytes", -1),
    }


def totals(rows):
    return {key: sum(r[key] for r in rows) if all(r[key] is not None for r in rows) else None
            for key in TOTAL_FIELDS}


def analyze(run):
    smoke, orders, protocol, keys = check_design(run)
    blocks, effects = [], []
    epoch = 0
    for b, order in orders.items():
        arms = {}
        for arm in order:
            epoch += 1
            arms[arm] = score_arm(run / f"{b}-{arm}", protocol, keys, int(b), arm, epoch)
        effect = paired_effects(arms["demand"], arms["hybrid"])
        effects.append(effect)
        blocks.append({"block": int(b), "order": order, "arms": arms,
                       "effects": {k: float(v) if v is not None else None for k, v in effect.items()}})
    gates = {}
    for name, minimum in (("companion_gain_pct", 5), ("foreground_on_time_delta_pp", -2),
                          ("winner_read_savings_pct", 20)):
        values = [row[name] for row in effects if row[name] is not None]
        average = mean(values) if len(values) == len(effects) else None
        qualifying = sum(v >= minimum if name == "foreground_on_time_delta_pp" else v > 0 for v in values)
        gates[name] = {"mean": float(average) if average is not None else None, "minimum_mean": minimum,
                       "qualifying_blocks": qualifying, "required_blocks": 5,
                       "pass": average is not None and average >= minimum and qualifying >= 5}
    rows = [r for pair in blocks for r in pair["arms"].values()]
    valid = all(all(r["checks"].values()) for r in rows)
    all_correct = all(r["wrong"] == r["companion_wrong"] == 0 for r in rows)
    return {
        "smoke": smoke, "eligible": not smoke and valid, "trial_checks_pass": valid, "all_correct": all_correct,
        "pass": not smoke and valid and all_correct and all(gate["pass"] for gate in gates.values()),
        "gates": gates, "totals": totals(rows),
        "totals_by_arm": {arm: totals([pair["arms"][arm] for pair in blocks]) for arm in ("demand", "hybrid")},
        "blocks": blocks,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    print(json.dumps(analyze(parser.parse_args().run), indent=2, allow_nan=False))
