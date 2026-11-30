"""Replay the batching study and evaluate the thresholds in its frozen protocol."""

import argparse
import csv
from dataclasses import asdict, replace
from hashlib import sha256
import json
from pathlib import Path
from statistics import mean, median

from batch_hold import ARMS, ORDERS
from hybrid_recovery import MIN_BASELINE_BYTES, Protocol, delta, keys_for, load, verify_trial


def verified_arms(run):
    design = load(run / "protocol.json")
    keys = keys_for("cold", Protocol().resident_keys)
    orders = {str(block): codes for block, codes in ORDERS.items()}
    if (design["parameters"] != asdict(Protocol()) or design["orders"] != orders
            or design["arms"] != {k: list(v) for k, v in ARMS.items()} or design["keys"] != keys):
        raise ValueError("Run design disagrees with the scheduled experiment")
    for name, digest in design["source_sha256"].items():
        if sha256((run / "frozen-source" / name).read_bytes()).hexdigest() != digest:
            raise ValueError(f"Frozen source digest differs for {name}")
    fields = ("offered", "completed", "on_time", "wrong", "expired", "first_certified",
              "geode_queries", "geode_keys", "source_revalidation_queries", "source_revalidation_keys",
              "cpu_total_ns", "worker_cpu_ns", "host_device_read_bytes", "winner_disk_read_bytes",
              "winner_residency", "write_ack_s", "activated_s")
    pairs = []
    for block, codes in ORDERS.items():
        rows = {}
        for position, code in enumerate(codes):
            arm, ms = ARMS[code]
            label = f"{arm}{ms}"
            folder = run / f"{block}-{label}"
            protocol = replace(Protocol(), batch_hold_s=ms / 1000)
            row = verify_trial(folder, protocol, block, arm, keys)
            if row["epoch"] != 4 * (block - min(ORDERS)) + position + 1:
                raise ValueError(f"Epoch does not match scheduled position for {folder}")
            samples = load(folder / "resources.json")
            usage = delta(samples["before"], samples["after"])
            rows[label] = {key: row[key] for key in fields}
            with (folder / "offers.csv").open(newline="") as stream:
                completed_ms = [1000 * (float(record["finished_s"]) - float(record["arrived_s"]))
                                for record in csv.DictReader(stream) if record["finished_s"]]
            rows[label]["median_completed_latency_ms"] = median(completed_ms)
            rows[label]["geode_cpu_ns"] = usage["groups"]["geode"]["cpu_ns"]
            rows[label]["proof_route"] = row["background"]["route"] if row["background"] else None
            rows[label]["published_s"] = row["background"]["published_s"] if row["background"] else None
        pairs.append({"block": block, "arms": rows})
    return pairs


def comparison(pairs, baseline, metric, threshold, deadline=False):
    effects = []
    for pair in pairs:
        treatment = pair["arms"]["hybrid12"]
        control = pair["arms"][baseline]
        if deadline:
            effect = 100 * (treatment["on_time"] - control["on_time"]) / control["offered"]
        elif treatment[metric] is None or control[metric] is None or control[metric] <= 0:
            return {"pass": False, "reason": "missing counter or nonpositive baseline"}
        else:
            effect = 100 * (1 - treatment[metric] / control[metric])
        effects.append(effect)
    wins = sum(value >= threshold if deadline else value > 0 for value in effects)
    return {"effects": effects, "mean": mean(effects), "qualifying_blocks": wins,
            "pass": mean(effects) >= threshold and wins >= 3}


def analyze(run):
    pairs = verified_arms(run)
    rows = [row for pair in pairs for row in pair["arms"].values()]
    totals = {k: sum(row[k] for row in rows) for k in ("offered", "completed", "on_time", "wrong", "expired")}
    eligible = all(row["winner_residency"] == {"heap": 0, "index": 0}
                   and all(row[k] is not None for k in ("geode_cpu_ns", "cpu_total_ns", "host_device_read_bytes",
                                                         "winner_disk_read_bytes")) for row in rows)
    for pair in pairs:
        for label, row in pair["arms"].items():
            if label.startswith("demand"):
                eligible &= all(row[k] is not None and row[k] >= MIN_BASELINE_BYTES
                                for k in ("winner_disk_read_bytes", "host_device_read_bytes"))
            else:
                eligible &= row["first_certified"] > 0
    gates = {"gateway_calls": comparison(pairs, "hybrid4", "geode_queries", 25),
             "geode_cpu": comparison(pairs, "hybrid4", "geode_cpu_ns", 20),
             "total_cpu": comparison(pairs, "hybrid4", "cpu_total_ns", 10),
             "on_time_vs_demand12": comparison(pairs, "demand12", "on_time", -2, True),
             "on_time_vs_hybrid4": comparison(pairs, "hybrid4", "on_time", -2, True),
             "host_reads_vs_demand12": comparison(pairs, "demand12", "host_device_read_bytes", 20)}
    return {"pass": eligible and totals["wrong"] == 0 and all(g["pass"] for g in gates.values()),
            "eligible": eligible, "totals": totals, "gates": gates, "blocks": pairs}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    args = parser.parse_args()
    print(json.dumps(analyze(args.run), indent=2, allow_nan=False))
