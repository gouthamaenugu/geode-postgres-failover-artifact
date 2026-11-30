"""Rebuild the scale decision from offers, oracles, receipts, and source snapshots."""

import argparse
from collections import Counter
import csv
import gzip
import hashlib
import itertools
import json
import math
import random
import re
import statistics
import subprocess
from pathlib import Path


PROJECT = Path(__file__).resolve().parents[1]
ARMS = ("summary", "page", "row")
WORKLOADS = ("broad", "locality")
BUFFER_FIELDS = ("heap_blks_read", "heap_blks_hit", "idx_blks_read", "idx_blks_hit")
FORKS = {"main": 0, "fsm": 1, "vm": 2, "init": 3}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def load(path):
    return json.loads(path.read_text())


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def parse_lsn(value):
    upper, lower = value.split("/")
    return (int(upper, 16) << 32) | int(lower, 16)


def format_lsn(value):
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


def expected_keys(workload, settings, seed, count):
    rng = random.Random(seed)
    universe = list(range(1, 1 + settings["resident_keys"]))
    rng.shuffle(universe)
    cold = iter(universe)
    for _ in range(count):
        if workload == "locality" and rng.random() < settings["locality_fraction"]:
            yield rng.randrange(1, 1 + settings["locality_keys"])
        else:
            yield next(cold)


def expected_oracle_value(key):
    if key in (5, 29, 47, 101):
        return None
    value = f"{key:08d}:original"
    if key % 67 == 0:
        value += ":prefix"
    if key % 487 == 0:
        value += ":tail"
    return value


def recover_changed_pages(episode, metrics, proof):
    promotion = metrics["promotion"]
    stream = promotion["origin_tli"]
    cut = promotion["ancestor_end"]
    relation = proof["relation"]
    raw = load(episode / "staged-summaries.json")
    files = sorted(raw, key=lambda row: (row["start"], row["end"]))
    frontier = metrics["floor"]
    selected = []
    changed = {}
    for summary in files:
        start, end = summary["start"], summary["end"]
        if summary["tli"] != stream or end <= frontier or end > metrics["anchor"]:
            continue
        if start > frontier:
            break
        require(start < end, "summary range is empty or reversed")
        selected.append([stream, start, end])
        for reference in summary["contents"]:
            if reference["relation"] == relation and reference["fork"] == 0:
                require(not reference["is_limit"], "selected summary has a relation limit")
                changed[str(reference["block"])] = end
        frontier = end
    require(selected == metrics["staging"]["selected"], "wrong staged prefix")
    require(metrics["staging"]["covered_lsn_bytes"] == frontier - metrics["floor"],
            "wrong staged coverage")

    tail = load(episode / "exact-tail.json")
    require((tail["timeline"], tail["floor"], tail["end"]) == (stream, frontier, cut),
            "tail does not bridge staged prefix to the survivor")
    require(tail["read_bytes"] == metrics["tail_file_bytes"] > 0, "tail byte count mismatch")
    require(tail["page_reads"] > 0 and metrics["tail_lsn_bytes"] == cut - frontier > 0,
            "missing bounded survivor scan")
    predecessor = tail["predecessor"]
    require(0 < predecessor["start"] < predecessor["end"] <= frontier, "bad first predecessor")
    previous_start = predecessor["start"]
    previous_end = predecessor["end"]
    by_start = {}
    for record in tail["records"]:
        start, end = record["start"], record["end"]
        require(max(frontier, previous_end) <= start < end <= cut
                and record["prev"] == previous_start, "invalid tail sequence")
        require(record["rmgr"].lower() not in {"database", "storage", "tablespace", "relmap"},
                "unhandled relation lifecycle record")
        by_start[start] = record
        previous_start, previous_end = start, end
    require(by_start and previous_end == cut, "tail did not finish at the survivor")
    for block in tail["blocks"]:
        record = by_start.get(block["start"])
        require(record is not None and (block["end"], block["xid"]) ==
                (record["end"], record["xid"]), "orphaned tail block reference")
        if block["relation"] == relation and block["fork"] == 0:
            key = str(block["block"])
            changed[key] = max(changed.get(key, 0), block["end"])
    require(changed == proof["changed"], "proof does not match stated page map")
    return changed


def audit_episode(episode, settings, expected_epoch):
    metrics = load(episode / "metrics.json")
    proof = load(episode / "published-proof.json")
    arm = metrics["arm"]
    workload = metrics["workload"]
    require(metrics["seed"] == 949_100 + metrics["block"], "unexpected trace seed")
    require(episode.name == f"{workload}-{metrics['block']}-{arm}", "episode identity mismatch")
    require(proof["epoch"] == expected_epoch, "proof epoch disagrees with episode order")

    oracle = load(episode / "oracle.json")
    require(all(expected_oracle_value(int(key)) == value for key, value in oracle.items()),
            "SQL oracle disagrees with deterministic target corpus")
    with gzip.open(episode / "receipts.json.gz", "rt", encoding="utf-8") as stream:
        receipts = json.load(stream)
    resident = settings["resident_keys"]
    require(metrics["resident_keys"] == metrics["resident_pages"] == resident,
            "resident cardinality mismatch")
    require({int(key) for key in receipts} == set(range(1, resident + 1)), "missing receipts")
    require(len({receipt["block"] for receipt in receipts.values()}) == resident,
            "receipts do not span unique original blocks")
    require(all(
        receipt["relation"] == proof["relation"] and receipt["origin"] == proof["origin"]
        and receipt["value"] == f"{int(key):08d}:original"
        for key, receipt in receipts.items()
    ), "receipt provenance or stored value mismatch")

    promotion = metrics["promotion"]
    fault = metrics["fault"]
    predecessor, fork, _ = promotion["history"].split(maxsplit=2)
    cut = promotion["ancestor_end"]
    require(int(predecessor) == promotion["origin_tli"] < promotion["target_tli"]
            and parse_lsn(fork) == promotion["fork_lsn"]
            and cut == min(promotion["replay_end"], promotion["fork_lsn"]),
            "promoted ancestry mismatch")
    require(metrics["floor"] <= metrics["anchor"] < cut
            and fault["required_items_cut"] <= fault["pre_fault_replay"] <= cut
            and fault["pre_fault_replay"] <= fault["pre_fault_receive"]
            and fault["writer"]["acknowledged"] > 0
            and 0 <= fault["writer"]["disconnect_s"] <= fault["promoted_s"],
            "saved fault telemetry does not establish the live-cut condition")
    require(0 < fault["primary_down_s"] <= fault["promoted_s"] <= metrics["ready_s"]
            <= metrics["write_ack_s"] and metrics["durable_unrelated_write"],
            "promotion or unrelated durable write ordering mismatch")
    require(metrics["relation_preserved"] and
            (proof["origin"], proof["relation"], proof["floor"], proof["replay_end"])
            == (metrics["origin"], metrics["winner_relation"], metrics["floor"], cut),
            "published proof identity mismatch")

    if arm == "summary":
        require(proof["complete"] and metrics["proof_complete"] and metrics["proof_error"] is None,
                "summary arm did not publish a complete proof")
        changed = recover_changed_pages(episode, metrics, proof)
    else:
        require(not proof["complete"] and not proof["changed"], "control published summary proof")
        changed = {}

    before = metrics["source_counters_before"]
    after = metrics["source_counters_after"]
    require(before.keys() == after.keys(), "counter fields changed during service")
    deltas = {field: after[field] - value for field, value in before.items()}
    require(all(value >= 0 and value == metrics[field] for field, value in deltas.items()),
            "source counter discrepancy")
    buffer_requests = sum(deltas[field] for field in BUFFER_FIELDS)
    require(buffer_requests == metrics["heap_index_block_requests"], "buffer endpoint discrepancy")

    count = round(settings["duration_s"] * settings["offers_per_second"])
    keys = expected_keys(workload, settings, metrics["seed"], count)
    observed_keys = []
    counts = dict.fromkeys(("completed", "on_time", "certified", "expired", "wrong"), 0)
    used_source_keys = set()
    on_time_latencies = []
    routes = {}
    with (episode / "offers.csv").open(newline="") as stream:
        reader = csv.DictReader(stream)
        for index, (row, key) in enumerate(zip(reader, keys, strict=True)):
            arrival = float(row["arrived_s"])
            require(int(row["key"]) == key and arrival == index / settings["offers_per_second"],
                    f"trace discrepancy at offer {index}")
            observed_keys.append(key)
            route = row["path"]
            if row["finished_s"] == "":
                require(route == "expired" and row["value_json"] == "", "invalid expiry row")
                counts["expired"] += 1
                continue
            value = json.loads(row["value_json"])
            finished = float(row["finished_s"])
            require(math.isfinite(finished) and finished >= max(arrival, metrics["write_ack_s"]),
                    "completion precedes offer time or service readiness")
            exact = value == oracle[str(key)]
            counts["completed"] += 1
            counts["wrong"] += not exact
            if exact and finished <= arrival + settings["deadline_s"]:
                counts["on_time"] += 1
                on_time_latencies.append(finished - arrival)
            require(route in {"source", "certified"} and routes.setdefault(key, route) == route,
                    "unexpected result path or per-key route drift")
            if route == "source":
                used_source_keys.add(key)
                continue
            counts["certified"] += 1
            receipt = receipts[str(key)]
            require(arm != "row" and receipt["value"] == value and receipt["xmax"] == 0
                    and proof["floor"] <= receipt["lo"] <= receipt["hi"] <= cut,
                    "certified row fails the bound receipt checks")
            if arm == "summary":
                require(changed.get(str(receipt["block"]), 0) <= receipt["lo"],
                        "summary-certified row overlaps a change")
    require(count == metrics["offered"] == len(observed_keys)
            and counts["completed"] + counts["expired"] == count
            and set(oracle) == set(map(str, observed_keys)), "trace denominator mismatch")
    require(all(metrics[field] == value for field, value in counts.items()),
            "recorded answer totals disagree with independent rescore")
    require(len(used_source_keys) == metrics["source_revalidation_keys"],
            "deduplicated source-key count mismatch")
    require(not counts["wrong"], "completed value differs from SQL oracle")

    return {
        "workload": workload, "block": metrics["block"], "arm": arm,
        "seed": metrics["seed"], "origin": proof["origin"],
        "system_identifier": metrics["system_identifier"],
        "trace_sha256": hashlib.sha256(",".join(map(str, observed_keys)).encode()).hexdigest(),
        "oracle_sha256": sha256(episode / "oracle.json"),
        "offered": count, **counts, "heap_index_block_requests": buffer_requests,
        "source_page_blocks": metrics["source_page_blocks"],
        "source_revalidation_keys": len(used_source_keys),
        "on_time_median_ms": 1000 * statistics.median(on_time_latencies),
        "ready_ms": 1000 * metrics["ready_s"],
        "durable_write_ack_ms": 1000 * metrics["write_ack_s"],
        "anchor_advance_bytes": cut - metrics["anchor"],

        "tail_file_bytes": metrics["tail_file_bytes"],
        "staged_stock_summary_count": len(metrics["staging"]["selected"]),
    }


def native_check(episode):
    """Read stopped survivor evidence with the installed stock command-line tools."""
    metrics = load(episode / "metrics.json")
    promotion = metrics["promotion"]
    runtime = episode / "runtime"
    wal = runtime / "standby" / "pg_wal"
    tools = PROJECT / ".tools" / "pg18" / "bin"
    primary_log = (runtime / "primary.log").read_text()
    survivor_log = (runtime / "standby.log").read_text()
    require("received immediate shutdown request" in primary_log, "no native crash log")
    lifecycle = ("started streaming WAL from primary", "could not receive data from WAL stream",
                 "received promote request", f"selected new timeline ID: {promotion['target_tli']}",
                 "archive recovery complete")
    offsets = [survivor_log.find(event) for event in lifecycle]
    require(0 <= offsets[0] and offsets == sorted(set(offsets)), "native failover log sequence mismatch")
    history = wal / f"{promotion['target_tli']:08X}.history"
    require(history.read_text() == promotion["history"], "native timeline history mismatch")

    plan = load(episode.parent / f"{metrics['workload']}-{metrics['block']}-row" /
                "sample-source-plan.json")
    require(plan[0]["Plan"]["Node Type"] == "Index Only Scan", "covering row plan sample absent")
    raw_summaries = load(episode / "staged-summaries.json")
    summary_pattern = re.compile(
        r"TS (\d+), DB (\d+), REL (\d+), FORK (\w+): (block|limit) (\d+)"
    )
    relation = metrics["winner_relation"]
    selected_summaries = {}
    for timeline, start, end in metrics["staging"]["selected"]:
        path = wal / "summaries" / f"{timeline:08X}{start:016X}{end:016X}.summary"
        decoded = subprocess.check_output([tools / "pg_walsummary", "-i", path], text=True)
        actual = set()
        for line in decoded.splitlines():
            match = summary_pattern.fullmatch(line)
            require(match is not None, "unrecognized pg_walsummary output")
            ts, db, filenode, fork, kind, block = match.groups()
            if f"{ts}/{db}/{filenode}" == relation:
                actual.add((FORKS[fork], int(block), kind == "limit"))
        stored, = (summary for summary in raw_summaries
                   if (summary["tli"], summary["start"], summary["end"]) == (timeline, start, end))
        expected = {(ref["fork"], ref["block"], ref["is_limit"]) for ref in stored["contents"]
                    if ref["relation"] == relation}
        require(expected == actual, "staged summary differs from the retained stock file")
        selected_summaries[path.name] = {"sha256": sha256(path), "target_entries": len(actual)}

    exact = load(episode / "exact-tail.json")
    command = [tools / "pg_waldump", "-p", wal, "-t", str(exact["timeline"]),
               "-s", format_lsn(exact["floor"]), "-e", format_lsn(exact["end"])]
    decoded = subprocess.check_output(command, text=True, stderr=subprocess.PIPE)
    record_pattern = re.compile(
        r"^rmgr:\s+(\S+)\s+len \(rec/tot\):\s*\d+/\s*(\d+),\s*tx:\s*(\d+),\s*"
        r"lsn:\s*([\dA-F]+/[\dA-F]+),\s*prev\s+([\dA-F]+/[\dA-F]+),\s*desc:\s*(\S+)"
    )
    block_pattern = re.compile(r"blkref #\d+: rel (\d+/\d+/\d+)(?: fork (\w+))? blk (\d+)")
    records = []
    blocks = Counter()
    for line in decoded.splitlines():
        match = record_pattern.match(line)
        require(match is not None, "unrecognized pg_waldump record")
        manager, length, xid, start, previous, kind = match.groups()
        address = parse_lsn(start)
        records.append((address, parse_lsn(previous), int(xid), manager, kind))
        for locator, fork, block in block_pattern.findall(line):
            blocks[address, int(xid), locator, FORKS[fork or "main"], int(block)] += 1
    require(records == [(row["start"], row["prev"], row["xid"], row["rmgr"], row["type"])
                        for row in exact["records"]], "stock and recorded WAL sequences differ")
    require(blocks == Counter((row["start"], row["xid"], row["relation"], row["fork"], row["block"])
                              for row in exact["blocks"]), "stock and recorded block tags differ")
    last_start = records[-1][0]
    last_padded = (int(length) + 7) & ~7
    require(last_start % 8192 + last_padded <= 8192 and last_start + last_padded == exact["end"],
            "independent last-record length did not establish exact closure")
    return {
        "episode": episode.name, "history_sha256": sha256(history),
        "primary_log_sha256": sha256(runtime / "primary.log"),
        "standby_log_sha256": sha256(runtime / "standby.log"),
        "stock_records": len(records), "stock_block_references": blocks.total(),
        "stock_dump_sha256": hashlib.sha256(decoded.encode()).hexdigest(),
        "staged_stock_summaries": selected_summaries,
        "last_record_end": exact["end"], "sampled_row_scan": "Index Only Scan",
    }


def compare(candidate, control, settings, actor_claim):
    a = [episode["heap_index_block_requests"] for episode in candidate]
    b = [episode["heap_index_block_requests"] for episode in control]
    difference = [
        first["on_time"] / first["offered"] - second["on_time"] / second["offered"]
        for first, second in zip(candidate, control, strict=True)
    ]
    difference_on_time = statistics.mean(difference)
    reduction = 1 - sum(a) / sum(b)
    n = len(a)
    rng = random.Random(18471)

    def resampled_effect(sample):
        weights = Counter(sample)
        w1 = sum(count * a[index] for index, count in weights.items())
        w2 = sum(count * b[index] for index, count in weights.items())
        return 1 - w1 / w2

    sampled = sorted(resampled_effect(rng.choices(range(n), k=n)) for _ in range(10_000))
    interval = sampled[249], sampled[9749]
    exact = sorted(resampled_effect(sample) for sample in itertools.product(range(n), repeat=n))
    exact_interval = exact[math.ceil(0.025 * len(exact)) - 1], exact[math.ceil(0.975 * len(exact)) - 1]
    wins = sum(x < y for x, y in zip(a, b, strict=True))
    require(a == actor_claim["summary_requests"] and b == actor_claim["control_requests"]
            and wins == actor_claim["work_wins"]
            and math.isclose(reduction, actor_claim["aggregate_work_reduction"])
            and math.isclose(difference_on_time, actor_claim["mean_ontime_difference"], abs_tol=1e-13)
            and list(interval) == actor_claim["bootstrap_95_work_reduction"],
            "aggregate comparison discrepancy")
    passes = (
        reduction >= settings["min_work_reduction"] and wins >= settings["min_winning_blocks"]
        and interval[0] > settings["min_bootstrap_endpoint"]
        and difference_on_time >= -settings["max_ontime_loss"]
    )
    return {
        "summary_requests": sum(a), "control_requests": sum(b),
        "work_reduction": reduction, "work_wins": wins,
        "bootstrap_95_work_reduction": interval, "exact_bootstrap_95_work_reduction": exact_interval,
        "paired_on_time_difference": difference, "mean_on_time_difference": difference_on_time,
        "meets_broad_criteria": passes,
    }


def summarize(episodes):
    offered = sum(episode["offered"] for episode in episodes)
    on_time = sum(episode["on_time"] for episode in episodes)
    requests = sum(episode["heap_index_block_requests"] for episode in episodes)
    return {
        "offered": offered, "on_time_exact": on_time, "on_time_fraction": on_time / offered,
        "completed": sum(episode["completed"] for episode in episodes),
        "wrong": sum(episode["wrong"] for episode in episodes),
        "certified": sum(episode["certified"] for episode in episodes),
        "heap_index_block_requests": requests, "requests_per_offer": requests / offered,
        "requests_per_on_time_exact": requests / on_time,
        "median_ready_ms": statistics.median(episode["ready_ms"] for episode in episodes),
        "median_write_ack_ms": statistics.median(episode["durable_write_ack_ms"] for episode in episodes),
    }


def audit(run):
    protocol = load(run / "protocol.json")
    settings = protocol["settings"]
    require(not protocol["smoke"] and settings["repeats"] == 6, "unregistered trial structure")
    for name, digest in protocol["sha256"].items():
        path = run / name if name == "SCALE_PROTOCOL.md" else PROJECT / name
        require(sha256(path) == digest, f"frozen input changed: {name}")
    require(any(sha256(path) == protocol["reader_sha256"]
                for path in (PROJECT / ".tools" / "wal-reader").glob("pg18-read-tail-*")),
            "pinned executable digest unavailable")
    orders = list(itertools.permutations(ARMS))
    require(protocol["arm_orders"] == [list(order) for order in orders], "missing order permutation")
    actor = load(run / "episodes.json")
    planned = [(workload, block, arm) for workload in WORKLOADS
               for block, order in enumerate(orders, start=1) for arm in order]
    require([(row["workload"], row["block"], row["arm"]) for row in actor] == planned,
            "episode order or cardinality differs from frozen plan")
    episodes = {}
    for epoch, identity in enumerate(planned, start=1):
        episode = run / f"{identity[0]}-{identity[1]}-{identity[2]}"
        require(load(episode / "metrics.json") == actor[epoch - 1], "episode index differs from file")
        try:
            episodes[identity] = audit_episode(episode, settings, epoch)
        except (ValueError, KeyError) as error:
            raise ValueError(f"{episode.name} {error}") from error
    for field in ("origin", "system_identifier"):
        require(len({row[field] for row in episodes.values()}) == len(episodes),
                f"identity reused across episodes: {field}")

    actor_decision = load(run / "decision.json")
    comparisons = {}
    groups = {}
    for workload in WORKLOADS:
        for block in range(1, len(orders) + 1):
            matched = [episodes[workload, block, arm] for arm in ARMS]
            require(all(len({episode[field] for episode in matched}) == 1
                        for field in ("trace_sha256", "oracle_sha256", "seed")),
                    "paired arms differ in trace or oracle")
        data = {arm: [episodes[workload, block, arm] for block in range(1, len(orders) + 1)]
                for arm in ARMS}
        groups[workload] = {arm: summarize(data[arm]) for arm in ARMS}
        comparisons[workload] = {
            arm: compare(data["summary"], data[arm], settings,
                         actor_decision["comparisons"][workload][arm])
            for arm in ("page", "row")
        }
    invalid = [list(identity) for identity, row in episodes.items()
               if row["arm"] == "summary" and not row["staged_stock_summary_count"]]
    passes = not invalid and all(row["meets_broad_criteria"]
                                 for row in comparisons["broad"].values())
    require(actor_decision["invalid"] == invalid and passes == actor_decision["threshold_pass"],
            "final decision mismatch")
    native = [native_check(run / f"{workload}-1-summary") for workload in WORKLOADS]
    return {
        "protocol_sha256": sha256(run / "protocol.json"),
        "actor_decision_sha256": sha256(run / "decision.json"),
        "audit_code_sha256": sha256(Path(__file__)),
        "episodes_verified": len(episodes), "broad_gate_passed": passes,
        "ineligible_episodes_without_staged_stock_summaries": invalid,
        "groups": groups, "comparisons": comparisons, "stock_spot_checks": native,
        "episodes": list(episodes.values()),
        "scope": "Independent raw artifact regeneration for the frozen local physical-only, "
                 "read-fenced pilot. Stock WAL spot checks cover the first summary episode "
                 "in each workload. The PostgreSQL endpoint counts target relation heap and "
                 "index buffer requests. It is not a measurement of server CPU, WAL summary "
                 "production, whole-system CPU, or physical device I/O.",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    args = parser.parse_args()
    result = audit(args.run.resolve())
    output = args.run / "independent-audit.json"
    output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(f"Verified {result['episodes_verified']} episodes. Broad gate passed "
          f"{result['broad_gate_passed']}. {output}")


if __name__ == "__main__":
    main()
