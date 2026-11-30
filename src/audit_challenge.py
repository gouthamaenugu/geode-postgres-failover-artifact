"""Independently regenerate the closed-summary, full-WAL and bulk SQL challenge."""

import argparse
from collections import Counter
import csv
import gzip
import hashlib
import itertools
import json
import math
from pathlib import Path
import re
import statistics
import subprocess

from audit_scale import (
    BUFFER_FIELDS,
    FORKS,
    PROJECT,
    WORKLOADS,
    compare,
    expected_keys,
    expected_oracle_value,
    format_lsn,
    load,
    parse_lsn,
    recover_changed_pages,
    require,
    sha256,
    summarize,
)


ARMS = ("summary", "wal-only", "bulk")
BULK_SQL = "SELECT id, value FROM items ORDER BY id"


def audit_episode(episode, settings, epoch, staging_limit):
    row = load(episode / "metrics.json")
    proof = load(episode / "published-proof.json")
    arm, workload = row["arm"], row["workload"]
    require(episode.name == f"{workload}-{row['block']}-{arm}"
            and row["seed"] == 949_100 + row["block"], "bad episode identity")
    cut = row["promotion"]["ancestor_end"]
    promotion = row["promotion"]
    fault = row["fault"]
    predecessor, fork, _ = promotion["history"].split(maxsplit=2)
    require(int(predecessor) == promotion["origin_tli"] < promotion["target_tli"]
            and parse_lsn(fork) == promotion["fork_lsn"]
            and cut == min(promotion["replay_end"], promotion["fork_lsn"]),
            "promoted ancestry mismatch")
    require(row["floor"] <= row["anchor"] < cut
            and fault["required_items_cut"] <= fault["pre_fault_replay"] <= cut
            and fault["pre_fault_replay"] <= fault["pre_fault_receive"]
            and fault["writer"]["acknowledged"] > 0
            and 0 <= fault["writer"]["disconnect_s"] <= fault["promoted_s"],
            "saved fault telemetry does not establish the live-cut condition")
    require(0 < fault["primary_down_s"] <= fault["promoted_s"] <= row["ready_s"]
            <= row["write_ack_s"] and row["durable_unrelated_write"],
            "promotion or unrelated durable write ordering mismatch")
    require(row["relation_preserved"] and
            (proof["epoch"], proof["origin"], proof["relation"], proof["floor"], proof["replay_end"])
            == (epoch, row["origin"], row["winner_relation"], row["floor"], cut),
            "incorrect proof identity")
    readiness = row["staging"]
    wait = readiness["closed_wait_s"]
    require(math.isfinite(wait) and wait >= 0, "invalid closed-summary wait")
    if not readiness["closed_ready"]:
        require(wait >= staging_limit, "closed summary wait stopped early")
    if arm == "summary" and readiness["closed_ready"]:
        require(bool(readiness["selected"]), "ready summary was unavailable to treatment")
    require(arm == "summary" or not readiness["selected"], "control staged summaries")

    resident = settings["resident_keys"]
    with gzip.open(episode / "receipts.json.gz", "rt", encoding="utf-8") as stream:
        receipts = json.load(stream)
    require(row["resident_keys"] == row["resident_pages"] == resident
            and {int(k) for k in receipts} == set(range(1, resident + 1))
            and len({receipt["block"] for receipt in receipts.values()}) == resident,
            "resident set is incomplete or repeats a page")
    require(all(
        receipt["origin"] == proof["origin"] and receipt["relation"] == proof["relation"]
        and receipt["value"] == f"{int(k):08d}:original" for k, receipt in receipts.items()
    ), "bad receipt")

    require(row["proof_complete"] == proof["complete"], "published proof metadata mismatch")
    changed = {}
    if arm == "bulk":
        require(not proof["complete"] and not proof["changed"] and not row["region_queries"],
                "bulk SQL used Geode recovery")
        require(row["bulk_queries"] == 1 and row["bulk_rows"] == sum(
            expected_oracle_value(k) is not None for k in range(1, resident + 1)
        ), "bulk statement did not reconstruct the exact resident domain")
        require(not row["source_revalidation_queries"]
                and row["source_revalidation_keys"] == resident,
                "bulk statement missed resident keys or issued demand SQL")
        require(row["bulk_reconstruction_s"] > 0 and row["tail_prepare_s"] is None
                and row["tail_lsn_bytes"] is None and row["tail_file_bytes"] is None,
                "bulk costs not separated from the WAL treatments")
    else:
        require(row["bulk_queries"] == 0 and row["bulk_rows"] == 0
                and row["bulk_reconstruction_s"] is None and row["tail_prepare_s"] > 0,
                "WAL treatment used bulk SQL")
        if proof["complete"]:
            require(row["proof_error"] is None, "completed proof has a recorded error")
            changed = recover_changed_pages(episode, row, proof)
        if arm == "wal-only":
            require(not load(episode / "staged-summaries.json"), "full-WAL arm consumed stage data")
            require(row["tail_lsn_bytes"] == cut - row["floor"], "full WAL does not start at floor")
    require(row["source_page_queries"] == row["source_page_blocks"] == 0,
            "unexpected page queries in challenge")

    before = row["source_counters_before"]
    after = row["source_counters_after"]
    require(before.keys() == after.keys(), "counter fields changed during service")
    deltas = {field: after[field] - value for field, value in before.items()}
    require(all(value >= 0 and value == row[field] for field, value in deltas.items()),
            "source counter discrepancy")
    requests = sum(deltas[field] for field in BUFFER_FIELDS)
    require(requests == row["heap_index_block_requests"], "buffer endpoint mismatch")

    oracle = load(episode / "oracle.json")
    require(all(expected_oracle_value(int(k)) == answer for k, answer in oracle.items()),
            "SQL oracle differs from independently computed fixture")
    count = round(settings["duration_s"] * settings["offers_per_second"])
    keys = expected_keys(workload, settings, row["seed"], count)
    observed_keys = []
    used_source_keys = set()
    routes = {}
    counts = dict.fromkeys(("completed", "on_time", "certified", "expired", "wrong"), 0)
    with (episode / "offers.csv").open(newline="") as stream:
        for idx, (answer, key) in enumerate(zip(csv.DictReader(stream), keys, strict=True)):
            arrival = float(answer["arrived_s"])
            require(int(answer["key"]) == key and arrival == idx / settings["offers_per_second"],
                    "offered trace differs from the registered seeds")
            observed_keys.append(key)
            route = answer["path"]
            if not answer["finished_s"]:
                require(route == "expired" and not answer["value_json"], "invalid expiry")
                counts["expired"] += 1
                continue
            finished = float(answer["finished_s"])
            require(math.isfinite(finished) and finished >= max(row["write_ack_s"], arrival),
                    "completion precedes offer or service readiness")
            value = json.loads(answer["value_json"])
            exact = value == oracle[str(key)]
            counts["completed"] += 1
            counts["wrong"] += not exact
            counts["on_time"] += exact and finished <= arrival + settings["deadline_s"]
            require(routes.setdefault(key, route) == route, "memoized key changed route")
            if route == "source":
                used_source_keys.add(key)
                continue
            require(route == "certified" and arm != "bulk" and proof["complete"],
                    "invalid certified route")
            counts["certified"] += 1
            receipt = receipts[str(key)]
            require(value == receipt["value"] and receipt["xmax"] == 0
                    and proof["floor"] <= receipt["lo"] <= receipt["hi"] <= cut
                    and changed.get(str(receipt["block"]), 0) <= receipt["lo"],
                    "certified value fails reconstructed receipt gate")

    require(count == row["offered"] == len(observed_keys)
            and count == counts["completed"] + counts["expired"]
            and set(oracle) == set(map(str, observed_keys)), "offer denominator mismatch")
    require(all(value == row[field] for field, value in counts.items()), "answer totals disagree")
    if arm != "bulk":
        require(len(used_source_keys) == row["source_revalidation_keys"], "demand replay count differs")
    invalid = (bool(counts["wrong"]) or not readiness["closed_ready"] or
               arm != "bulk" and (not proof["complete"] or not row["tail_file_bytes"]))
    return {
        "workload": workload, "block": row["block"], "arm": arm,
        "origin": row["origin"], "system_identifier": row["system_identifier"],
        "trace_sha256": hashlib.sha256(",".join(map(str, observed_keys)).encode()).hexdigest(),
        "oracle_sha256": sha256(episode / "oracle.json"),
        "offered": count, **counts, "heap_index_block_requests": requests,
        "buffer_deltas": {field: deltas[field] for field in BUFFER_FIELDS},
        "source_keys_consumed": len(used_source_keys), "bulk_rows": row["bulk_rows"],
        "bulk_queries": row["bulk_queries"], "bulk_memo_keys": resident if arm == "bulk" else 0,
        "closed_wait_s": wait, "closed_ready": readiness["closed_ready"],
        "staging_s": readiness["seconds"], "publish_s": row["publish_s"],
        "ready_ms": 1000 * row["ready_s"],
        "durable_write_ack_ms": 1000 * row["write_ack_s"],
        "tail_file_bytes": row["tail_file_bytes"], "tail_lsn_bytes": row["tail_lsn_bytes"],
        "tail_prepare_s": row["tail_prepare_s"], "bulk_reconstruction_s": row["bulk_reconstruction_s"],
        "application_source_query_s": row["application_source_query_s"],
        "geode_query_s": row["geode_query_s"], "invalid": bool(invalid),
    }


STOCK_RECORD = re.compile(
    r"^rmgr:\s+(\S+)\s+len \(rec/tot\):\s*\d+/\s*(\d+),\s*tx:\s*(\d+),\s*"
    r"lsn:\s*([\dA-F]+/[\dA-F]+),\s*prev\s+([\dA-F]+/[\dA-F]+),\s*desc:\s*(\S+)"
)
STOCK_BLOCK = re.compile(r"blkref #\d+: rel (\d+/\d+/\d+)(?: fork (\w+))? blk (\d+)")
STOCK_SUMMARY = re.compile(r"TS (\d+), DB (\d+), REL (\d+), FORK (\w+): (block|limit) (\d+)")


def stock_check(episode):
    metrics = load(episode / "metrics.json")
    runtime = episode / "runtime"
    wal = runtime / "standby" / "pg_wal"
    binaries = PROJECT / ".tools" / "pg18" / "bin"
    promotion = metrics["promotion"]
    history = wal / f"{promotion['target_tli']:08X}.history"
    require(history.read_text() == promotion["history"], "native timeline history mismatch")
    require("received immediate shutdown request" in (runtime / "primary.log").read_text(),
            "primary log does not record immediate shutdown")
    survivor_log = (runtime / "standby.log").read_text()
    events = ("started streaming WAL from primary", "could not receive data from WAL stream",
              "received promote request", f"selected new timeline ID: {promotion['target_tli']}",
              "archive recovery complete")
    offsets = [survivor_log.find(event) for event in events]
    require(0 <= offsets[0] and offsets == sorted(set(offsets)), "native failover sequence mismatch")
    base = {
        "episode": episode.name, "history_sha256": sha256(history),
        "primary_log_sha256": sha256(runtime / "primary.log"),
        "standby_log_sha256": sha256(runtime / "standby.log"),
    }
    if metrics["arm"] == "bulk":
        plan = load(episode / "sample-source-plan.json")[0]["Plan"]
        require(plan["Relation Name"] == "items", "bulk plan targets the wrong relation")
        return {**base, "sample_bulk_plan": plan["Node Type"]}
    exact = load(episode / "exact-tail.json")
    command = [binaries / "pg_waldump", "-p", wal, "-t", str(exact["timeline"]),
               "-s", format_lsn(exact["floor"]), "-e", format_lsn(exact["end"])]
    decoded = subprocess.check_output(command, text=True, stderr=subprocess.PIPE)
    records = []
    blocks = Counter()
    for line in decoded.splitlines():
        match = STOCK_RECORD.match(line)
        require(match is not None, "unrecognized stock WAL record")
        manager, length, xid, start, previous, kind = match.groups()
        address = parse_lsn(start)
        records.append((address, parse_lsn(previous), int(xid), manager, kind))
        for locator, fork, block in STOCK_BLOCK.findall(line):
            blocks[address, int(xid), locator, FORKS[fork or "main"], int(block)] += 1
    require(records == [(r["start"], r["prev"], r["xid"], r["rmgr"], r["type"])
                        for r in exact["records"]], "stock and recorded WAL sequences differ")
    require(blocks == Counter((r["start"], r["xid"], r["relation"], r["fork"], r["block"])
                              for r in exact["blocks"]), "stock and recorded WAL references differ")
    last_start = records[-1][0]
    last_padded = (int(length) + 7) & ~7
    require(last_start % 8192 + last_padded <= 8192 and last_start + last_padded == exact["end"],
            "stock record length did not prove the terminal WAL boundary")

    raw_summaries = load(episode / "staged-summaries.json")
    selected_summaries = {}
    for timeline, start, end in metrics["staging"]["selected"]:
        path = wal / "summaries" / f"{timeline:08X}{start:016X}{end:016X}.summary"
        output = subprocess.check_output([binaries / "pg_walsummary", "-i", path], text=True)
        actual = set()
        for line in output.splitlines():
            match = STOCK_SUMMARY.fullmatch(line)
            require(match is not None, "unrecognized stock summary row")
            ts, db, filenode, fork, kind, block = match.groups()
            if f"{ts}/{db}/{filenode}" == metrics["winner_relation"]:
                actual.add((FORKS[fork], int(block), kind == "limit"))
        source, = (r for r in raw_summaries if (r["tli"], r["start"], r["end"]) == (timeline, start, end))
        expected = {(r["fork"], r["block"], r["is_limit"]) for r in source["contents"]
                    if r["relation"] == metrics["winner_relation"]}
        require(actual == expected, "staged summary differs from the retained stock file")
        selected_summaries[path.name] = {"sha256": sha256(path), "target_entries": len(actual)}
    return {
        **base, "staged_stock_summaries": selected_summaries,
        "stock_records": len(records), "stock_block_references": blocks.total(),
        "stock_dump_sha256": hashlib.sha256(decoded.encode()).hexdigest(),
        "last_record_end": exact["end"],
    }


def group_costs(rows):
    medians = {}
    for field in ("closed_wait_s", "staging_s", "publish_s", "tail_file_bytes", "tail_lsn_bytes",
                  "tail_prepare_s", "bulk_reconstruction_s", "application_source_query_s",
                  "geode_query_s"):
        measured = [row[field] for row in rows if row[field] is not None]
        medians[field] = statistics.median(measured) if measured else None
    return {
        "medians": medians,
        "buffer_deltas_totals": {field: sum(row["buffer_deltas"][field] for row in rows)
                                 for field in BUFFER_FIELDS},
        "total_distinct_consumed_source_keys": sum(row["source_keys_consumed"] for row in rows),
        "total_bulk_queries": sum(row["bulk_queries"] for row in rows),
        "total_bulk_returned_rows": sum(row["bulk_rows"] for row in rows),
        "total_bulk_memo_keys": sum(row["bulk_memo_keys"] for row in rows),
        "closed_ready_episodes": sum(row["closed_ready"] for row in rows),
    }


def audit(run):
    protocol = load(run / "protocol.json")
    settings = protocol["settings"]
    require(not protocol["smoke"] and protocol["bulk_sql"] == BULK_SQL
            and settings["repeats"] == 6, "missing counted version settings")
    for name, digest in protocol["sha256"].items():
        path = run / name if name == "SCALE_CHALLENGE.md" else PROJECT / name
        require(sha256(path) == digest, f"frozen input changed: {name}")
    require(any(sha256(path) == protocol["reader_sha256"]
                for path in (PROJECT / ".tools" / "wal-reader").glob("pg18-read-tail-*")),
            "pinned executable digest unavailable")

    orders = list(itertools.permutations(ARMS))
    require(protocol["arm_orders"] == [list(order) for order in orders], "missing order permutation")
    planned = [(workload, block, arm) for workload in WORKLOADS
               for block, order in enumerate(orders, start=1) for arm in order]
    actor = load(run / "episodes.json")
    require([(row["workload"], row["block"], row["arm"]) for row in actor] == planned,
            "episode order or count differs from the registered plan")
    episodes = {}
    for epoch, identity in enumerate(planned, start=1):
        episode = run / f"{identity[0]}-{identity[1]}-{identity[2]}"
        require(load(episode / "metrics.json") == actor[epoch - 1], "episode index differs from file")
        try:
            episodes[identity] = audit_episode(episode, settings, epoch, protocol["staging_limit_s"])
        except (KeyError, ValueError) as error:
            raise ValueError(f"{episode.name} {error}") from error
    for field in ("origin", "system_identifier"):
        require(len({row[field] for row in episodes.values()}) == len(episodes),
                f"identity reused across trials: {field}")

    actor_decision = load(run / "decision.json")
    comparisons = {}
    groups = {}
    for workload in WORKLOADS:
        data = {arm: [episodes[workload, block, arm] for block in range(1, len(orders) + 1)]
                for arm in ARMS}
        for triplet in zip(*(data[arm] for arm in ARMS), strict=True):
            require(all(len({row[field] for row in triplet}) == 1
                        for field in ("trace_sha256", "oracle_sha256")),
                    "paired arms differ in trace or oracle")
        groups[workload] = {
            arm: {**summarize(rows), **group_costs(rows)} for arm, rows in data.items()
        }
        claim = actor_decision["comparisons"][workload]
        summary, full, bulk = (data[arm] for arm in ARMS)
        comparisons[workload] = {
            "summary_versus_bulk_sql": compare(
                summary, bulk, settings, {**claim, "control_requests": claim["bulk_requests"]}
            )
        }
        for claim_key, field, rows in (
            ("summary_file_bytes", "tail_file_bytes", summary),
            ("full_scan_file_bytes", "tail_file_bytes", full),
            ("summary_prepare_s", "tail_prepare_s", summary),
            ("full_scan_prepare_s", "tail_prepare_s", full),
        ):
            require(claim[claim_key] == [row[field] for row in rows], "WAL cost comparison mismatch")
        costs = {}
        for field in ("tail_file_bytes", "tail_prepare_s"):
            costs[field] = [left[field] - right[field] for left, right in zip(summary, full, strict=True)]
        comparisons[workload]["summary_minus_wal_only"] = {
            **costs,
            "on_time_fraction": [(left["on_time"] - right["on_time"]) / left["offered"]
                                 for left, right in zip(summary, full, strict=True)],
            "heap_index_block_requests": [left["heap_index_block_requests"] - right["heap_index_block_requests"]
                                          for left, right in zip(summary, full, strict=True)],
        }
    invalid = [list(identity) for identity, row in episodes.items() if row["invalid"]]
    passes = not invalid and comparisons["broad"]["summary_versus_bulk_sql"]["meets_broad_criteria"]
    require(invalid == actor_decision["invalid"] and passes == actor_decision["threshold_pass"],
            "broad gate discrepancy")
    native = [stock_check(run / f"{workload}-1-{arm}") for workload in WORKLOADS for arm in ARMS]
    return {
        "protocol_sha256": sha256(run / "protocol.json"),
        "actor_decision_sha256": sha256(run / "decision.json"),
        "audit_code_sha256": sha256(Path(__file__)),
        "shared_audit_code_sha256": sha256(Path(__file__).with_name("audit_scale.py")),
        "episodes_verified": len(episodes), "broad_gate_passed": passes,
        "invalid": invalid, "groups": groups, "comparisons": comparisons,
        "stock_spot_checks": native, "episodes": list(episodes.values()),
        "scope": "Independent rescoring of the frozen read-fenced physical replication challenge. "
                 "Readiness waits were a common experimental condition. Consumed bulk memo keys "
                 "were counted from completed offers, and bulk query cost includes every fetched "
                 "row. A saved EXPLAIN is a plan sample, and the single timed SQL statement is "
                 "verified in the frozen driver with zero observed demand reads. Buffer requests "
                 "are relation activity, while decoder bytes and wall times are separate costs.",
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
