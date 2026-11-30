"""Independently reconstruct the three-way experiment from archived artifacts."""

from argparse import ArgumentParser
from collections import Counter, defaultdict
from csv import DictReader
import gzip
from itertools import permutations
import json
from math import isfinite
from pathlib import Path
from random import Random
from statistics import mean, median

from audit_cdc_comparison import assert_same, digest, fixture, load, offer_keys, require
from audit_natural_recovery import check_evidence, parse_lsn


ARMS = ("physical", "page", "bulk")
LAYOUTS = ("wide-full", "dense-full")
PROFILES = ("stable", "shift")
PROCESSES = ("postgres", "geode", "controller")
CLOCKS = ("user_ns", "system_ns")
DISK = ("disk_read_bytes", "disk_write_bytes")
CHILDREN = "reaped_controller_children"
TRANSPORT = ("sql_tcp", "geode_stdio")
TARGET = tuple(f"{kind}_blks_{event}" for kind in ("heap", "idx") for event in ("read", "hit"))
COUNTED = ("offered", "completed", "on_time", "wrong", "certified", "expired")
TIMES = (
    "write_ack_s", "ready_s", "prep_s", "publish_s", "page_read_s", "exact_read_s",
    "geode_query_s", "fill_s", "geode_fill_s", "resource_probe_before_s",
    "resource_probe_after_s", "last_answer_s",
)
SUMS = COUNTED + (
    "distinct_certified", "repeated_certified", "heap_index_block_requests", "verified_target_reads",
    "source_page_blocks", "source_page_queries", "distinct_revalidated", "decoded_request_bytes",
    "distinct_bulk_served", "bulk_rows_loaded",
)


def increment(initial, final, fields):
    values = {field: final[field] - initial[field] for field in fields}
    return values if all(value >= 0 for value in values.values()) else None


def resource_check(path, row):
    samples = load(path / "resource-snapshots.json")
    start, stop = samples["preparation"], samples["after_service"]
    result = row["resources"]
    before, after = {}, {}
    identity_fields = ("component", "role", "pid", "start_abstime")
    for sample, index in ((start, before), (stop, after)):
        for process in sample["processes"]:
            key = tuple(process[field] for field in identity_fields)
            require(key not in index and key[0] in PROCESSES, "duplicate or unknown process")
            index[key] = process
    changes = []
    incomparable = set()
    for key in sorted(before.keys() & after.keys()):
        delta = increment(before[key], after[key], CLOCKS + DISK)
        if delta is None:
            incomparable.add(key[0])
        else:
            changes.append(dict(zip(identity_fields, key)) | delta | {"cpu_ns": sum(delta[k] for k in CLOCKS)})
    unpaired = {key[0] for key in before.keys() ^ after.keys()}
    errors = start["errors"] + stop["errors"]
    unavailable = unpaired | incomparable | {error["scope"] for error in errors}
    groups = {}
    for kind in PROCESSES:
        rows = [process for process in changes if process["component"] == kind]
        good = bool(rows) and kind not in unavailable
        groups[kind] = {
            "complete": good,
            "matched_processes": len(rows),
            **{field: sum(process[field] for process in rows) if good else None
               for field in ("cpu_ns", *DISK)},
        }
    child = increment(start[CHILDREN], stop[CHILDREN], (*CLOCKS, "input_ops", "output_ops"))
    groups[CHILDREN] = {
        "complete": child is not None, "usage": child,
        "cpu_ns": sum(child[k] for k in CLOCKS) if child is not None else None,
        **dict.fromkeys(DISK),
    }
    transport = {}
    for pipe in TRANSPORT:
        a, b = start["transport"][pipe], stop["transport"][pipe]
        transport[pipe] = increment(a, b, ("tx_bytes", "rx_bytes")) if (
            a is not None and b is not None and a["identity"] == b["identity"]
        ) else None
    total_ok = all(groups[k]["complete"] for k in PROCESSES)
    elapsed = stop["snapshot_ns"] - start["snapshot_ns"]
    require(elapsed >= 0, "resource endpoint clock reversed")
    require(0 <= start["sampling_ns"] / 1e9 <= row["resource_probe_before_s"]
            and 0 <= stop["sampling_ns"] / 1e9 <= row["resource_probe_after_s"],
            "recorded probe overhead is smaller than the sampled interval")
    independently_derived = {
        "elapsed_ns": elapsed, "groups": groups, "processes": changes,
        "cpu_total_ns": sum(group["cpu_ns"] for group in groups.values())
        if total_ok and child is not None else None,
        "disk_read_total_bytes": sum(groups[k]["disk_read_bytes"] for k in PROCESSES) if total_ok else None,
        "disk_write_total_bytes": sum(groups[k]["disk_write_bytes"] for k in PROCESSES) if total_ok else None,
        "transport": transport, "sampling_errors": errors,
        "only_before": [before[key] for key in sorted(before.keys() - after.keys())],
        "only_after": [after[key] for key in sorted(after.keys() - before.keys())],
    }
    assert_same(independently_derived, result, f"{path.name} measured resource counters")
    return independently_derived


def promotion_check(path, row, fault_seed):
    history, cut = row["promotion"], row["promotion"]["ancestor_end"]
    parent, at, *_ = [line.split() for line in history["history"].splitlines() if line.strip()][-1]
    require(int(parent) == history["origin_tli"] and int(parent) + 1 == history["target_tli"]
            and parse_lsn(at) == history["fork_lsn"], "history does not substantiate the controller fork")
    live_history = path / "runtime" / "standby" / "pg_wal" / f"{history['target_tli']:08X}.history"
    if live_history.is_file():
        require(live_history.read_text() == history["history"], "inconsistent native history")
    fault = row["fault"]
    require(fault["delay_s"] == Random(fault_seed + row["block"]).uniform(.027, .081),
            "fault delay disagrees with frozen seed")
    require(row["floor"] <= row["anchor"] < fault["required_items_cut"] <= fault["pre_fault_replay"]
            <= fault["pre_fault_receive"] and fault["pre_fault_replay"] <= history["replay_end"],
            "offered target edits were not contained in the pre-fault replay")
    require(fault["writer"]["acknowledged"] > 0 and fault["writer"]["disconnect_s"] >= 0,
            "missing live-writer witness")
    return cut == history["fork_lsn"] == history["replay_end"]


def eligible_receipt(receipt, proof):
    if receipt is None:
        return "missing-entry"
    if receipt["origin"] != proof["origin"]:
        return "origin-mismatch"
    if receipt["relation"] != proof["relation"]:
        return "relation-mismatch"
    if not proof["floor"] <= receipt["lo"] <= receipt["hi"] <= proof["replay_end"]:
        return "wal-range"
    if receipt["xmax"]:
        return "pending-visibility"
    return None


def wire_readiness(path, row):
    phases = tuple(row[key] for key in (
        "prep_s", "publish_s", "ready_s", "write_ack_s", "finished_s",
    ))
    require(all(isfinite(value) and value >= 0 for value in phases)
            and phases[0] + phases[1] <= phases[2] <= phases[3] <= phases[4],
            f"invalid readiness boundaries at {path.name}")


def offers_check(path, row, protocol, original, oracle, receipts, proof, pages):
    count = round(protocol["offers_per_second"] * protocol["duration_s"])
    schedule = offer_keys(row["profile"], row["block"], original, count)
    counts = dict.fromkeys(COUNTED, 0)
    exercised_pages = set()
    decided = {}
    refusals = Counter()
    source_kinds = Counter()
    routes = Counter()
    last_finish = row["write_ack_s"]
    with (path / "offers.csv").open(newline="") as stream:
        for i, (key, seen) in enumerate(zip(schedule, DictReader(stream), strict=True)):
            arrived = i / protocol["offers_per_second"]
            require((seen["key"], float(seen["arrived_s"])) == (key, arrived), "offered trace mismatch")
            counts["offered"] += 1
            route = seen["path"]
            if seen["finished_s"] == "":
                require(route == "expired" and seen["value_json"] == "", "expired offer has a response")
                counts["expired"] += 1
                continue
            finish, value = float(seen["finished_s"]), json.loads(seen["value_json"])
            require(isfinite(finish) and max(arrived, last_finish) <= finish <= row["finished_s"],
                    "response time is outside chronological service")
            last_finish = finish
            correct = value == oracle[key]
            counts["completed"] += 1
            counts["wrong"] += not correct
            counts["on_time"] += correct and finish <= arrived + protocol["deadline_s"]
            counts["certified"] += route == "certified"
            if key in decided:
                memo_route, memo_value = decided[key]
                require((memo_route, memo_value) == (route, value), "a memo reply changed value or route")
                routes[f"{route}-memo"] += 1
                continue
            decided[key] = (route, value)
            routes[f"{route}-first"] += 1
            receipt = receipts.get(key)
            reason = eligible_receipt(receipt, proof)
            if row["route"] in {"staged", "full-wal"}:
                if reason is None and proof["changed"].get(str(receipt["block"]), 0) > receipt["lo"]:
                    reason = "changed-page"
                expected = "certified" if reason is None else "source"
                if reason:
                    refusals[reason] += 1
            elif row["route"] == "page":
                if reason is None:
                    block = str(receipt["block"])
                    exercised_pages.add(block)
                    require(block in pages, "page comparator omitted an eligible distinct source block")
                    lsn = pages[block]
                    if lsn is None or lsn <= 0:
                        reason = "missing-or-invalid-page-lsn"
                    elif lsn > receipt["lo"]:
                        reason = "page-lsn-after-bracket"
                expected = "certified" if reason is None else "source"
                if reason:
                    refusals[reason] += 1
            else:
                expected = "source"
            require(route == expected, f"archived response differs from derived guard decision for {key}")
            if route == "certified":
                require(receipt is not None and value == receipt["value"], "reused answer differs from stored receipt")
            elif row["arm"] != "bulk":
                kind = "nonresident" if receipt is None else (
                    "unchanged-resident" if receipt["value"] == oracle[key] else "changed-resident"
                )
                source_kinds[kind] += 1
    require(set(pages) == exercised_pages, "source probes differ from completed demand")
    for key, value in counts.items():
        require(row[key] == value, f"raw offer {key} differs from episode metrics")
    expected_last = last_finish if counts["completed"] else None
    require(row["last_answer_s"] == expected_last, "last response timestamp differs")
    expected_refusals = (
        {"page-rejected": sum(refusals.values())} if refusals and row["route"] == "page" else dict(refusals)
    )
    require(row["refusals"] == expected_refusals, "reported first-receipt refusal count differs")
    if row["arm"] != "bulk":
        require(row["source_revalidation_keys"] == routes["source-first"] == sum(source_kinds.values()),
                "wrong exact revalidation key count")
    return counts | {
        "distinct_certified": routes["certified-first"],
        "repeated_certified": routes["certified-memo"],
        "distinct_revalidated": routes["source-first"] if row["arm"] != "bulk" else 0,
        "distinct_bulk_served": routes["source-first"] if row["arm"] == "bulk" else 0,
        "provenance": dict(routes), "exact_fallback_kinds": dict(source_kinds),
        "derived_refusals": dict(refusals),
    }


def episode_check(path, header, protocol, original, oracle):
    row = load(path / "metrics.json")
    require(tuple(row[key] for key in ("layout", "profile", "block", "arm", "epoch")) == header, "wrong episode order")
    with gzip.open(path / "receipts.json.gz", "rt") as stream:
        receipts = json.load(stream)
    require({key: receipt["value"] for key, receipt in receipts.items()} == original,
            "held receipt population differs from the initial SQL projection")
    require(load(path / "oracle.json") == oracle, "exact whole-domain winner differed from deterministic edits")
    require(row["resident_keys"] == row["fixture_rows"] == len(original), "admitted resident population mismatch")
    require(len({receipt["block"] for receipt in receipts.values()}) == row["resident_pages"]
            and len({receipt["relation"] for receipt in receipts.values()}) == 1, "incorrect resident page census")
    relation = next(iter(receipts.values()))["relation"]
    require(all(receipt["origin"] == row["origin"] and row["floor"] <= receipt["lo"] <= receipt["hi"]
                for receipt in receipts.values()), "receipt originates outside the episode")
    exact = promotion_check(path, row, protocol["fault_seed"])
    proof_archive = load(path / "wal.json")
    if row["arm"] in {"physical", "bulk"}:
        proof, requested_bytes = check_evidence(path, row, relation, exact)
    else:
        proof, requested_bytes = proof_archive["proof"], 0
        route = "page" if exact and row["relation_preserved"] else "demand-sql"
        require(row["route"] == route and not proof["complete"] and not proof["changed"]
                and not proof_archive["summaries"] and not proof_archive["attempts"]
                and row["decoded_request_bytes"] == row["successful_decode_calls"] == row["attempts_with_errors"] == 0,
                "page control used a WAL certificate or bypassed its cut guard")
    require(proof["epoch"] == row["epoch"] and proof["replay_end"] == row["promotion"]["ancestor_end"]
            and proof["origin"] == row["origin"] and proof["floor"] == row["floor"]
            and ((proof["relation"] == relation) == row["relation_preserved"]),
            "incorrect admission binding")
    old_timeline = f"{row['promotion']['origin_tli']:08X}"
    segments = proof_archive["retained_old_segments"]
    require(all(len(name) == 24 and name.startswith(old_timeline) and length > 0
                for name, length in segments.items()) and sum(segments.values()) == row["retained_old_wal_bytes"],
            "incorrect retained old-lineage WAL census")
    page_log = load(path / "page-lsns.json")
    pages = page_log["memo"]
    requests = [str(block) for batch in page_log["batches"] for block in batch]
    require(len(requests) == len(set(requests)) and set(requests) == set(pages)
            and len(requests) == row["source_page_blocks_requested"]
            and len(page_log["batches"]) == row["source_page_queries"]
            and all(batch for batch in page_log["batches"]), "duplicate or missing guarded page probe")
    successful_pages = sum(lsn is not None for lsn in pages.values())
    require(successful_pages == row["source_page_blocks"], "guarded page query count mismatch")
    wire_readiness(path, row)
    offers = offers_check(path, row, protocol["parameters"], original, oracle, receipts, proof, pages)
    counters = increment(row["source_counters_before"], row["source_counters_after"], TARGET)
    require(counters is not None, "source counters reset during timing")
    for name, value in counters.items():
        require(row[name] == value, f"incorrect target relation {name} counter delta")
    buffers, reads = sum(counters.values()), counters["heap_blks_read"] + counters["idx_blks_read"]
    require(row["heap_index_block_requests"] == buffers, "incorrect measured buffer request count")
    resources = resource_check(path, row)
    plan = load(path / "sample-source-plan.json")
    if row["arm"] == "bulk":
        plan_name = plan[0]["Plan"]["Node Type"]
        require(sum(value is not None for value in oracle.values()) == row["bulk_rows_loaded"]
                and row["source_revalidation_queries"] == 0, "covering bulk memo did not initialize the whole domain")
    else:
        require(plan is None and row["bulk_rows_loaded"] == 0, "nonbulk arm archived a bulk query")
        plan_name = None
    return {
        **row, **offers, "resources": resources, "verified_target_reads": reads,
        "decoded_request_bytes": requested_bytes, "bulk_plan_node": plan_name,
        "eligible": exact and row["durable_unrelated_write"] and row["relation_preserved"]
        and row["promotion"]["ancestor_end"] >= row["fault"]["required_items_cut"],
    }


def mids(values):
    values = [value for value in values if value is not None]
    return median(values) if values else None


def group_check(rows):
    fields = ("cpu_total_ns", "disk_read_total_bytes", "disk_write_total_bytes")
    pipes = {pipe: [row["resources"]["transport"][pipe] for row in rows] for pipe in TRANSPORT}
    return {
        **{field: sum(row[field] for row in rows) for field in SUMS},
        "median_s": {field: mids(row[field] for row in rows) for field in TIMES},
        "routes": dict(Counter(row["route"] for row in rows)),
        "bulk_plan_nodes": dict(Counter(row["bulk_plan_node"] for row in rows if row["bulk_plan_node"])),
        "complete_cpu_samples": sum(row["resources"]["cpu_total_ns"] is not None for row in rows),
        "median_resource": {field: mids(row["resources"][field] for row in rows) for field in fields},
        "median_component_cpu_ns": {
            scope: mids(row["resources"]["groups"][scope]["cpu_ns"] for row in rows)
            for scope in (*PROCESSES, CHILDREN)
        },
        "transport": {
            pipe: {
                "complete_samples": sum(sample is not None for sample in samples),
                **{key: mids(sample[key] for sample in samples if sample is not None)
                   for key in ("tx_bytes", "rx_bytes")},
            } for pipe, samples in pipes.items()
        },
        "resources_block": [row["resources"] for row in rows],
    }


def percentile(values, seed, draws):
    rng = Random(seed)
    replicates = [mean(rng.choices(values, k=len(values))) for _ in range(draws)]
    replicates.sort()
    return [replicates[draws * 25 // 1000 - 1], replicates[draws * 975 // 1000 - 1]]


def contrast_check(physical, other, protocol):
    on_time, target, cpu = [], [], []
    for a, b in zip(physical, other, strict=True):
        on_time.append((a["on_time"] / a["offered"] - b["on_time"] / b["offered"]) * 100)
        target.append(a["heap_index_block_requests"] - b["heap_index_block_requests"])
        x, y = a["resources"]["cpu_total_ns"], b["resources"]["cpu_total_ns"]
        cpu.append((x / y - 1) * 100 if x is not None and y else None)
    smoke = protocol["smoke"]
    args = protocol["bootstrap_seed"], protocol["bootstrap_draws"]
    time_ci = None if smoke else percentile(on_time, *args)
    cpu_present = all(value is not None for value in cpu)
    cpu_ci = percentile(cpu, *args) if cpu_present and not smoke else None
    return {
        "paired_on_time_pp": on_time, "mean_on_time_pp": mean(on_time), "on_time_95_pp": time_ci,
        "paired_target_buffers": target, "mean_target_buffers": mean(target),
        "target_buffer_95": None if smoke else percentile(target, *args),
        "paired_cpu_percent": cpu, "mean_cpu_percent": mean(cpu) if cpu_present else None,
        "cpu_percent_95": cpu_ci,
        "pass_cpu_and_ontime": bool(
            cpu_ci and time_ci[0] >= -protocol["max_on_time_loss_pp"] and cpu_ci[1] < 0
        ),
    }


def audit(run):
    protocol = load(run / "protocol.json")
    expected = (LAYOUTS[:1], PROFILES[:1], [list(ARMS)]) if protocol["smoke"] else (
        LAYOUTS, PROFILES, [list(order) for order in permutations(ARMS)]
    )
    layouts, profiles, orders = expected
    require((tuple(protocol["layouts"]), tuple(protocol["profiles"]), protocol["orders"]) == expected,
            "frozen arm permutations, workloads or layouts differ")
    require(protocol["block_start"] == 301 and protocol["fault_seed"] == 448_000
            and protocol["bootstrap_seed"] == 448_501 and protocol["bootstrap_draws"] == 10_000
            and protocol["max_on_time_loss_pp"] == 2 and protocol["stock_wal_level"] == "replica",
            "frozen protocol changed seeds, scope or gate")
    require((run / "THREE_WAY_PROTOCOL.md").is_file() and
            digest(run / "THREE_WAY_PROTOCOL.md") == protocol["file_sha256"]["THREE_WAY_PROTOCOL.md"],
            "archived protocol does not match the frozen digest")
    project = Path(__file__).resolve().parents[1]
    verified, unavailable = [], []
    for relative, expected_digest in sorted(protocol["file_sha256"].items()):
        source = project / relative
        require(source.resolve().is_relative_to(project), "source digest points outside the study")
        if source.is_file():
            require(digest(source) == expected_digest, f"recorded source digest differs: {relative}")
            verified.append(relative)
        else:
            unavailable.append(relative)
    shape = protocol["parameters"]
    require((shape["resident_keys"], shape["offers_per_second"], shape["duration_s"], shape["deadline_s"])
            == (12288, 5000, 2.0, .075), "offer count, rate, horizon or deadline changed")
    original, prefix, tail = fixture(shape["resident_keys"])
    oracle = original | prefix | tail
    schedule = []
    for layout in layouts:
        for i, order in enumerate(orders):
            block = protocol["block_start"] + i
            for profile in profiles if i % 2 == 0 else profiles[::-1]:
                schedule.extend((layout, profile, block, arm) for arm in order)
    recorded = load(run / "episodes.json")
    require(len(recorded) == len(schedule), "counted cohort is incomplete or duplicated")
    scope = defaultdict(list)
    seen_origins = set()
    rows = []
    for order, (layout, profile, block, arm) in enumerate(schedule, 1):
        episode = run / f"{layout}-{profile}-{block}-{arm}"
        require(load(episode / "metrics.json") == recorded[order - 1], "episode order or retained record differs")
        row = episode_check(episode, (layout, profile, block, arm, order), protocol, original, oracle)
        require(row["origin"] not in seen_origins, "an episode reused an old origin")
        seen_origins.add(row["origin"])
        scope[layout, profile, arm].append(row)
        rows.append(row)
    require({p.parent.name for p in run.glob("*/offers.csv")}
            == {f"{layout}-{profile}-{block}-{arm}" for layout, profile, block, arm in schedule},
            "offer archives outside the scheduled cohort")
    cells, projections, first_omitted = {}, {}, {}
    for layout in layouts:
        for profile in profiles:
            cell = f"{layout}/{profile}"
            groups = {arm: scope[layout, profile, arm] for arm in ARMS}
            contrasts = {arm: contrast_check(groups["physical"], groups[arm], protocol) for arm in ARMS[1:]}
            valid = all(row["eligible"] for rows_here in groups.values() for row in rows_here)
            correct = all(row["wrong"] == 0 for rows_here in groups.values() for row in rows_here)
            if not protocol["smoke"]:
                first_omitted[cell] = {
                    "omitted_block": protocol["block_start"],
                    "retained_blocks": [row["block"] for row in groups["physical"][1:]],
                    "contrasts": {
                        arm: contrast_check(groups["physical"][1:], groups[arm][1:], protocol)
                        for arm in ARMS[1:]
                    },
                }
            cells[cell] = {
                "groups": {arm: group_check(rows_here) for arm, rows_here in groups.items()},
                "contrasts": contrasts, "valid": valid, "correct": correct,
                "pass_local_cpu_gate": valid and correct and all(c["pass_cpu_and_ontime"] for c in contrasts.values()),
            }
            projections[cell] = {}
            for arm, group in groups.items():
                events = {}
                for field in ("provenance", "exact_fallback_kinds", "derived_refusals"):
                    count = Counter()
                    for row in group:
                        count.update(row[field])
                    events[field] = dict(count)
                projections[cell][arm] = events
    decision = {"smoke": protocol["smoke"], "cells": cells}
    assert_same(decision, load(run / "decision.json"), "archived decision")
    return {
        "census_cells": projections,
        "decision": decision,
        "first_block_omitted": first_omitted,
        "source_fingerprints": {"verified": verified, "unavailable": unavailable},
        "outcomes": {key: sum(row[key] for row in rows) for key in COUNTED},
        "route_episodes": dict(Counter(row["route"] for row in rows)),
        "verified_episodes": len(rows),
        "resource_coverage": {
            key: sum(row["resources"][key] is not None for row in rows)
            for key in ("cpu_total_ns", "disk_read_total_bytes", "disk_write_total_bytes")
        } | {
            pipe: sum(row["resources"]["transport"][pipe] is not None for row in rows)
            for pipe in TRANSPORT
        },
        "hashes": {
            "protocol": digest(run / "protocol.json"), "decision": digest(run / "decision.json"),
            "auditor": digest(Path(__file__)),
        },
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--write", action="store_true", help="Create the read-only audit once.")
    args = parser.parse_args()
    result = audit(args.run)
    content = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if args.write:
        path = args.run / "independent-audit.json"
        with path.open("x") as stream:
            stream.write(content)
        path.chmod(0o444)
    else:
        print(content, end="")


if __name__ == "__main__":
    main()
