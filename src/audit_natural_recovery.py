"""Independently verify a retained natural-summary comparison offline."""

import argparse
from collections import Counter
import csv
import gzip
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
from random import Random
from statistics import mean, median

from audit_cdc_comparison import assert_same, fixture, offer_keys, require


LAYOUTS = [("wide-full", 5_000, 1), ("dense-full", 512, 1), ("wide-half", 5_000, 2)]
PROFILES = ("stable", "shift")
ORDERS = [("physical", "bulk"), ("bulk", "physical"), ("bulk", "physical"), ("physical", "bulk")]
CALCULATED_FIELDS = (
    "offered", "on_time", "completed", "wrong", "certified", "expired",
    "heap_index_block_requests", "verified_target_reads", "verified_fallback_keys",
    "unchanged_resident_revalidations", "decoded_request_bytes",
)
MEDIANS = (
    "base_heap_pages", "resident_pages", "prep_s", "prep_controller_cpu_s", "prep_child_cpu_s",
    "publish_s", "ready_s", "write_ack_s",
)
TARGET_COUNTERS = (
    "heap_blks_read", "heap_blks_hit", "idx_blks_read", "idx_blks_hit",
)
LAYOUT_DIVISOR = {name: divisor for name, _, divisor in LAYOUTS}


def load(path):
    return json.loads(path.read_text())


def fingerprint(path):
    return sha256(path.read_bytes()).hexdigest()


def parse_lsn(value):
    high, low = value.split("/", maxsplit=1)
    return (int(high, 16) << 32) + int(low, 16)


def check_cut(folder, row):
    promotion = row["promotion"]
    lineage = [line.split() for line in promotion["history"].splitlines() if line.strip()]
    parent, fork, *_ = lineage[-1]
    cut = parse_lsn(fork)
    require(int(parent) == promotion["origin_tli"] and cut == promotion["fork_lsn"]
            and promotion["target_tli"] == promotion["origin_tli"] + 1,
            "parsed promotion fork disagrees with history")
    path = folder / "runtime" / "standby" / "pg_wal" / f"{promotion['target_tli']:08X}.history"
    if path.is_file():
        require(path.read_text() == promotion["history"], "controller and native timeline history differ")
    exact = cut == promotion["replay_end"] == promotion["ancestor_end"]
    fault = row["fault"]
    expected_delay = Random(434_000 + row["block"]).uniform(.027, .081)
    require(fault["delay_s"] == expected_delay and 0 <= fault["writer"]["disconnect_s"]
            and fault["writer"]["acknowledged"] > 0,
            "fault delay or discarded primary-writer evidence disagrees")
    require(row["floor"] <= row["anchor"] < fault["required_items_cut"] <= fault["pre_fault_replay"]
            <= fault["pre_fault_receive"] and fault["pre_fault_replay"] <= promotion["replay_end"],
            "target edits or pre-fault replay are outside survivor")
    return exact


def extract_capture(capture, old_timeline, start, end, relation):
    require((capture["timeline"], capture["floor"], capture["end"]) == (old_timeline, start, end),
            "decoder output does not bind expected old-lineage bounds")
    if start == end:
        require(not capture["records"] and not capture["blocks"] and not capture["read_bytes"],
                "nonempty output at zero-length tail")
        return {}
    previous = capture["predecessor"]
    require(previous["start"] < previous["end"] <= start
            and capture["read_bytes"] > 0 and capture["page_reads"] > 0,
            "decoder predecessor overlaps start or lacks I/O census")
    by_record = {}
    for record in capture["records"]:
        require(record["prev"] == previous["start"] and max(previous["end"], start) <= record["start"]
                < record["end"] <= end, "decoder records fail continuity or bounds")
        by_record[record["start"]] = (record["end"], record["xid"])
        previous = record
    require(previous["end"] == end, "decoder records fail exact endpoint closure")
    changed = {}
    for tag in capture["blocks"]:
        require(by_record.get(tag["start"]) == (tag["end"], tag["xid"]), "orphaned block reference")
        if (tag["relation"], tag["fork"]) == (relation, 0):
            key = str(tag["block"])
            changed[key] = max(changed.get(key, 0), tag["end"])
    return changed


def check_evidence(folder, row, relation, exact_cut):
    report = load(folder / "wal.json")
    proof, attempts = report["proof"], report["attempts"]
    timeline = row["promotion"]["origin_tli"]
    cut = row["promotion"]["ancestor_end"]
    require((proof["origin"], proof["floor"], proof["replay_end"], proof["complete"])
            == (row["origin"], row["floor"], cut, row["proof_complete"]), "malformed published proof identity")
    require((proof["relation"] == relation) == row["relation_preserved"], "malformed relation premise")
    selected = row["staging"]["selected"]
    candidates = sorted(
        (entry for entry in report["summaries"] if entry["tli"] == timeline
         and entry["start"] < entry["end"] <= row["anchor"] and entry["end"] > row["floor"]),
        key=lambda entry: (entry["start"], entry["end"]),
    )
    frontier, stage_changed, selected_again, has_limit = row["floor"], {}, [], False
    for summary in candidates:
        if summary["start"] > frontier:
            break
        if summary["end"] <= frontier:
            continue
        frontier = summary["end"]
        selected_again.append([timeline, summary["start"], frontier])
        for tag in summary["contents"]:
            if (tag["relation"], tag["fork"]) != (relation, 0):
                continue
            if tag["is_limit"]:
                has_limit = True
            else:
                stage_changed[str(tag["block"])] = frontier
    require(selected == selected_again and row["staging"]["covered_lsn_bytes"] == frontier - row["floor"],
            "staged summary selection cannot be recovered from observed summaries")
    error_count = sum(bool(attempt["error"]) for attempt in attempts)
    captures = [attempt["capture"] for attempt in attempts if attempt.get("capture") is not None]
    read_bytes = sum(capture["read_bytes"] for capture in captures)
    require((len(captures), error_count, read_bytes) ==
            (row["successful_decode_calls"], row["attempts_with_errors"], row["decoded_request_bytes"]),
            "decoder attempt/resource census differs")
    route = row["route"]
    if row["arm"] == "bulk":
        require(route == "bulk" and not report["summaries"] and not attempts and not proof["complete"],
                "bulk arm consumed physical evidence")
    elif not exact_cut or not row["relation_preserved"]:
        require(route == "demand-sql" and not proof["complete"] and not captures,
                "mismatched cut or relation did not fall back")
    else:
        planned = ["staged", "full-wal"] if selected else ["full-wal"]
        observed = [attempt["route"] for attempt in attempts]
        require(observed and observed == planned[:len(observed)], "unexpected decoder route order")
        good = []
        for attempt in attempts:
            staged = attempt["route"] == "staged"
            if attempt.get("capture") is None:
                require(attempt["error"], "decoder success omitted retained evidence")
                continue
            capture = attempt["capture"]
            changes = extract_capture(capture, timeline, frontier if staged else row["floor"], cut, relation)
            if not attempt["error"]:
                lifecycle = {"database", "storage", "tablespace", "relmap"}
                require(not (staged and has_limit) and not lifecycle.intersection(
                    record["rmgr"].lower() for record in capture["records"]),
                    "published proof includes unsupported relation lifecycle")
                assembled = dict(stage_changed) if staged else {}
                for page, position in changes.items():
                    assembled[page] = max(assembled.get(page, 0), position)
                require(assembled == proof["changed"], "derived page bounds disagree with published proof")
                good.append(attempt["route"])
        require(good == ([route] if proof["complete"] else [])
                and (route == "demand-sql" if not good else good == observed[-1:]),
                "published route/proof status differs from retained attempts")
        require(bool(good) or len(observed) == len(planned), "required full-WAL fallback not attempted")
    if not proof["complete"]:
        require(not proof["changed"], "incomplete proof has published reusable bounds")
    return proof, read_bytes


def refusal(receipt, proof):
    if receipt is None:
        return "missing-entry"
    if receipt["origin"] != proof["origin"]:
        return "origin-mismatch"
    if receipt["relation"] != proof["relation"]:
        return "relation-mismatch"
    if not proof["floor"] <= receipt["lo"] <= receipt["hi"] <= proof["replay_end"]:
        return "wal-range"
    if receipt["xmax"] != 0:
        return "pending-visibility"
    if proof["changed"].get(str(receipt["block"]), 0) > receipt["lo"]:
        return "changed-page"
    return None


def check_offers(folder, row, original, oracle, receipts, proof):
    counts = dict.fromkeys(CALCULATED_FIELDS, 0)
    provenance = Counter()
    first_source_kind = {}
    served = {}
    distinct_refusals = Counter()
    previous_finish = row["write_ack_s"]
    expected_offers = offer_keys(row["profile"], row["block"], original, 10_000)
    with (folder / "offers.csv").open(newline="") as stream:
        for index, (key, response) in enumerate(zip(expected_offers, csv.DictReader(stream), strict=True)):
            arrived = index / 5000
            require((response["key"], float(response["arrived_s"])) == (key, arrived),
                    "offer key or scheduled time differs from matched trace")
            counts["offered"] += 1
            path, raw_finish, raw_answer = response["path"], response["finished_s"], response["value_json"]
            if not raw_finish:
                require(path == "expired" and not raw_answer, "expired offer contains response")
                counts["expired"] += 1
                continue
            finish, answer = float(raw_finish), json.loads(raw_answer)
            require(isfinite(finish) and finish >= max(previous_finish, arrived), "invalid completion timestamp")
            previous_finish = finish
            correct = answer == oracle[key]
            counts["completed"] += 1
            counts["wrong"] += not correct
            counts["on_time"] += correct and finish <= arrived + .075
            counts["certified"] += path == "certified"
            kind = refusal(receipts.get(key), proof) if proof["complete"] else "no-proof"
            expected_path = "certified" if kind is None else "source"
            require(path == expected_path, "response path conflicts with independently reconstructed decision")
            if path == "certified":
                require(answer == receipts[key]["value"], "certified response differs from receipt")
            if row["arm"] == "bulk":
                provenance["bulk_memo_completions"] += 1
            elif key in served:
                require(served[key] == path, "per-key memo changed response route")
                provenance[f"{path}_memo_completions"] += 1
            elif path == "certified":
                provenance["first_certified_decisions"] += 1
            else:
                key_class = ("nonresident" if key not in receipts else
                             "resident_unchanged" if receipts[key]["value"] == oracle[key] else
                             "resident_changed")
                first_source_kind[key] = key_class
                provenance[f"first_source_{key_class}"] += 1
                if proof["complete"]:
                    distinct_refusals[kind] += 1
            served[key] = path
    require(distinct_refusals == row["refusals"], "rehydrated per-key refusal counts differ")
    counts["verified_fallback_keys"] = len(first_source_kind)
    counts["unchanged_resident_revalidations"] = provenance["first_source_resident_unchanged"]
    require((row["source_revalidation_keys"], row["source_revalidation_queries"]) == (12_288, 0)
            if row["arm"] == "bulk" else row["source_revalidation_keys"] == len(first_source_kind),
            "fallback memo census differs")
    return counts, provenance


def check_episode(folder, row, original, oracle, expected_keys):
    require(row == load(folder / "metrics.json"), "episode index differs from metrics")
    require(load(folder / "oracle.json") == oracle, "full winner projection differs from seeded mutations")
    with gzip.open(folder / "receipts.json.gz", "rt") as stream:
        receipts = json.load(stream)
    require(set(receipts) == expected_keys and row["resident_keys"] == len(expected_keys)
            and row["fixture_rows"] == len(original), "layout residency mask differs")
    require({r["origin"] for r in receipts.values()} == {row["origin"]}
            and all(r["value"] == original[k] for k, r in receipts.items()), "fill provenance/value differs")
    relation, = {r["relation"] for r in receipts.values()}
    pages = {r["block"] for r in receipts.values()}
    require(len(pages) == row["resident_pages"] and max(pages) < row["base_heap_pages"],
            "resident-page census differs from receipt locators")
    require(row["base_heap_pages"] == 12_288 if row["layout"].startswith("wide")
            else row["base_heap_pages"] < 12_288 // 4, "unexpected heap density")
    exact_cut = check_cut(folder, row)
    proof, read_bytes = check_evidence(folder, row, relation, exact_cut)
    counts, provenance = check_offers(folder, row, original, oracle, receipts, proof)
    before, after = row["source_counters_before"], row["source_counters_after"]
    deltas = {name: after[name] - before[name] for name in TARGET_COUNTERS}
    require(all(row[name] == change and change >= 0 for name, change in deltas.items()),
            "retained target buffer counters disagree")
    counts["verified_target_reads"] = deltas["heap_blks_read"] + deltas["idx_blks_read"]
    counts["heap_index_block_requests"] = sum(deltas.values())
    counts["decoded_request_bytes"] = read_bytes
    for key in ("offered", "expired", "completed", "wrong", "on_time", "certified", "heap_index_block_requests"):
        require(counts[key] == row[key], f"regenerated {key} differs")
    fault = row["fault"]
    require(0 < fault["primary_down_s"] <= fault["promoted_s"] <= row["ready_s"] <= row["write_ack_s"],
            "bad fault/promotion/readiness ordering")
    cpu = row["prep_controller_cpu_s"] + row["prep_child_cpu_s"]
    require(all(isfinite(row[name]) and row[name] >= 0 for name in
                ("prep_s", "prep_controller_cpu_s", "prep_child_cpu_s", "publish_s")),
            "invalid preparation time or CPU delta")
    return {**row, **counts, "exact_native_cut": exact_cut, "response_provenance": dict(provenance),
            "prep_cpu_s": cpu}


def interval(values):
    rng = Random(435101)
    catalog = range(len(values))
    means = sorted(mean(values[i] for i in rng.choices(catalog, k=len(catalog))) for _ in range(10_000))
    return [means[249], means[9749]]


def summarize(rows, smoke):
    cells, detail = {}, {}
    for layout, _, _ in LAYOUTS:
        for profile in PROFILES:
            name = f"{layout}/{profile}"
            groups = {}
            additions = {}
            members = {arm: sorted((x for x in rows if (x["layout"], x["profile"], x["arm"])
                                     == (layout, profile, arm)), key=lambda x: x["block"])
                       for arm in ("physical", "bulk")}
            for arm, cohort in members.items():
                outcomes = {key: sum(x[key] for x in cohort) for key in CALCULATED_FIELDS}
                medians = {f"median_{key}": median(x[key] for x in cohort) for key in MEDIANS}
                groups[arm] = {**outcomes, **medians, "routes": dict(Counter(x["route"] for x in cohort))}
                route_counts = Counter()
                for episode in cohort:
                    route_counts.update(episode["response_provenance"])
                additions[arm] = {
                    "response_provenance": dict(route_counts),
                    "median_total_preparation_cpu_s": median(x["prep_cpu_s"] for x in cohort),
                    "observed_eligible_summary_episodes": sum(bool(x["staging"]["selected"]) for x in cohort),
                    "decoder_calls_with_output": sum(x["successful_decode_calls"] for x in cohort),
                    "decoder_attempts_with_errors": sum(x["attempts_with_errors"] for x in cohort),
                }
            pairs = list(zip(members["physical"], members["bulk"], strict=True))
            ontime = [100 * (p["on_time"] - b["on_time"]) / b["offered"] for p, b in pairs]
            buffer_gap = [100 * (p["heap_index_block_requests"] / b["heap_index_block_requests"] - 1)
                          if b["heap_index_block_requests"] else None for p, b in pairs]
            known_buffers = None not in buffer_gap
            correct = not any(x["wrong"] for pair in pairs for x in pair)
            whole = all(x["durable_unrelated_write"] and x["exact_native_cut"] and x["relation_preserved"]
                        and x["fault"]["required_items_cut"] <= x["promotion"]["ancestor_end"]
                        for pair in pairs for x in pair)
            cells[name] = {
                "groups": groups, "paired_ontime_pp": ontime, "mean_ontime_pp": mean(ontime),
                "ontime_95_pp": interval(ontime) if not smoke else None,
                "paired_buffer_percent": buffer_gap,
                "mean_buffer_percent": mean(buffer_gap) if known_buffers else None,
                "buffer_95_percent": interval(buffer_gap) if known_buffers and not smoke else None,
                "write_and_cut_checks": whole, "all_completed_correct": correct,
                "cell_operational_gate": bool(not smoke and whole and correct and mean(ontime) >= -2.0
                                              and known_buffers and all(x < 0 for x in buffer_gap)),
            }
            detail[name] = additions
    return {"smoke": smoke, "cells": cells}, detail


def audit(run):
    project = Path(__file__).resolve().parents[1]
    protocol = load(run / "protocol.json")
    smoke = protocol["smoke"]
    require(protocol["block_start"] == 201 and protocol["fault_seed"] == 434000
            and protocol["residency_seed"] == 431801 and protocol["bootstrap_seed"] == 435101
            and protocol["stock_wal_level"] == "replica" and protocol["profiles"] == list(PROFILES)
            and protocol["orders"] == [list(x) for x in ORDERS]
            and protocol["layout_order"] == [{"name": n, "padding": p, "divisor": d} for n, p, d in LAYOUTS],
            "unexpected frozen natural-summary design")
    config = protocol["parameters"]
    require((config["resident_keys"], config["offers_per_second"], config["duration_s"], config["deadline_s"])
            == (12_288, 5_000, 2, .075), "offered population or schedule differs from protocol")
    for file, digest in protocol["file_sha256"].items():
        require(fingerprint(project / file) == digest, f"frozen source or protocol differs: {file}")
    require(fingerprint(run / "NATURAL_PROTOCOL.md") == protocol["file_sha256"]["NATURAL_PROTOCOL.md"],
            "archived and frozen protocol bytes differ")
    original, updates, tail = fixture(12_288)
    oracle = original | updates | tail
    expected_keys = {name: set(Random(431801).sample(list(original), len(original) // LAYOUT_DIVISOR[name]))
                     for name, _, _ in LAYOUTS}
    layout_order = [
        (name, profile, 201 + offset, arm)
        for name, _, _ in LAYOUTS
        for offset, order in enumerate(ORDERS[:1] if smoke else ORDERS)
        for profile in (PROFILES if offset % 2 == 0 else PROFILES[::-1])
        for arm in order
    ]
    episodes = load(run / "episodes.json")
    require(layout_order == [(x["layout"], x["profile"], x["block"], x["arm"]) for x in episodes],
            "missing, extra, or misordered episode")
    for identity in ("origin", "source_identifier"):
        require(len({x[identity] for x in episodes}) == len(episodes), "repeated source identity")
    checked = []
    for layout, profile, block, arm in layout_order:
        folder = run / f"{layout}-{profile}-{block}-{arm}"
        try:
            checked.append(check_episode(folder, episodes[len(checked)], original, oracle, expected_keys[layout]))
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(f"{folder.name}: {error}") from error
    decision, details = summarize(checked, smoke)
    assert_same(decision, load(run / "decision.json"), "actor analysis differs from independently reconstructed study")
    return {
        "passed": True, "cohort": run.name, "episodes_verified": len(checked),
        "offers_verified": sum(x["offered"] for x in checked),
        "completed": sum(x["completed"] for x in checked),
        "on_time": sum(x["on_time"] for x in checked),
        "wrong": sum(x["wrong"] for x in checked),
        "decision": decision,
        "detail": details,
        "sha256": {name: fingerprint(run / name) for name in ("protocol.json", "episodes.json", "decision.json")},
        "audit_code_sha256": fingerprint(Path(__file__)),
        "scope": "Resource medians summarize recorded process/child counter deltas and monotonic spans. "
                 "Decoder bytes sum native archived captures and exclude any failed attempt without output.",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--write", action="store_true", help="Create one independent audit record")
    args = parser.parse_args()
    result = json.dumps(audit(args.run), indent=2, sort_keys=True) + "\n"
    if args.write:
        with (args.run / "independent-audit.json").open("x") as stream:
            stream.write(result)
    else:
        print(result, end="")


if __name__ == "__main__":
    main()
