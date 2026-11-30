"""Recompute the frozen CDC comparison from the archived observations."""

from argparse import ArgumentParser
from collections import Counter
from csv import DictReader
import gzip
from hashlib import sha256
from itertools import permutations
import json
from math import isclose
from pathlib import Path
from random import Random
from statistics import mean, median
from struct import unpack


ARMS = ("physical", "logical", "bulk")
PROFILES = ("stable", "shift")
DELETED = {"5", "29", "47", "101"}
TARGET_COUNTERS = tuple(f"{kind}_blks_{event}" for kind in ("heap", "idx") for event in ("hit", "read"))
TOTAL_FIELDS = ("offered", "on_time", "completed", "wrong", "heap_index_block_requests",
                "cdc_completions", "certified", "source_revalidation_keys")
MEDIAN_FIELDS = ("setup_ns", "prepare_s", "publish_s", "ready_s", "write_ack_s",
                 "logical_staging_s", "logical_staged_bytes", "logical_tail_bytes",
                 "physical_tail_bytes")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def load(path):
    return json.loads(path.read_text())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def assert_same(left, right, reason):
    if isinstance(left, dict) and isinstance(right, dict):
        require(set(left) == set(right), reason)
        for key in left:
            assert_same(left[key], right[key], f"{reason}.{key}")
    elif isinstance(left, list) and isinstance(right, list):
        require(len(left) == len(right), reason)
        for lvalue, rvalue in zip(left, right):
            assert_same(lvalue, rvalue, reason)
    elif isinstance(left, float) and isinstance(right, float):
        require(isclose(left, right, rel_tol=1e-10, abs_tol=1e-10), reason)
    else:
        require(left == right, reason)


def fixture(size):
    original = {str(number): f"{number:08d}:original" for number in range(1, size + 1)}
    prefix = {key: value + ":prefix" for key, value in original.items() if int(key) % 67 == 0}
    tail = {key: prefix.get(key, value) + ":tail"
            for key, value in original.items() if int(key) % 487 == 0}
    tail.update(dict.fromkeys(DELETED))
    return original, prefix, tail


def offer_keys(profile, block, resident, count):
    pool = list(resident)
    Random(6107).shuffle(pool)
    hot = pool[:128] if profile == "stable" else pool[:64] + pool[128:192]
    hot_set = set(hot)
    cold = [key for key in pool if key not in hot_set]
    rng = Random(74900 + block)
    rng.shuffle(cold)
    unseen = iter(cold)
    frequency = .90 if profile == "stable" else .20
    for _ in range(count):
        yield rng.choice(hot) if rng.random() < frequency else next(unseen)


def tuple_fields(payload):
    expected = int.from_bytes(payload[:2], "big")
    values = []
    remaining = payload[2:]
    for _ in range(expected):
        marker, remaining = remaining[:1], remaining[1:]
        if marker == b"n":
            values.append(None)
        else:
            require(marker == b"t" and len(remaining) >= 4, "unsupported tuple field")
            length = int.from_bytes(remaining[:4], "big")
            require(len(remaining) >= 4 + length, "truncated text field")
            values.append(remaining[4:4 + length].decode("utf-8"))
            remaining = remaining[4 + length:]
    require(len(values) == 2 and values[0] == str(int(values[0])), "unexpected projected tuple")
    return values, remaining


def decode_stage(stage):
    """Decode the pinned v1 pgoutput fixture independently of the actor parser."""
    start, end = stage["start"], stage["end"]
    require(stage["complete"] and start < end == stage["slot_confirmed_end"], "logical stage bounds")
    require(max(stage["slot_restart"], stage["slot"]["initialized_lsn"]) <= stage["slot_start"] <= start,
            "invalid slot cursor")
    require(stage["wal_span_bytes"] == end - stage["slot_restart"], "bad WAL span")
    oid = stage["slot"]["relation_oid"]
    relation_signature = (
        oid.to_bytes(4, "big")
        + b"public\x00items\x00d\x00\x02"
        + b"\x01id\x00" + bytes.fromhex("00000017ffffffff")
        + b"\x00value\x00" + bytes.fromhex("00000019ffffffff")
    )
    envelopes, wire_octets = [], 0
    changes, open_transaction = [], None
    last_end = start
    saw_relation = False
    for frame in stage["frames"]:
        data = bytes.fromhex(frame["data_hex"])
        wire_octets += len(data)
        tag, payload = data[:1], data[1:]
        require(stage["slot_restart"] <= frame["lsn"] <= end, "frame LSN outside stage")
        if tag == b"B":
            require(open_transaction is None, "nested BEGIN")
            at, timestamp, txid = unpack(">QQI", payload)
            open_transaction = (at, timestamp, txid)
        else:
            require(open_transaction is not None, "frame outside a transaction")
        require(frame["xid"] == open_transaction[2], "wire XID disagrees with transaction")
        if tag == b"R":
            require(payload == relation_signature, "relation signature mismatch")
            saw_relation = True
        if tag in (b"U", b"D", b"I"):
            require(saw_relation and int.from_bytes(payload[:4], "big") == oid, "mutation relation")
            old_key = None
            mode, rest = payload[4:5], payload[5:]
            if mode == b"K":
                key_fields, rest = tuple_fields(rest)
                if tag == b"U":
                    old_key = key_fields[0]
                    mode, rest = rest[:1], rest[1:]
            if tag == b"D":
                require(mode == b"K" and not rest, "bad DELETE projection")
                key, value = key_fields[0], None
            else:
                require(mode == b"N", "missing replacement tuple")
                (key, value), rest = tuple_fields(rest)
                require(value is not None and not rest, "bad INSERT or UPDATE projection")
            changes.append({"key": key, "old_key": old_key, "op": tag.decode(), "value": value})
        elif tag == b"C":
            flags, at, upto, timestamp = unpack(">BQQQ", payload)
            require(flags == 0 and (at, timestamp) == open_transaction[:2]
                    and at < upto <= end and last_end < upto, "bad COMMIT framing or order")
            envelopes.append({"xid": frame["xid"], "commit": at, "end": upto, "mutations": changes})
            last_end = upto
            open_transaction, changes = None, []
        else:
            require(tag in (b"B", b"R"), f"unexpected frame {tag}")
    require(open_transaction is None and len(stage["frames"]) == stage["packets"]
            and wire_octets == stage["pgoutput_bytes"], "stage incomplete or wrong encoded byte count")
    require(envelopes == stage["committed"], "derived commits disagree with recorded commits")
    overlay = {}
    operations = Counter()
    for commit in envelopes:
        for mutation in commit["mutations"]:
            if mutation["old_key"] not in (None, mutation["key"]):
                overlay[mutation["old_key"]] = None
            overlay[mutation["key"]] = mutation["value"]
            operations[mutation["op"]] += 1
    require(overlay == stage["last_values"], "derived changes disagree with recorded changes")
    return overlay, operations


def check_logical(directory, rows, receipt_floor, cut, prefix, tail):
    document = load(directory / "logical.json")
    stage, catchup = document["checkpoint"], document["tail"]
    require(stage["start"] == receipt_floor and stage["end"] == rows["anchor"]
            and catchup["start"] == catchup["slot_start"] == stage["end"]
            and catchup["end"] == cut and stage["slot"] == catchup["slot"]
            and stage["end"] < rows["fault"]["required_items_cut"] <= cut,
            "logical checkpoint or winner binding")
    a, stage_ops = decode_stage(stage)
    b, catchup_ops = decode_stage(catchup)
    require(a == prefix and b == tail and document["overlay"] == (a | b), "wire versus independent fixture")
    require(stage_ops == {"U": len(prefix)} and catchup_ops == {"U": len(tail) - len(DELETED), "D": len(DELETED)},
            "unexpected native mutation classes or multiplicity")
    require(len(a | b) == rows["overlay_keys"] and rows["overlay_exact"]
            and stage["pgoutput_bytes"] == rows["logical_staged_bytes"]
            and catchup["pgoutput_bytes"] == rows["logical_tail_bytes"]
            and rows["logical_complete"], "logical metrics inconsistent with frames")
    return len(stage["frames"]) + len(catchup["frames"])


def check_physical(directory, rows, floor, cut, relation):
    evidence = load(directory / "physical.json")
    proof, tail = evidence["proof"], evidence["tail"]
    require(proof["complete"] and rows["physical_complete"] and proof["replay_end"] == tail["end"] == cut
            and proof["floor"] == floor and proof["origin"] == rows["origin"] and proof["relation"] == relation
            and tail["timeline"] == rows["promotion"]["origin_tli"]
            and tail["read_bytes"] == rows["physical_tail_bytes"], "physical proof winner binding")
    coverage = floor
    changed = {}
    for timeline, start, end in rows["staging"]["selected"]:
        require(timeline == tail["timeline"] and start <= coverage < end <= cut, "noncontiguous summary")
        summary, = (item for item in evidence["summaries"]
                    if (item["tli"], item["start"], item["end"]) == (timeline, start, end))
        for tag in summary["contents"]:
            if tag["relation"] == relation and tag["fork"] == 0:
                require(not tag["is_limit"], "unexpected main-fork limit")
                changed[str(tag["block"])] = end
        coverage = end
    require(coverage == tail["floor"] and floor < coverage < cut, "missing staged prefix or exact tail")
    previous = tail["predecessor"]
    require(previous["end"] <= coverage, "predecessor overlaps tail")
    for record in tail["records"]:
        require(record["prev"] == previous["start"] and previous["end"] <= record["start"] < record["end"],
                "discontinuous WAL record predecessor")
        previous = record
    require(previous["end"] == cut, "WAL does not end at the winner cut")
    endpoint_by_start = {record["start"]: record["end"] for record in tail["records"]}
    for tag in tail["blocks"]:
        require(endpoint_by_start.get(tag["start"]) == tag["end"], "orphan native WAL block tag")
        if tag["relation"] == relation and tag["fork"] == 0:
            key = str(tag["block"])
            changed[key] = max(changed.get(key, 0), tag["end"])
    require(changed == proof["changed"], "regenerated physical page evidence differs")
    return proof


def rescore(directory, arm, keys, oracle, receipts, protocol, proof, write_ack):
    measures = dict.fromkeys(TOTAL_FIELDS, 0)
    previous_finish = 0.0
    source_keys = set()
    offered_keys = set()
    allowed = {
        "physical": {"certified", "source"},
        "logical": {"cdc", "source"},
        "bulk": {"source"},
    }[arm]
    with (directory / "offers.csv").open(newline="") as stream:
        for number, (key, row) in enumerate(zip(keys, DictReader(stream), strict=True)):
            planned = number / protocol["offers_per_second"]
            require(row["key"] == key and float(row["arrived_s"]) == planned, "changed offer sequence or clock")
            measures["offered"] += 1
            offered_keys.add(key)
            if row["path"] == "expired":
                require(not row["finished_s"] and not row["value_json"], "expired offer has response")
                continue
            require(row["path"] in allowed, "unexpected service route")
            finish = float(row["finished_s"])
            require(finish >= max(previous_finish, planned, write_ack), "completion chronology")
            previous_finish = finish
            value = json.loads(row["value_json"])
            correct = value == oracle[key]
            measures["completed"] += 1
            measures["wrong"] += not correct
            measures["on_time"] += correct and finish <= planned + protocol["deadline_s"]
            if row["path"] == "source":
                source_keys.add(key)
            elif row["path"] == "cdc":
                measures["cdc_completions"] += 1
            elif row["path"] == "certified":
                receipt = receipts[key]
                require(receipt["xmax"] == 0 and receipt["value"] == value
                        and proof["floor"] <= receipt["lo"] <= receipt["hi"] <= proof["replay_end"]
                        and receipt["lo"] >= proof["changed"].get(str(receipt["block"]), 0),
                        "certified response fails derived guard")
                measures["certified"] += 1
    measures["source_revalidation_keys"] = len(source_keys) if arm != "bulk" else len(oracle)
    require(load(directory / "oracle.json") == {key: oracle[key] for key in offered_keys},
            "timed oracle differs from full promoted projection")
    return measures


def check_episode(directory, row, shape, original, prefix, tail):
    arm, block, profile = row["arm"], row["block"], row["profile"]
    require(row == load(directory / "metrics.json"), "episode summaries differ from per-episode metrics")
    promotion, fault = row["promotion"], row["fault"]
    history_file = directory / "runtime" / "standby" / "pg_wal" / f"{promotion['target_tli']:08X}.history"
    if history_file.is_file():
        require(history_file.read_text().splitlines() == promotion["history"].splitlines(),
                "archived native timeline history disagrees with controller")
    parent, fork, _ = promotion["history"].strip().split(maxsplit=2)
    high, low = (int(field, 16) for field in fork.split("/"))
    cut = high * (1 << 32) + low
    require(cut == promotion["replay_end"] == promotion["fork_lsn"] == promotion["ancestor_end"]
            and int(parent) == promotion["origin_tli"] and promotion["target_tli"] == int(parent) + 1
            and row["anchor"] < fault["required_items_cut"] <= fault["pre_fault_replay"] <= cut
            and fault["writer"]["acknowledged"] > 0 and fault["writer"]["disconnect_s"] >= 0,
            "fault or cut is inconsistent with actual timeline history and paired edits")
    require(row["durable_unrelated_write"] and row["staging"]["closed_ready"] and not row["error"],
            "counted episode admitted missing preparation")
    require(0 < fault["primary_down_s"] <= fault["promoted_s"] <= row["ready_s"] <= row["write_ack_s"]
            and 0 <= row["prepare_s"] + row["publish_s"] <= row["ready_s"],
            "publication and write acknowledgment chronology")
    oracle = original | prefix | tail
    require(oracle == load(directory / "winner-projection.json"), "full SQL oracle differs from fixture")
    with gzip.open(directory / "receipts.json.gz", "rt") as stream:
        receipts = json.load(stream)
    require({key: receipt["value"] for key, receipt in receipts.items()} == original
            and len({receipt["block"] for receipt in receipts.values()}) == len(original)
            and {receipt["origin"] for receipt in receipts.values()} == {row["origin"]},
            "receipts do not represent one-row-per-block initial state")
    relation, = {receipt["relation"] for receipt in receipts.values()}
    floor = load(directory / "physical.json")["proof"]["floor"]
    proof = None
    frames = 0
    if arm == "logical":
        frames = check_logical(directory, row, floor, cut, prefix, tail)
    elif arm == "physical":
        proof = check_physical(directory, row, floor, cut, relation)
    counts = rescore(directory, arm, offer_keys(profile, block, original, row["offered"]),
                     oracle, receipts, shape, proof, row["write_ack_s"])
    require(counts["offered"] == shape["duration_s"] * shape["offers_per_second"], "wrong number of offers")
    for field in TARGET_COUNTERS:
        delta = row["source_counters_after"][field] - row["source_counters_before"][field]
        require(delta == row[field] and delta >= 0, "counter snapshot mismatch")
        counts["heap_index_block_requests"] += delta
    require(all(counts[k] == row[k] for k in counts) and not counts["wrong"], "raw trace totals disagree")
    require(row["expired"] == counts["offered"] - counts["completed"], "incorrect expiry count")
    return {**row, **counts}, frames


def score(rows, profile):
    groups = {arm: sorted((row for row in rows if row["profile"] == profile and row["arm"] == arm),
                          key=lambda row: row["block"]) for arm in ARMS}
    gaps = [100 * (left["on_time"] - right["on_time"]) / left["offered"]
            for left, right in zip(groups["physical"], groups["logical"], strict=True)]
    rng = Random(429881)
    sampled = []
    for _ in range(10000):
        indices = rng.choices(range(len(gaps)), k=len(gaps))
        sampled.append(sum(gaps[index] for index in indices) / len(gaps))
    sampled.sort()
    arm_summaries = {}
    for arm, members in groups.items():
        sums = {field: sum(row[field] for row in members) for field in TOTAL_FIELDS}
        for field in MEDIAN_FIELDS:
            valid = [row[field] for row in members if row[field] is not None]
            if valid:
                sums["median_" + field] = median(valid)
        arm_summaries[arm] = sums
    wins = sum(gap > 0 for gap in gaps)
    return {"physical_minus_logical_pp": mean(gaps), "paired_pp": gaps,
            "paired_95_pp": [sampled[249], sampled[9749]], "wins": wins,
            "directional_physical_edge": sampled[249] > 0 and wins >= 5, "arms": arm_summaries}


def audit(run):
    root = Path(__file__).resolve().parents[1]
    protocol = load(run / "protocol.json")
    require(not protocol["smoke"] and protocol["block_floor"] == 101
            and protocol["orders"] == [list(item) for item in permutations(ARMS)]
            and protocol["profiles"] == list(PROFILES), "counted protocol or order changed")
    for filename, expected in protocol["file_sha256"].items():
        require(digest(root / filename) == expected, f"frozen source changed: {filename}")
    require(digest(run / "CDC_PROTOCOL.md") == protocol["file_sha256"]["CDC_PROTOCOL.md"],
            "retained protocol copy changed")
    settings = protocol["protocol"]
    require((settings["resident_keys"], settings["offers_per_second"], settings["duration_s"],
             settings["deadline_s"], settings["repeats"]) == (12288, 5000, 2.0, .075, 6),
            "frozen experiment workload differs from declared protocol")
    original, prefix, tail = fixture(settings["resident_keys"])
    rows = load(run / "episodes.json")
    expected_tags = [
        (profile, block, arm)
        for profile in PROFILES
        for block, order in enumerate(protocol["orders"], 101)
        for arm in order
    ]
    require([(row["profile"], row["block"], row["arm"]) for row in rows] == expected_tags,
            "missing, extra or misordered trial")
    checked, frames = [], 0
    for row in rows:
        name = f"{row['profile']}-{row['block']}-{row['arm']}"
        try:
            result, nframes = check_episode(run / name, row, settings, original, prefix, tail)
        except (ValueError, TypeError, KeyError) as error:
            raise ValueError(f"{name}: {error}") from error
        checked.append(result)
        frames += nframes
    reported = load(run / "decision.json")
    regenerated = {"complete": True, "adverse": [], "profiles": {
        profile: score(checked, profile) for profile in PROFILES
    }}
    assert_same(regenerated, reported, "reported versus independently regenerated decision")
    return {
        "passed": True,
        "cohort": run.name,
        "episodes_verified": len(checked),
        "offers_verified": sum(row["offered"] for row in checked),
        "completed": sum(row["completed"] for row in checked),
        "on_time": sum(row["on_time"] for row in checked),
        "wrong": sum(row["wrong"] for row in checked),
        "native_pgoutput_frames_verified": frames,
        "decision": regenerated,
        "sha256": {filename: digest(run / filename)
                   for filename in ("protocol.json", "episodes.json", "decision.json")},
        "audit_code_sha256": digest(Path(__file__)),
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--write", action="store_true", help="create one independent audit record")
    args = parser.parse_args()
    result = audit(args.run)
    encoded = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if args.write:
        with (args.run / "independent-audit.json").open("x") as stream:
            stream.write(encoded)
    else:
        print(encoded, end="")


if __name__ == "__main__":
    main()
