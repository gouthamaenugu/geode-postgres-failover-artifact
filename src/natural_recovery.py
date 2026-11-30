"""Paired natural-summary Geode recovery and exact covering SQL recovery."""

import argparse
from collections import Counter
import csv
from dataclasses import asdict, dataclass
import gzip
from hashlib import sha256
import json
from pathlib import Path
import platform
import random
import resource
from statistics import mean, median
import subprocess
import time
from uuid import uuid4

from geode_lab import GeodeCluster
from pg_lab import PostgresLab, flush_lsn, read_receipt_batch, scalar
from pilot import relation_identity
from pressure_trace import offered
from scale_challenge import BULK_SQL
from scale_controls import RecoveryReads
from scale_fixture import assemble_winner_proof, crash_streaming_primary, stage_summaries
from scale_pilot import Protocol, Service, _record_observations, serve
from scale_wal import build_reader
from study import GEODE_HOME, PG_BIN, PROJECT, current_projection, new_run, write_json


@dataclass(frozen=True)
class Layout:
    name: str
    padding: int
    divisor: int


LAYOUTS = (
    Layout("wide-full", 5_000, 1),
    Layout("dense-full", 512, 1),
    Layout("wide-half", 5_000, 2),
)
PROFILES = ("stable", "shift")
ORDERS = (
    ("physical", "bulk"), ("bulk", "physical"), ("bulk", "physical"), ("physical", "bulk"),
)
BLOCK_START = 201
FAULT_SEED = 434_000
RESIDENCY_SEED = 431_801
BOOTSTRAP_SEED = 435_101
COMPARABLE_ERRORS = (ValueError, OSError, RuntimeError, subprocess.SubprocessError)


def resident_keys(layout, domain):
    return sorted(random.Random(RESIDENCY_SEED).sample(domain, len(domain) // layout.divisor))


def fill_source(lab, layout, domain, keys, origin):
    with lab.connect("primary") as primary:
        primary.execute("""
            CREATE TABLE items (
                id integer,
                value text NOT NULL,
                padding text NOT NULL,
                PRIMARY KEY (id) INCLUDE (value)
            )
        """)
        primary.execute("ALTER TABLE items ALTER COLUMN padding SET STORAGE PLAIN")
        primary.execute("CREATE TABLE markers (payload text NOT NULL)")
        primary.execute("CREATE TABLE write_probe (note text PRIMARY KEY)")
        primary.execute("""
            INSERT INTO items
            SELECT i, lpad(i::text, 8, '0') || ':original', repeat('p', %s)
            FROM generate_series(1, %s) AS i
        """, (layout.padding, len(domain)))
        primary.execute("VACUUM (FREEZE, ANALYZE) items")
        primary.execute("CHECKPOINT")

    lab.start_standby()
    with lab.connect("primary") as primary:
        base_pages = scalar(primary, """
            SELECT pg_relation_size('items', 'main') / current_setting('block_size')::int
        """)
        primary.execute("INSERT INTO markers VALUES ('receipt floor')")
        floor = flush_lsn(primary)
        start = time.perf_counter()
        receipts = read_receipt_batch(primary, keys, origin=origin)
        fill_s = time.perf_counter() - start
        primary.execute("UPDATE items SET value = value || ':prefix' WHERE mod(id, 67) = 0")
        primary.execute("CHECKPOINT")
        primary.execute("INSERT INTO markers VALUES ('staging anchor')")
        lab.wait_replay(flush_lsn(primary))
    if set(receipts) != set(map(str, keys)) or len({row["relation"] for row in receipts.values()}) != 1:
        raise RuntimeError("The fixed resident set did not produce matching receipts")
    if (layout.padding == 5_000 and base_pages != len(domain)
            or layout.padding == 512 and base_pages >= len(domain) // 4):
        raise RuntimeError(f"Unexpected physical density for {layout.name}: {base_pages}")
    return receipts, floor, next(iter(receipts.values()))["relation"], fill_s, base_pages


def cpu_s(who):
    usage = resource.getrusage(who)
    return usage.ru_utime + usage.ru_stime


def exact_cut(promotion):
    ends = {promotion[name] for name in ("ancestor_end", "replay_end", "fork_lsn")}
    return len(ends) == 1


def make_physical_proof(reader, lab, prefix, relation, floor, promotion, binding, system_identifier):
    if not exact_cut(promotion) or binding["relation"] != relation:
        return binding, "demand-sql", [{"error": "The winner's exact cut or relation is unverified"}]
    attempts = []
    candidates = [("staged", prefix), ("full-wal", [])] if prefix else [("full-wal", [])]
    for route, summaries in candidates:
        capture = None
        try:
            proof, capture = assemble_winner_proof(
                reader=reader, survivor=lab.standby_dir, prefix=summaries, origin=binding["origin"],
                relation=relation, floor=floor, promotion=promotion, binding=binding,
                system_identifier=system_identifier,
            )
            if not proof["complete"]:
                raise RuntimeError("The evidence has a range, lineage or relation limit")
        except COMPARABLE_ERRORS as exc:
            attempts.append({"route": route, "capture": capture, "error": f"{type(exc).__name__}: {exc}"})
            continue
        attempts.append({"route": route, "capture": capture, "error": None})
        return proof, route, attempts
    return binding, "demand-sql", attempts


def trial(run, geode, reader, protocol, layout, arm, profile, block, epoch):
    run.mkdir()
    domain = list(range(1, protocol.resident_keys + 1))
    keys = resident_keys(layout, domain)
    offers = offered(protocol, profile, block)
    origin = str(uuid4())
    attempts = []
    with PostgresLab(PG_BIN, run / "runtime") as lab:
        receipts, floor, relation, fill_s, base_pages = fill_source(lab, layout, domain, keys, origin)
        cache_start = time.perf_counter()
        receipt_ids = list(receipts)
        for offset in range(0, len(receipt_ids), 1024):
            batch = receipt_ids[offset:offset + 1024]
            if not geode.put({key: receipts[key] for key in batch}):
                raise RuntimeError("Could not populate Geode receipt values")
        cache_s = time.perf_counter() - cache_start
        with lab.connect("standby") as standby:
            anchor, raw_summaries, prefix, staging = stage_summaries(
                standby, arm="summary" if arm == "physical" else "bulk",
                relation=relation, timeline=lab.origin_tli, floor=floor,
            )
        start, promotion, fault = crash_streaming_primary(lab, FAULT_SEED + block)
        cut = promotion["ancestor_end"]
        with lab.connect("standby") as winner:
            winner_relation = relation_identity(winner)
            source_id = int(scalar(winner, "SELECT system_identifier FROM pg_control_system()"))
            binding = {
                "epoch": epoch, "origin": origin, "relation": winner_relation, "floor": floor,
                "replay_end": cut, "complete": False, "changed": {},
            }
            reads = RecoveryReads(winner, binding)
            prep_start = time.perf_counter()
            own_before = cpu_s(resource.RUSAGE_SELF)
            children_before = cpu_s(resource.RUSAGE_CHILDREN)
            if arm == "physical":
                proof, route, attempts = make_physical_proof(
                    reader, lab, prefix, relation, floor, promotion, binding, source_id,
                )
            else:
                proof, route = binding, "bulk"
                projection = winner.execute(BULK_SQL).fetchall()
                reads.row_values.update(dict.fromkeys(map(str, domain)))
                reads.row_values.update((str(key), value) for key, value in projection)
            own_cpu = cpu_s(resource.RUSAGE_SELF) - own_before
            children_cpu = cpu_s(resource.RUSAGE_CHILDREN) - children_before
            prep_s = time.perf_counter() - prep_start
            publication = time.perf_counter()
            if arm == "physical":
                geode.install(proof)
            publish_s = time.perf_counter() - publication if arm == "physical" else 0
            ready_s = time.perf_counter() - start
            winner.execute("SET synchronous_commit = on")
            winner.execute("INSERT INTO write_probe VALUES ('recovery request')")
            write_ack_s = time.perf_counter() - start
            service = Service(geode, reads, "summary" if arm == "physical" else "bulk", proof)
            observations = serve(offers, service, protocol, start)
            work = reads.measure()
            oracle = current_projection(winner, list(map(str, domain)))
            write_ok = scalar(winner, "SELECT count(*) = 1 FROM write_probe")
    successful_captures = [row["capture"] for row in attempts if row.get("capture") is not None]
    metrics = {
        "layout": layout.name, "arm": arm, "profile": profile, "block": block,
        "origin": origin, "resident_keys": len(receipts), "fixture_rows": len(domain),
        "base_heap_pages": base_pages, "resident_pages": len({row["block"] for row in receipts.values()}),
        "promotion": promotion, "fault": fault, "floor": floor, "anchor": anchor,
        "relation_preserved": relation == winner_relation, "source_identifier": source_id,
        "fill_s": fill_s, "geode_fill_s": cache_s, "staging": staging, "route": route,
        "proof_complete": proof["complete"], "attempts_with_errors": sum(bool(row["error"]) for row in attempts),
        "successful_decode_calls": len(successful_captures),
        "decoded_request_bytes": sum(row["read_bytes"] for row in successful_captures),
        "prep_s": prep_s, "prep_controller_cpu_s": own_cpu, "prep_child_cpu_s": children_cpu,
        "publish_s": publish_s, "ready_s": ready_s, "write_ack_s": write_ack_s,
        "durable_unrelated_write": write_ok, "refusals": service.refusals, **work,
    }
    metrics.update(_record_observations(run / "offers.csv", observations, oracle, protocol.deadline_s))
    metrics["offered"] = len(offers)
    with gzip.open(run / "receipts.json.gz", "wt", encoding="utf-8") as stream:
        json.dump(receipts, stream, sort_keys=True)
    write_json(run / "oracle.json", oracle)
    write_json(run / "wal.json", {"summaries": raw_summaries, "attempts": attempts, "proof": proof})
    write_json(run / "metrics.json", metrics)
    print(
        f"{run.name} {route} {metrics['on_time']}/{len(offers)} on time "
        f"{metrics['wrong']} wrong, {metrics['heap_index_block_requests']} requests",
        flush=True,
    )
    return metrics


def expected_value(key):
    if key in (5, 29, 47, 101):
        return None
    value = f"{key:08}:original"
    if key % 67 == 0:
        value += ":prefix"
    if key % 487 == 0:
        value += ":tail"
    return value


def audit_trial(folder, protocol, layout, arm, profile, block):
    reported = json.loads((folder / "metrics.json").read_text())
    if tuple(reported[key] for key in ("layout", "arm", "profile", "block")) != (
        layout.name, arm, profile, block,
    ):
        raise ValueError(f"Episode header mismatch: {folder}")
    domain = list(range(1, protocol.resident_keys + 1))
    with gzip.open(folder / "receipts.json.gz", "rt", encoding="utf-8") as stream:
        receipts = json.load(stream)
    if set(receipts) != set(map(str, resident_keys(layout, domain))):
        raise ValueError(f"Cached keys differ from the fixed population: {folder}")
    oracle = json.loads((folder / "oracle.json").read_text())
    if oracle != {str(key): expected_value(key) for key in domain}:
        raise ValueError(f"Independent deterministic target differs from exact SQL: {folder}")
    counts = Counter()
    fallback_keys = set()
    with (folder / "offers.csv").open(newline="") as stream:
        for row, offer in zip(csv.DictReader(stream), offered(protocol, profile, block), strict=True):
            key = row["key"]
            if (key, float(row["arrived_s"])) != (offer.key, offer.offset_s):
                raise ValueError(f"Offered key or time differs from the matched schedule: {folder}")
            counts["offered"] += 1
            if row["finished_s"] == "":
                if row["path"] != "expired" or row["value_json"]:
                    raise ValueError(f"An incomplete response has a value: {folder}")
                counts["expired"] += 1
                continue
            actual = json.loads(row["value_json"])
            finished = float(row["finished_s"])
            if finished < offer.offset_s:
                raise ValueError(f"A response preceded the scheduled arrival: {folder}")
            counts["completed"] += 1
            counts["wrong"] += actual != oracle[key]
            counts["on_time"] += actual == oracle[key] and finished <= offer.offset_s + protocol.deadline_s
            counts["certified"] += row["path"] == "certified"
            if row["path"] == "certified" and (key not in receipts or actual != receipts[key]["value"]):
                raise ValueError(f"Certified response disagrees with the receipt: {folder}")
            if arm == "physical" and row["path"] == "source":
                fallback_keys.add(key)
    before, after = reported["source_counters_before"], reported["source_counters_after"]
    buffers = sum(after[name] - before[name] for name in (
        "heap_blks_read", "heap_blks_hit", "idx_blks_read", "idx_blks_hit",
    ))
    reads = sum(after[name] - before[name] for name in ("heap_blks_read", "idx_blks_read"))
    counts["heap_index_block_requests"] = buffers
    if any(reported[name] != counts[name] for name in (
        "offered", "expired", "completed", "wrong", "on_time", "certified", "heap_index_block_requests",
    )):
        raise ValueError(f"Reported results differ from archived offers and counters: {folder}")
    if arm == "physical" and len(fallback_keys) != reported["source_revalidation_keys"]:
        raise ValueError(f"Distinct source-route keys differ from source memo: {folder}")
    unchanged = {key for key in fallback_keys if key in receipts and receipts[key]["value"] == oracle[key]}
    return {
        **reported, "verified_fallback_keys": len(fallback_keys),
        "unchanged_resident_revalidations": len(unchanged), "verified_target_reads": reads,
    }


def paired_interval(values):
    rng = random.Random(BOOTSTRAP_SEED)
    boot = sorted(mean(rng.choices(values, k=len(values))) for _ in range(10_000))
    return [boot[249], boot[9749]]


def analyze(run, protocol, *, smoke):
    cells = {}
    for layout in LAYOUTS:
        for profile in PROFILES:
            pairs = [
                [audit_trial(
                    run / f"{layout.name}-{profile}-{block}-{arm}", protocol, layout, arm, profile, block,
                ) for arm in ("physical", "bulk")]
                for block in range(BLOCK_START, BLOCK_START + (1 if smoke else len(ORDERS)))
            ]
            physical, bulk = zip(*pairs, strict=True)
            gap = [100 * (p["on_time"] / p["offered"] - b["on_time"] / b["offered"]) for p, b in pairs]
            buffer_gap = [
                100 * (p["heap_index_block_requests"] / b["heap_index_block_requests"] - 1)
                if b["heap_index_block_requests"] else None for p, b in pairs
            ]
            whole = all(
                row["durable_unrelated_write"] and exact_cut(row["promotion"])
                and row["promotion"]["ancestor_end"] >= row["fault"]["required_items_cut"]
                and row["relation_preserved"] for p in pairs for row in p
            )
            correct = not any(row["wrong"] for p in pairs for row in p)
            groups = {}
            for arm, rows in (("physical", physical), ("bulk", bulk)):
                groups[arm] = {
                    **{key: sum(row[key] for row in rows) for key in (
                        "offered", "on_time", "completed", "wrong", "certified", "expired",
                        "heap_index_block_requests", "verified_target_reads", "verified_fallback_keys",
                        "unchanged_resident_revalidations", "decoded_request_bytes",
                    )},
                    **{f"median_{key}": median(row[key] for row in rows) for key in (
                        "base_heap_pages", "resident_pages", "prep_s", "prep_controller_cpu_s",
                        "prep_child_cpu_s", "publish_s", "ready_s", "write_ack_s",
                    )},
                    "routes": dict(Counter(row["route"] for row in rows)),
                }
            buffers_defined = all(value is not None for value in buffer_gap)
            cells[f"{layout.name}/{profile}"] = {
                "groups": groups, "paired_ontime_pp": gap,
                "paired_buffer_percent": buffer_gap,
                "mean_ontime_pp": mean(gap), "ontime_95_pp": None if smoke else paired_interval(gap),
                "mean_buffer_percent": mean(buffer_gap) if buffers_defined else None,
                "buffer_95_percent": paired_interval(buffer_gap) if buffers_defined and not smoke else None,
                "write_and_cut_checks": whole,
                "all_completed_correct": correct,
                "cell_operational_gate": (
                    not smoke and whole and correct and mean(gap) >= -2
                    and buffers_defined and all(value < 0 for value in buffer_gap)
                ),
            }
    return {"smoke": smoke, "cells": cells}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group()
    options.add_argument("--smoke", action="store_true", help="Run one noncounted block per cell")
    options.add_argument("--audit", type=Path, help="Rescore an existing run without starting servers")
    args = parser.parse_args()
    protocol = Protocol()
    if args.audit:
        recorded = json.loads((args.audit / "protocol.json").read_text())
        print(json.dumps(analyze(args.audit, Protocol(**recorded["parameters"]), smoke=recorded["smoke"]),
                         indent=2, sort_keys=True))
        return
    run = new_run("natural-recovery-smoke" if args.smoke else "natural-recovery")
    print(f"Evidence directory: {run}", flush=True)
    reader = build_reader(PG_BIN)
    protocol_path = PROJECT / "NATURAL_PROTOCOL.md"
    sources = (*sorted((PROJECT / "src").glob("*.py")), PROJECT / "geode/GeodePilot.java",
               PROJECT / "wal_reader/read_tail.c", protocol_path)
    write_json(run / "protocol.json", {
        "parameters": asdict(protocol), "layout_order": [asdict(layout) for layout in LAYOUTS],
        "profiles": PROFILES, "orders": ORDERS, "block_start": BLOCK_START, "fault_seed": FAULT_SEED,
        "residency_seed": RESIDENCY_SEED, "bootstrap_seed": BOOTSTRAP_SEED,
        "platform": platform.platform(), "smoke": args.smoke, "stock_wal_level": "replica",
        "file_sha256": {str(path.relative_to(PROJECT)): sha256(path.read_bytes()).hexdigest() for path in sources},
        "reader_sha256": sha256(reader.read_bytes()).hexdigest(),
    })
    (run / protocol_path.name).write_bytes(protocol_path.read_bytes())
    rows = []
    for layout in LAYOUTS:
        with GeodeCluster(GEODE_HOME, run / "runtime" / layout.name) as geode:
            orders = ORDERS[:1] if args.smoke else ORDERS
            for i, order in enumerate(orders):
                block = BLOCK_START + i
                for profile in PROFILES if i % 2 == 0 else PROFILES[::-1]:
                    for arm in order:
                        rows.append(trial(run / f"{layout.name}-{profile}-{block}-{arm}", geode, reader,
                                          protocol, layout, arm, profile, block, len(rows) + 1))
                        write_json(run / "episodes.json", rows)
    write_json(run / "decision.json", analyze(run, protocol, smoke=args.smoke))


if __name__ == "__main__":
    main()
