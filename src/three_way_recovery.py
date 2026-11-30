"""Matched no-wait comparison of Geode WAL, guarded page, and covering SQL recovery."""

import argparse
from collections import Counter
import csv
from dataclasses import asdict
import gzip
from hashlib import sha256
from itertools import permutations
import json
from pathlib import Path
import platform
import random
from statistics import mean, median
import time
from uuid import uuid4

from evidence import receipt_on_cut
from natural_recovery import LAYOUTS as NATURAL_LAYOUTS
from natural_recovery import audit_trial, exact_cut, fill_source, make_physical_proof, resident_keys
from pg_lab import PostgresLab, scalar
from pilot import relation_identity
from pressure_trace import offered
from recovery_resource import MeasuredGeodeCluster, delta, snapshot
from scale_challenge import BULK_SQL
from scale_controls import RecoveryReads
from scale_fixture import crash_streaming_primary, stage_summaries
from scale_pilot import Protocol, Service, _record_observations, serve
from scale_wal import build_reader
from study import GEODE_HOME, PG_BIN, PROJECT, current_projection, new_run, write_json


ARMS = ("physical", "page", "bulk")
LAYOUTS = tuple(layout for layout in NATURAL_LAYOUTS if layout.name in ("wide-full", "dense-full"))
PROFILES = ("stable", "shift")
ORDERS = tuple(permutations(ARMS))
BLOCK_START = 301
FAULT_SEED = 448_000
BOOTSTRAP_SEED = 448_501
BOOTSTRAP_DRAWS = 10_000
MAX_ON_TIME_LOSS_PP = 2


class PageMemo(dict):
    """Record completed SQL probe batches when the inherited control memoizes them."""

    def __init__(self):
        super().__init__()
        self.batches = []

    def update(self, observations):
        self.batches.append(list(observations))
        super().update(observations)


class TimedReads(RecoveryReads):
    """Keep page validation and exact-row SQL work distinct."""

    def __init__(self, conn, binding):
        super().__init__(conn, binding)
        self.page_lsns = PageMemo()
        self.page_s = 0.0
        self.exact_s = 0.0

    def read_pages(self, receipts):
        started = time.perf_counter()
        try:
            return super().read_pages(receipts)
        finally:
            self.page_s += time.perf_counter() - started

    def read_rows(self, keys):
        started = time.perf_counter()
        try:
            return super().read_rows(keys)
        finally:
            self.exact_s += time.perf_counter() - started


def retained_segments(lab, timeline):
    prefix = f"{timeline:08X}"
    return {
        path.name: path.stat().st_size for path in sorted((lab.standby_dir / "pg_wal").iterdir())
        if path.is_file() and len(path.name) == 24 and path.name.startswith(prefix)
        and all(char in "0123456789ABCDEF" for char in path.name)
    }


def resource_sample(geode, lab, winner):
    started = time.perf_counter_ns()
    data = snapshot(geode, lab, winner)
    return data, (time.perf_counter_ns() - started) / 1e9


def trial(run, geode, reader, protocol, layout, arm, profile, block, epoch):
    run.mkdir()
    domain = list(range(1, protocol.resident_keys + 1))
    keys = resident_keys(layout, domain)
    offers = offered(protocol, profile, block)
    origin = str(uuid4())
    attempts = []
    bulk_fetch_s = bulk_memo_s = None
    bulk_rows_loaded = 0
    with PostgresLab(PG_BIN, run / "runtime") as lab:
        receipts, floor, relation, fill_s, base_pages = fill_source(lab, layout, domain, keys, origin)
        cache_start = time.perf_counter()
        receipt_ids = list(receipts)
        for offset in range(0, len(receipt_ids), 1024):
            batch = receipt_ids[offset:offset + 1024]
            if not geode.put({key: receipts[key] for key in batch}):
                raise RuntimeError("Could not populate the common receipt values")
        cache_s = time.perf_counter() - cache_start
        with lab.connect("standby") as standby:
            anchor, summaries, prefix, staging = stage_summaries(
                standby, arm="summary" if arm == "physical" else arm,
                relation=relation, timeline=lab.origin_tli, floor=floor,
            )

        started, promotion, fault = crash_streaming_primary(lab, FAULT_SEED + block)
        cut = promotion["ancestor_end"]
        with lab.connect("standby") as winner:
            winner_relation = relation_identity(winner)
            source_id = int(scalar(winner, "SELECT system_identifier FROM pg_control_system()"))
            binding = {
                "epoch": epoch, "origin": origin, "relation": winner_relation, "floor": floor,
                "replay_end": cut, "complete": False, "changed": {},
            }
            reads = TimedReads(winner, binding)
            before, before_probe_s = resource_sample(geode, lab, winner)
            prep_started = time.perf_counter()
            proof, route = binding, arm
            if arm == "physical":
                proof, route, attempts = make_physical_proof(
                    reader, lab, prefix, relation, floor, promotion, binding, source_id,
                )
            elif arm == "page" and (not exact_cut(promotion) or relation != winner_relation):
                route = "demand-sql"
            elif arm == "bulk":
                part = time.perf_counter()
                rows = winner.execute(BULK_SQL).fetchall()
                bulk_fetch_s = time.perf_counter() - part
                bulk_rows_loaded = len(rows)
                part = time.perf_counter()
                reads.row_values.update(dict.fromkeys(map(str, domain)))
                reads.row_values.update((str(key), value) for key, value in rows)
                bulk_memo_s = time.perf_counter() - part
            prep_s = time.perf_counter() - prep_started

            publication = time.perf_counter()
            if route in {"staged", "full-wal", "page"}:
                geode.install(proof)
                publish_s = time.perf_counter() - publication
            else:
                publish_s = 0.0
            ready_s = time.perf_counter() - started
            winner.execute("SET synchronous_commit = on")
            winner.execute("INSERT INTO write_probe VALUES ('recovery request')")
            write_ack_s = time.perf_counter() - started
            service_arm = {"staged": "summary", "full-wal": "summary"}.get(route, route)
            service = Service(geode, reads, service_arm, proof)
            observations = serve(offers, service, protocol, started)
            finished_s = time.perf_counter() - started
            last_answer_s = next((row[2] for row in reversed(observations) if row[2] is not None), None)
            after, after_probe_s = resource_sample(geode, lab, winner)
            usage = delta(before, after)
            work = reads.measure()
            oracle = current_projection(winner, list(map(str, domain)))
            write_ok = scalar(winner, "SELECT count(*) = 1 FROM write_probe")
            plan = winner.execute("EXPLAIN (FORMAT JSON) " + BULK_SQL).fetchone()[0] if arm == "bulk" else None
            wal_segments = retained_segments(lab, promotion["origin_tli"])

    captures = [row["capture"] for row in attempts if row.get("capture") is not None]
    metrics = {
        "layout": layout.name, "arm": arm, "profile": profile, "block": block, "epoch": epoch,
        "origin": origin, "resident_keys": len(receipts), "fixture_rows": len(domain),
        "base_heap_pages": base_pages, "resident_pages": len({row["block"] for row in receipts.values()}),
        "promotion": promotion, "fault": fault, "floor": floor, "anchor": anchor,
        "relation_preserved": relation == winner_relation, "source_identifier": source_id,
        "fill_s": fill_s, "geode_fill_s": cache_s, "staging": staging, "route": route,
        "proof_complete": proof["complete"], "attempts_with_errors": sum(bool(row["error"]) for row in attempts),
        "successful_decode_calls": len(captures), "decoded_request_bytes": sum(row["read_bytes"] for row in captures),
        "retained_old_wal_bytes": sum(wal_segments.values()), "prep_s": prep_s,
        "publish_s": publish_s, "ready_s": ready_s, "write_ack_s": write_ack_s, "finished_s": finished_s,
        "last_answer_s": last_answer_s, "bulk_rows_loaded": bulk_rows_loaded,
        "bulk_fetch_s": bulk_fetch_s, "bulk_memo_s": bulk_memo_s, "page_read_s": reads.page_s,
        "exact_read_s": reads.exact_s, "geode_query_s": service.geode_s, "region_queries": service.region_queries,
        "durable_unrelated_write": write_ok, "refusals": service.refusals,
        "resource_probe_before_s": before_probe_s, "resource_probe_after_s": after_probe_s,
        "resources": usage, **work,
    }
    metrics.update(_record_observations(run / "offers.csv", observations, oracle, protocol.deadline_s))
    metrics["offered"] = len(offers)
    with gzip.open(run / "receipts.json.gz", "wt", encoding="utf-8") as stream:
        json.dump(receipts, stream, sort_keys=True)
    write_json(run / "oracle.json", oracle)
    write_json(run / "wal.json", {
        "summaries": summaries, "attempts": attempts, "proof": proof, "retained_old_segments": wal_segments,
    })
    write_json(run / "page-lsns.json", {"memo": reads.page_lsns, "batches": reads.page_lsns.batches})
    write_json(run / "sample-source-plan.json", plan)
    write_json(run / "resource-snapshots.json", {"preparation": before, "after_service": after})
    write_json(run / "metrics.json", metrics)
    print(f"{run.name}: {route}, {metrics['on_time']}/{len(offers)} on time, "
          f"{metrics['wrong']} wrong, {metrics['heap_index_block_requests']} target requests", flush=True)
    return metrics


def interval(values):
    rng = random.Random(BOOTSTRAP_SEED)
    estimates = sorted(mean(rng.choices(values, k=len(values))) for _ in range(BOOTSTRAP_DRAWS))
    return [estimates[249], estimates[9749]]


def audit_episode(path, protocol, layout, arm, profile, block):
    row = audit_trial(path, protocol, layout, arm, profile, block)
    routes = {"certified": set(), "source": set()}
    with (path / "offers.csv").open(newline="") as stream:
        for observation in csv.DictReader(stream):
            if observation["path"] in routes:
                routes[observation["path"]].add(observation["key"])
    if routes["certified"] & routes["source"] or any(routes["certified"]) and arm == "bulk":
        raise ValueError(f"Unexpected winner response routes at {path}")
    if arm in ("physical", "page") and row["source_revalidation_keys"] != len(routes["source"]):
        raise ValueError(f"Source memo and trace disagree at {path}")
    page_data = json.loads((path / "page-lsns.json").read_text())
    pages = page_data["memo"]
    blocks = [str(block) for batch in page_data["batches"] for block in batch]
    if (len(page_data["batches"]) != row["source_page_queries"] or len(set(blocks)) != len(blocks)
            or set(blocks) != set(pages) or len(pages) != row["source_page_blocks_requested"]
            or sum(value is not None for value in pages.values()) != row["source_page_blocks"]):
        raise ValueError(f"Page query census differs from the memo at {path}")
    if (arm, row["route"]) in {("page", "page"), ("physical", "staged"), ("physical", "full-wal")}:
        with gzip.open(path / "receipts.json.gz", "rt", encoding="utf-8") as stream:
            receipts = json.load(stream)
        proof = json.loads((path / "wal.json").read_text())["proof"]
        demanded = routes["certified"] | routes["source"]
        eligible = {key: receipts[key] for key in demanded if key in receipts and receipt_on_cut(receipts[key], proof)}
        if arm == "page":
            if {str(receipt["block"]) for receipt in eligible.values()} != set(pages):
                raise ValueError(f"The page comparator did not probe the demanded eligible blocks at {path}")
            expected = {
                key for key, receipt in eligible.items()
                if pages[str(receipt["block"])] is not None and 0 < pages[str(receipt["block"])] <= receipt["lo"]
            }
        else:
            expected = {
                key for key, receipt in eligible.items()
                if proof["complete"] and proof["changed"].get(str(receipt["block"]), 0) <= receipt["lo"]
            }
        if expected != routes["certified"]:
            raise ValueError(f"{arm} guard results differ from retained observations at {path}")
    if arm == "bulk":
        plan = json.loads((path / "sample-source-plan.json").read_text())[0]["Plan"]
        row["bulk_plan_node"] = plan["Node Type"]
        oracle = json.loads((path / "oracle.json").read_text())
        if row["source_revalidation_queries"] or row["bulk_rows_loaded"] != sum(value is not None for value in oracle.values()):
            raise ValueError(f"Bulk exact memo was incomplete at {path}")
    saved = json.loads((path / "resource-snapshots.json").read_text())
    if delta(saved["preparation"], saved["after_service"]) != row["resources"]:
        raise ValueError(f"Resource delta differs from saved snapshots at {path}")
    row.update(
        distinct_certified=len(routes["certified"]), distinct_revalidated=len(routes["source"]) if arm != "bulk" else 0,
        repeated_certified=row["certified"] - len(routes["certified"]),
        distinct_bulk_served=len(routes["source"]) if arm == "bulk" else 0,
    )
    return row


def known_median(values):
    present = [value for value in values if value is not None]
    return median(present) if present else None


def summarize(rows):
    totals = {
        key: sum(row[key] for row in rows) for key in (
            "offered", "completed", "on_time", "wrong", "certified", "distinct_certified",
            "repeated_certified", "expired", "heap_index_block_requests", "verified_target_reads",
            "source_page_blocks", "source_page_queries", "distinct_revalidated", "decoded_request_bytes",
            "distinct_bulk_served", "bulk_rows_loaded",
        )
    }
    timings = {
        key: known_median(row[key] for row in rows) for key in (
            "write_ack_s", "ready_s", "prep_s", "publish_s", "page_read_s", "exact_read_s",
            "geode_query_s", "fill_s", "geode_fill_s", "resource_probe_before_s", "resource_probe_after_s",
            "last_answer_s",
        )
    }
    return {
        **totals, "median_s": timings, "routes": dict(Counter(row["route"] for row in rows)),
        "bulk_plan_nodes": dict(Counter(row["bulk_plan_node"] for row in rows if "bulk_plan_node" in row)),
        "complete_cpu_samples": sum(row["resources"]["cpu_total_ns"] is not None for row in rows),
        "median_resource": {
            key: known_median(row["resources"][key] for row in rows)
            for key in ("cpu_total_ns", "disk_read_total_bytes", "disk_write_total_bytes")
        },
        "median_component_cpu_ns": {
            component: known_median(row["resources"]["groups"][component]["cpu_ns"] for row in rows)
            for component in ("controller", "reaped_controller_children", "geode", "postgres")
        },
        "transport": {
            pipe: {
                "complete_samples": sum(row["resources"]["transport"][pipe] is not None for row in rows),
                **{
                    name: known_median(
                        row["resources"]["transport"][pipe][name]
                        for row in rows if row["resources"]["transport"][pipe] is not None
                    ) for name in ("tx_bytes", "rx_bytes")
                },
            } for pipe in ("sql_tcp", "geode_stdio")
        },
        "resources_block": [row["resources"] for row in rows],
    }


def compare(physical, control, *, smoke):
    pairs = list(zip(physical, control, strict=True))
    on_time = [100 * (p["on_time"] / p["offered"] - c["on_time"] / c["offered"]) for p, c in pairs]
    buffers = [p["heap_index_block_requests"] - c["heap_index_block_requests"] for p, c in pairs]
    cpu = [
        100 * (p["resources"]["cpu_total_ns"] / c["resources"]["cpu_total_ns"] - 1)
        if p["resources"]["cpu_total_ns"] is not None and c["resources"]["cpu_total_ns"] else None
        for p, c in pairs
    ]
    cpu_complete = None not in cpu
    on_time_95 = None if smoke else interval(on_time)
    cpu_95 = interval(cpu) if cpu_complete and not smoke else None
    return {
        "paired_on_time_pp": on_time, "mean_on_time_pp": mean(on_time),
        "on_time_95_pp": on_time_95,
        "paired_target_buffers": buffers, "mean_target_buffers": mean(buffers),
        "target_buffer_95": None if smoke else interval(buffers),
        "paired_cpu_percent": cpu, "mean_cpu_percent": mean(cpu) if cpu_complete else None,
        "cpu_percent_95": cpu_95,
        "pass_cpu_and_ontime": bool(cpu_95 and on_time_95[0] >= -MAX_ON_TIME_LOSS_PP and cpu_95[1] < 0),
    }


def analyze(run, protocol, layouts, profiles, orders, *, smoke):
    cells = {}
    for layout in layouts:
        for profile in profiles:
            groups = {
                arm: [audit_episode(run / f"{layout.name}-{profile}-{block}-{arm}", protocol, layout, arm, profile, block)
                      for block in range(BLOCK_START, BLOCK_START + len(orders))]
                for arm in ARMS
            }
            rows = [row for group in groups.values() for row in group]
            valid = all(
                row["durable_unrelated_write"] and exact_cut(row["promotion"])
                and row["promotion"]["ancestor_end"] >= row["fault"]["required_items_cut"]
                and row["relation_preserved"] for row in rows
            )
            contrasts = {arm: compare(groups["physical"], groups[arm], smoke=smoke) for arm in ("page", "bulk")}
            correct = not any(row["wrong"] for row in rows)
            cells[f"{layout.name}/{profile}"] = {
                "groups": {arm: summarize(group) for arm, group in groups.items()},
                "valid": valid, "correct": correct, "contrasts": contrasts,
                "pass_local_cpu_gate": valid and correct and all(value["pass_cpu_and_ontime"] for value in contrasts.values()),
            }
    return {"smoke": smoke, "cells": cells}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group()
    options.add_argument("--smoke", action="store_true", help="Run one uncounted wide/full stable block")
    options.add_argument("--audit", type=Path, help="Rescore retained evidence offline")
    args = parser.parse_args()
    if args.audit:
        run = args.audit
        recorded = json.loads((run / "protocol.json").read_text())
        layouts = tuple(layout for layout in LAYOUTS if layout.name in recorded["layouts"])
        print(json.dumps(analyze(run, Protocol(**recorded["parameters"]), layouts,
                                 recorded["profiles"], recorded["orders"], smoke=recorded["smoke"]),
                         indent=2, sort_keys=True))
        return

    protocol = Protocol()
    run = new_run("three-way-smoke" if args.smoke else "three-way-recovery")
    print(f"Evidence directory: {run}", flush=True)
    reader = build_reader(PG_BIN)
    protocol_file = PROJECT / "THREE_WAY_PROTOCOL.md"
    layouts = LAYOUTS[:1] if args.smoke else LAYOUTS
    profiles = PROFILES[:1] if args.smoke else PROFILES
    orders = ORDERS[:1] if args.smoke else ORDERS
    sources = (*sorted((PROJECT / "src").glob("*.py")), PROJECT / "geode/GeodePilot.java",
               PROJECT / "wal_reader/read_tail.c", protocol_file)
    write_json(run / "protocol.json", {
        "parameters": asdict(protocol), "layouts": [layout.name for layout in layouts],
        "profiles": profiles, "orders": orders, "block_start": BLOCK_START, "fault_seed": FAULT_SEED,
        "bootstrap_seed": BOOTSTRAP_SEED, "bootstrap_draws": BOOTSTRAP_DRAWS,
        "max_on_time_loss_pp": MAX_ON_TIME_LOSS_PP, "smoke": args.smoke,
        "platform": platform.platform(), "stock_wal_level": "replica",
        "file_sha256": {str(path.relative_to(PROJECT)): sha256(path.read_bytes()).hexdigest() for path in sources},
        "reader_sha256": sha256(reader.read_bytes()).hexdigest(),
    })
    (run / protocol_file.name).write_bytes(protocol_file.read_bytes())
    rows = []
    for layout in layouts:
        with MeasuredGeodeCluster(GEODE_HOME, run / "runtime" / layout.name) as geode:
            for index, order in enumerate(orders):
                block = BLOCK_START + index
                for profile in profiles if index % 2 == 0 else profiles[::-1]:
                    for arm in order:
                        path = run / f"{layout.name}-{profile}-{block}-{arm}"
                        rows.append(trial(path, geode, reader, protocol, layout, arm, profile, block, len(rows) + 1))
                        write_json(run / "episodes.json", rows)
    write_json(run / "decision.json", analyze(run, protocol, layouts, profiles, orders, smoke=args.smoke))


if __name__ == "__main__":
    main()
