"""Run closed-summary, full WAL and bulk SQL recovery against the same protocol."""

import argparse
from dataclasses import asdict
import gzip
from hashlib import sha256
from itertools import permutations
import json
import random
import statistics
import subprocess
import time
from uuid import uuid4

from geode_lab import GeodeCluster
from pg_lab import PostgresLab, lsn_text, scalar
from pilot import relation_identity
from scale_controls import RecoveryReads
from scale_fixture import assemble_winner_proof, crash_streaming_primary, seed_items, stage_summaries
from scale_pilot import WORKLOADS, Protocol, Service, _record_observations, make_trace, serve
from scale_wal import build_reader
from study import GEODE_HOME, PG_BIN, PROJECT, current_projection, new_run, write_json


ARMS = ("summary", "wal-only", "bulk")
BULK_SQL = "SELECT id, value FROM items ORDER BY id"
STAGING_LIMIT_S = 12.0


def wait_for_summary(standby, timeline, floor):
    started = time.perf_counter()
    while True:
        ready = scalar(standby, """
            SELECT EXISTS (
                SELECT FROM pg_available_wal_summaries()
                 WHERE tli = %s AND start_lsn <= %s::pg_lsn
                   AND end_lsn > %s::pg_lsn AND end_lsn <= pg_last_wal_replay_lsn()
            )
        """, (timeline, lsn_text(floor), lsn_text(floor)))
        elapsed = time.perf_counter() - started
        if ready or elapsed >= STAGING_LIMIT_S:
            return {"closed_ready": ready, "closed_wait_s": elapsed}
        time.sleep(0.05)


def episode(geode, reader, p, *, run, arm, workload, block, seed, epoch):
    run.mkdir()
    origin = str(uuid4())
    offers = make_trace(p, workload, seed)
    capture = error = None
    bulk_rows = 0
    with PostgresLab(PG_BIN, run / "runtime") as lab:
        receipts, floor, relation, fill = seed_items(lab, p.resident_keys, origin)
        keys = list(receipts)
        now = time.perf_counter()
        for offset in range(0, len(keys), 1024):
            if not geode.put({key: receipts[key] for key in keys[offset:offset + 1024]}):
                raise RuntimeError("Could not load the paired resident set")
        fill["geode_s"] = time.perf_counter() - now
        with lab.connect("standby") as standby:
            readiness = wait_for_summary(standby, lab.origin_tli, floor)
            anchor, raw_summaries, prefix, staging = stage_summaries(
                standby, arm=arm, relation=relation, timeline=lab.origin_tli, floor=floor,
            )
        started, promotion, fault = crash_streaming_primary(lab, seed)

        with lab.connect("standby") as winner:
            winner_relation = relation_identity(winner)
            system_identifier = int(scalar(winner, "SELECT system_identifier FROM pg_control_system()"))
            binding = {
                "epoch": epoch, "origin": origin, "relation": winner_relation,
                "floor": floor, "replay_end": promotion["ancestor_end"],
                "complete": False, "changed": {},
            }
            reads = RecoveryReads(winner, binding)
            proof = binding
            prep_started = time.perf_counter()
            if arm == "bulk":
                projected = winner.execute(BULK_SQL).fetchall()
                bulk_rows = len(projected)
                reads.row_values.update(dict.fromkeys(keys))
                reads.row_values.update((str(key), value) for key, value in projected)
            else:
                try:
                    proof, capture = assemble_winner_proof(
                        reader=reader, survivor=lab.standby_dir, prefix=prefix, origin=origin,
                        relation=relation, floor=floor, promotion=promotion, binding=binding,
                        system_identifier=system_identifier,
                    )
                except (ValueError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
                    error = f"{type(exc).__name__}: {exc}"
            prep_s = time.perf_counter() - prep_started
            publishing = time.perf_counter()
            if arm != "bulk":
                geode.install(proof)
            publish_s = time.perf_counter() - publishing if arm != "bulk" else 0
            ready_s = time.perf_counter() - started

            winner.execute("SET synchronous_commit = on")
            winner.execute("INSERT INTO write_probe VALUES ('recovery request')")
            write_ack_s = time.perf_counter() - started
            service = Service(geode, reads, "bulk" if arm == "bulk" else "summary", proof)
            observations = serve(offers, service, p, started)
            counts = reads.measure()
            if arm == "bulk" and counts["source_revalidation_queries"]:
                raise RuntimeError("The bulk control had an incomplete memo")
            unique = list(dict.fromkeys(offer.key for offer in offers))
            oracle = current_projection(winner, unique)
            write_ok = scalar(winner, "SELECT count(*) = 1 FROM write_probe")
            plan = (
                winner.execute("EXPLAIN (FORMAT JSON, COSTS OFF) " + BULK_SQL).fetchone()[0]
                if arm == "bulk" else None
            )
            row = {
                "arm": arm, "workload": workload, "block": block, "seed": seed, "origin": origin,
                "resident_keys": len(receipts), "resident_pages": p.resident_keys, "offered": len(offers),
                "anchor": anchor, "floor": floor, "promotion": promotion, "fault": fault,
                "winner_relation": winner_relation, "system_identifier": system_identifier,
                "fill": fill, "staging": {**staging, **readiness},
                "tail_prepare_s": prep_s if arm != "bulk" else None,
                "tail_lsn_bytes": None if capture is None else capture["end"] - capture["floor"],
                "tail_file_bytes": None if capture is None else capture["read_bytes"],
                "bulk_reconstruction_s": prep_s if arm == "bulk" else None,
                "bulk_rows": bulk_rows, "bulk_queries": int(arm == "bulk"),
                "publish_s": publish_s, "ready_s": ready_s, "write_ack_s": write_ack_s,
                "durable_unrelated_write": write_ok, "proof_complete": proof["complete"],
                "proof_error": error, "relation_preserved": winner_relation == relation,
                "region_queries": service.region_queries, "geode_query_s": service.geode_s,
                "application_source_query_s": service.source_s, "refusals": service.refusals,
                **counts,
            }
        if arm != "bulk":
            write_json(run / "staged-summaries.json", raw_summaries)
            write_json(run / "exact-tail.json", capture)
        with gzip.open(run / "receipts.json.gz", "wt", encoding="utf-8") as stream:
            json.dump(receipts, stream, sort_keys=True)
        write_json(run / "published-proof.json", proof)
        write_json(run / "oracle.json", oracle)
        write_json(run / "sample-source-plan.json", plan)
        row.update(_record_observations(run / "offers.csv", observations, oracle, p.deadline_s))
        write_json(run / "metrics.json", row)
    print(f"{run.name} requests={row['heap_index_block_requests']} "
          f"on_time={row['on_time']}/{len(offers)} prep={1000 * prep_s:.1f}ms "
          f"closed={readiness['closed_wait_s']:.3f}s proof={proof['complete']} wrong={row['wrong']}",
          flush=True)
    return row


def score(rows, p):
    index = {(row["workload"], row["block"], row["arm"]): row for row in rows}
    invalid = []
    for row in rows:
        cut = row["promotion"]["ancestor_end"]
        common_failure = (
            row["wrong"] or not row["durable_unrelated_write"] or not row["relation_preserved"]
            or not row["staging"]["closed_ready"]
            or cut <= row["anchor"] or cut < row["fault"]["required_items_cut"]
            or row["fault"]["writer"]["disconnect_s"] < 0
        )
        no_evidence = row["arm"] != "bulk" and (
            not row["proof_complete"] or not row["tail_file_bytes"]
            or bool(row["staging"]["selected"]) != (row["arm"] == "summary")
            or row["arm"] == "wal-only" and row["tail_lsn_bytes"] != cut - row["floor"]
        )
        if common_failure or no_evidence:
            invalid.append([row["workload"], row["block"], row["arm"]])

    comparisons = {}
    for workload in WORKLOADS:
        blocks = sorted({row["block"] for row in rows if row["workload"] == workload})
        if not blocks:
            continue
        summary = [index[workload, i, "summary"] for i in blocks]
        full = [index[workload, i, "wal-only"] for i in blocks]
        bulk = [index[workload, i, "bulk"] for i in blocks]
        a = [row["heap_index_block_requests"] for row in summary]
        b = [row["heap_index_block_requests"] for row in bulk]
        gaps = [(left["on_time"] - right["on_time"]) / left["offered"] for left, right in zip(summary, bulk)]
        rng = random.Random(18_471)
        boot = []
        for _ in range(10_000):
            pick = rng.choices(range(len(blocks)), k=len(blocks))
            denominator = sum(b[i] for i in pick)
            if denominator:
                boot.append(1 - sum(a[i] for i in pick) / denominator)
        boot.sort()
        comparisons[workload] = {
            "summary_requests": a, "bulk_requests": b,
            "work_wins": sum(x < y for x, y in zip(a, b)),
            "aggregate_work_reduction": 1 - sum(a) / sum(b) if sum(b) else None,
            "mean_ontime_difference": statistics.mean(gaps), "paired_ontime_difference": gaps,
            "bootstrap_95_work_reduction": [boot[249], boot[9749]] if len(boot) == 10_000 else None,
            "summary_file_bytes": [r["tail_file_bytes"] for r in summary],
            "full_scan_file_bytes": [r["tail_file_bytes"] for r in full],
            "summary_prepare_s": [r["tail_prepare_s"] for r in summary],
            "full_scan_prepare_s": [r["tail_prepare_s"] for r in full],
        }
    broad = comparisons["broad"]
    passed = (
        len(rows) == len(ARMS) * len(WORKLOADS) * p.repeats and not invalid
        and broad["aggregate_work_reduction"] is not None
        and broad["aggregate_work_reduction"] >= p.min_work_reduction
        and broad["bootstrap_95_work_reduction"] is not None
        and broad["bootstrap_95_work_reduction"][0] > p.min_bootstrap_endpoint
        and broad["work_wins"] >= p.min_winning_blocks
        and broad["mean_ontime_difference"] >= -p.max_ontime_loss
    )
    return {"comparisons": comparisons, "invalid": invalid, "threshold_pass": passed}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    reader = build_reader(PG_BIN)
    p = Protocol()
    run = new_run("scale-challenge-smoke" if args.smoke else "scale-challenge")
    print(f"Evidence directory: {run}", flush=True)
    document = PROJECT / "SCALE_CHALLENGE.md"
    (run / document.name).write_bytes(document.read_bytes())
    sources = (
        "src/scale_challenge.py", "src/scale_pilot.py", "src/scale_fixture.py", "src/scale_wal.py",
        "src/scale_controls.py", "src/evidence.py", "src/pg_lab.py", "src/study.py",
        "src/geode_lab.py", "src/pilot.py", "wal_reader/read_tail.c", "geode/GeodePilot.java",
        document.name, "SCALE_PROTOCOL.md",
    )
    orders = list(permutations(ARMS))
    write_json(run / "protocol.json", {
        "settings": asdict(p), "smoke": args.smoke, "arm_orders": orders,
        "bulk_sql": BULK_SQL, "staging_limit_s": STAGING_LIMIT_S,
        "versions": {"postgres": "18.7", "geode": "2.0.3"},
        "sha256": {name: sha256((PROJECT / name).read_bytes()).hexdigest() for name in sources},
        "reader_sha256": sha256(reader.read_bytes()).hexdigest(),
    })
    rows = []
    with GeodeCluster(GEODE_HOME, run / "runtime") as geode:
        for workload in WORKLOADS[:1] if args.smoke else WORKLOADS:
            for block, order in enumerate(orders[:1] if args.smoke else orders, 1):
                oracles = []
                for arm in order:
                    path = run / f"{workload}-{block}-{arm}"
                    rows.append(episode(
                        geode, reader, p, run=path, arm=arm, workload=workload,
                        block=block, seed=949_100 + block, epoch=len(rows) + 1,
                    ))
                    oracles.append((path / "oracle.json").read_bytes())
                    write_json(run / "episodes.json", rows)
                if len(set(oracles)) != 1:
                    raise RuntimeError(f"The paired target-table oracles differ in {workload}-{block}")
    write_json(run / "decision.json", score(rows, p))


if __name__ == "__main__":
    main()
