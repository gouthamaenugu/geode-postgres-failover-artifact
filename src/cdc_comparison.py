"""Measure projected-value standby CDC and the physical certificate after promotion."""

import argparse
from dataclasses import asdict
import gzip
from hashlib import sha256
from itertools import permutations
import json
import platform
import random
from statistics import mean, median
import struct
import subprocess
import time
from uuid import uuid4

import psycopg

from cdc_projection import read_projection_changes, setup_projection
from evidence import receipt_on_cut
from geode_lab import GeodeCluster
from pg_lab import PostgresLab, lsn_int, scalar
from pilot import relation_identity
from pressure_trace import offered
from scale_challenge import BULK_SQL, wait_for_summary
from scale_controls import RecoveryReads
from scale_fixture import assemble_winner_proof, crash_streaming_primary, seed_items, stage_summaries
from scale_pilot import Protocol, Service, _record_observations, serve
from scale_wal import build_reader
from study import GEODE_HOME, PG_BIN, PROJECT, current_projection, new_run, write_json


ARMS = ("physical", "logical", "bulk")
PROFILES = ("stable", "shift")
ORDERS = tuple(permutations(ARMS))
BOOTSTRAP_SEED = 429881


class LogicalLab(PostgresLab):
    def start_standby(self):
        super().start_standby()
        self.projection = setup_projection(self)


class ProjectedReads(Service):
    """Read a validated overlay and the unchanged Geode bootstrap in one epoch."""

    def __init__(self, geode, reads, proof, overlay):
        super().__init__(geode, reads, "logical", proof)
        self.overlay = overlay

    def resolve(self, keys):
        if self.overlay is None:
            return super().resolve(keys)
        for key in keys:
            if key in self.overlay and key not in self.memo:
                self.memo[key] = (self.overlay[key], "cdc")
        unresolved = [key for key in keys if key not in self.memo]
        if unresolved:
            started = time.perf_counter()
            answers = self.geode.query(unresolved, self.proof["epoch"], mode="raw")
            self.geode_s += time.perf_counter() - started
            self.region_queries += 1
            for key, answer in answers.items():
                receipt = answer.get("receipt")
                if receipt is not None and receipt_on_cut(receipt, self.proof):
                    self.memo[key] = (receipt["value"], "cdc")
        return super().resolve(keys)


def exact_cut(promotion):
    ends = (promotion["fork_lsn"], promotion["replay_end"], promotion["ancestor_end"])
    if ends[0] != ends[1] or ends[0] != ends[2]:
        raise RuntimeError(f"Promotion does not identify an exact cut: {ends}")
    return ends[0]


def episode(geode, reader, protocol, run, arm, profile, block, epoch):
    run.mkdir()
    origin = str(uuid4())
    offers = offered(protocol, profile, block)
    staged = logical_tail = physical_tail = overlay = error = None
    stage_s = 0.0
    with LogicalLab(PG_BIN, run / "runtime", wal_level="logical") as lab:
        receipts, floor, relation, fill = seed_items(lab, protocol.resident_keys, origin)
        keys = list(receipts)
        started = time.perf_counter()
        for offset in range(0, len(keys), 1024):
            if not geode.put({key: receipts[key] for key in keys[offset:offset + 1024]}):
                raise RuntimeError("Could not populate the common cached snapshot")
        fill["geode_s"] = time.perf_counter() - started
        with lab.connect("standby") as standby:
            readiness = wait_for_summary(standby, lab.origin_tli, floor)
            anchor, summaries, prefix, staging = stage_summaries(
                standby, arm="summary" if arm == "physical" else arm, relation=relation,
                timeline=lab.origin_tli, floor=floor,
            )
            if arm == "logical":
                begin = time.perf_counter()
                try:
                    frontier = lsn_int(scalar(standby, "SELECT pg_last_wal_replay_lsn()"))
                    staged = read_projection_changes(standby, lab.projection, floor, frontier)
                except (ValueError, RuntimeError, psycopg.Error, struct.error) as exc:
                    error = f"Logical staging failed: {exc}"
                stage_s = time.perf_counter() - begin
        started, promotion, fault = crash_streaming_primary(lab, 429800 + block)
        cut = exact_cut(promotion)
        with lab.connect("standby") as winner:
            winner_relation = relation_identity(winner)
            binding = {
                "epoch": epoch, "origin": origin, "relation": winner_relation, "floor": floor,
                "replay_end": cut, "complete": False, "changed": {},
            }
            if relation != winner_relation or cut < fault["required_items_cut"]:
                raise RuntimeError("Promoted source does not represent the common target state")
            reads = RecoveryReads(winner, binding)
            proof = binding
            setup_started = time.perf_counter()
            try:
                if arm == "physical":
                    sysid = int(scalar(winner, "SELECT system_identifier FROM pg_control_system()"))
                    proof, physical_tail = assemble_winner_proof(
                        reader=reader, survivor=lab.standby_dir, prefix=prefix, origin=origin,
                        relation=relation, floor=floor, promotion=promotion, binding=binding,
                        system_identifier=sysid,
                    )
                elif arm == "logical" and staged is not None:
                    frontier = staged["end"]
                    logical_tail = read_projection_changes(
                        winner, lab.projection, frontier, cut, promoted=True
                    )
                    if logical_tail["slot_start"] != frontier:
                        raise RuntimeError("Logical tail skipped or overlapped the checkpoint cursor")
                    overlay = staged["last_values"] | logical_tail["last_values"]
                elif arm == "bulk":
                    projected = winner.execute(BULK_SQL).fetchall()
                    reads.row_values.update(dict.fromkeys(keys))
                    reads.row_values.update((str(key), value) for key, value in projected)
            except (ValueError, OSError, RuntimeError, psycopg.Error, struct.error, subprocess.SubprocessError) as exc:
                error = f"{type(exc).__name__}: {exc}"
            prepare_s = time.perf_counter() - setup_started
            started_publishing = time.perf_counter()
            if arm != "bulk":
                geode.install(proof)
            publish_s = time.perf_counter() - started_publishing
            ready_s = time.perf_counter() - started
            winner.execute("SET synchronous_commit = on")
            winner.execute("INSERT INTO write_probe VALUES ('recovery request')")
            write_ack_s = time.perf_counter() - started
            service = (
                ProjectedReads(geode, reads, proof, overlay)
                if arm == "logical"
                else Service(geode, reads, "summary" if arm == "physical" else arm, proof)
            )
            observations = serve(offers, service, protocol, started)
            work = reads.measure()
            oracle = current_projection(winner, list(dict.fromkeys(offer.key for offer in offers)))
            complete_oracle = current_projection(winner, keys)
            write_ok = scalar(winner, "SELECT count(*) = 1 FROM write_probe")
        row = {
            "arm": arm, "profile": profile, "block": block,
            "promotion": promotion, "fault": fault, "offered": len(offers),
            "origin": origin, "setup_ns": lab.projection.setup_ns, "fill": fill,
            "staging": {**readiness, **staging}, "anchor": anchor,
            "logical_staging_s": stage_s,
            "logical_staged_bytes": staged["pgoutput_bytes"] if staged is not None else None,
            "logical_tail_bytes": logical_tail["pgoutput_bytes"] if logical_tail is not None else None,
            "physical_tail_bytes": physical_tail["read_bytes"] if physical_tail is not None else None,
            "overlay_keys": len(overlay) if overlay is not None else 0,
            "overlay_exact": overlay is not None and all(
                complete_oracle.get(key) == value for key, value in overlay.items()
            ),
            "logical_complete": overlay is not None, "physical_complete": proof["complete"],
            "error": error, "prepare_s": prepare_s, "ready_s": ready_s,
            "publish_s": publish_s, "write_ack_s": write_ack_s,
            "durable_unrelated_write": write_ok, "region_queries": service.region_queries,
            "geode_s": service.geode_s, "fallback_s": service.source_s, **work,
        }
        row.update(_record_observations(run / "offers.csv", observations, oracle, protocol.deadline_s))
        row["cdc_completions"] = sum(observation[-1] == "cdc" for observation in observations)
        with gzip.open(run / "receipts.json.gz", "wt", encoding="utf-8") as stream:
            json.dump(receipts, stream, sort_keys=True)
        write_json(run / "winner-projection.json", complete_oracle)
        write_json(run / "oracle.json", oracle)
        write_json(run / "physical.json", {"proof": proof, "summaries": summaries, "tail": physical_tail})
        write_json(run / "logical.json", {"checkpoint": staged, "tail": logical_tail, "overlay": overlay})
        write_json(run / "metrics.json", row)
    print(
        f"{run.name}: on-time {row['on_time']}/{row['offered']} wrong {row['wrong']} "
        f"ready {1000 * ready_s:.1f} ms buf {row['heap_index_block_requests']} error {error}",
        flush=True,
    )
    return row


def interval(values):
    rng = random.Random(BOOTSTRAP_SEED)
    resampled = sorted(mean(rng.choices(values, k=len(values))) for _ in range(10_000))
    return [resampled[249], resampled[9749]]


def score(rows, smoke):
    groups = {}
    valid = not smoke and len(rows) == 36
    for profile in PROFILES:
        by_arm = {
            arm: sorted(
                (row for row in rows if row["arm"] == arm and row["profile"] == profile),
                key=lambda row: row["block"],
            ) for arm in ARMS
        }
        if not by_arm["physical"]:
            continue
        physical, logical = by_arm["physical"], by_arm["logical"]
        gaps = [
            100 * (left["on_time"] / left["offered"] - right["on_time"] / right["offered"])
            for left, right in zip(physical, logical, strict=True)
        ]
        ci = interval(gaps)
        groups[profile] = {
            "physical_minus_logical_pp": mean(gaps), "paired_pp": gaps,
            "paired_95_pp": ci, "wins": sum(gap > 0 for gap in gaps),
            "directional_physical_edge": not smoke and ci[0] > 0 and sum(gap > 0 for gap in gaps) >= 5,
            "arms": {
                arm: {
                    **{key: sum(row[key] for row in episodes) for key in (
                        "offered", "on_time", "completed", "wrong", "heap_index_block_requests",
                        "cdc_completions", "certified", "source_revalidation_keys",
                    )},
                    **{f"median_{key}": median(row[key] for row in episodes) for key in (
                        "setup_ns", "prepare_s", "publish_s", "ready_s", "write_ack_s",
                        "logical_staging_s",
                    )},
                    **{f"median_{key}": median(row[key] for row in episodes if row[key] is not None)
                       for key in ("logical_staged_bytes", "logical_tail_bytes", "physical_tail_bytes")
                       if any(row[key] is not None for row in episodes)},
                } for arm, episodes in by_arm.items()
            },
        }
    adverse = [
        [r["profile"], r["block"], r["arm"]]
        for r in rows if (
            r["wrong"] or not r["staging"]["closed_ready"] or not r["durable_unrelated_write"]
            or r["arm"] == "physical" and not r["physical_complete"]
            or r["arm"] == "logical" and not (r["logical_complete"] and r["overlay_exact"])
        )
    ]
    return {"complete": valid and not adverse, "adverse": adverse, "profiles": groups}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    run = new_run("cdc-comparison-smoke" if args.smoke else "cdc-comparison")
    print(f"Evidence directory: {run}", flush=True)
    reader = build_reader(PG_BIN)
    protocol = Protocol()
    sources = (*sorted((PROJECT / "src").glob("*.py")), PROJECT / "geode/GeodePilot.java",
               PROJECT / "wal_reader/read_tail.c", PROJECT / "CDC_PROTOCOL.md")
    write_json(run / "protocol.json", {
        "protocol": asdict(protocol), "smoke": args.smoke, "orders": ORDERS,
        "profiles": PROFILES, "block_floor": 101, "platform": platform.platform(),
        "versions": {"postgresql": "18.7", "geode": "2.0.3"},
        "file_sha256": {str(path.relative_to(PROJECT)): sha256(path.read_bytes()).hexdigest()
                        for path in sources},
        "wal_reader_sha256": sha256(reader.read_bytes()).hexdigest(),
    })
    (run / "CDC_PROTOCOL.md").write_bytes((PROJECT / "CDC_PROTOCOL.md").read_bytes())
    rows = []
    with GeodeCluster(GEODE_HOME, run / "runtime") as geode:
        for profile in PROFILES[:1] if args.smoke else PROFILES:
            for block, order in enumerate(ORDERS[:1] if args.smoke else ORDERS, 101):
                paired = []
                for arm in order:
                    target = run / f"{profile}-{block}-{arm}"
                    rows.append(episode(geode, reader, protocol, target, arm, profile, block, len(rows) + 1))
                    paired.append((target / "winner-projection.json").read_bytes())
                    write_json(run / "episodes.json", rows)
                if len(set(paired)) != 1:
                    raise RuntimeError(f"Full SQL oracles differ in block {profile}-{block}")
    write_json(run / "decision.json", score(rows, args.smoke))


if __name__ == "__main__":
    main()
