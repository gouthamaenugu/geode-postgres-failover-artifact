"""Measure fixed-cut Geode recovery after an abrupt streaming primary failure."""

import argparse
import csv
import gzip
from dataclasses import asdict, dataclass
import hashlib
from itertools import permutations
import json
from pathlib import Path
import random
import statistics
import subprocess
import time
from uuid import uuid4

from geode_lab import GeodeCluster
from pg_lab import PostgresLab, scalar
from pilot import Offer, relation_identity
from scale_controls import RecoveryReads
from scale_fixture import assemble_winner_proof, crash_streaming_primary, seed_items, stage_summaries
from study import GEODE_HOME, PG_BIN, PROJECT, current_projection, new_run, write_json


ARMS = ("summary", "page", "row")
WORKLOADS = ("broad", "locality")


@dataclass(frozen=True)
class Protocol:
    resident_keys: int = 12_288
    offers_per_second: int = 5_000
    duration_s: float = 2.0
    deadline_s: float = 0.075
    batch_hold_s: float = 0.004
    batch_size: int = 64
    locality_keys: int = 128
    locality_fraction: float = 0.90
    repeats: int = 6
    min_work_reduction: float = 0.20
    min_bootstrap_endpoint: float = 0.10
    min_winning_blocks: int = 5
    max_ontime_loss: float = 0.02


def make_trace(p: Protocol, workload: str, seed: int) -> list[Offer]:
    rng = random.Random(seed)
    keys = [str(key) for key in range(1, p.resident_keys + 1)]
    rng.shuffle(keys)
    broad = iter(keys)
    count = round(p.duration_s * p.offers_per_second)
    if workload == "broad":
        picks = [next(broad) for _ in range(count)]
    else:
        hot = [str(key) for key in range(1, p.locality_keys + 1)]
        picks = [
            rng.choice(hot) if rng.random() < p.locality_fraction else next(broad)
            for _ in range(count)
        ]
    return [Offer(key, index / p.offers_per_second) for index, key in enumerate(picks)]


class Service:
    def __init__(self, geode, reads, arm, proof):
        self.geode = geode
        self.reads = reads
        self.arm = arm
        self.proof = proof
        self.memo: dict[str, tuple[str | None, str]] = {}
        self.region_queries = 0
        self.geode_s = 0.0
        self.source_s = 0.0
        self.refusals: dict[str, int] = {}

    def resolve(self, keys: list[str]):
        missing = [key for key in keys if key not in self.memo]
        modes = {"page": "raw", "summary": "certify", "geode-rebuild": "rebuilt"}
        mode = modes.get(self.arm)
        if missing and mode is not None and (mode == "raw" or self.proof["complete"]):
            start = time.perf_counter()
            result = self.geode.query(missing, self.proof["epoch"], mode=mode)
            self.geode_s += time.perf_counter() - start
            self.region_queries += 1
            counts = self.refusals
            if self.arm == "page":
                raw = {
                    key: decision["receipt"]
                    for key, decision in result.items() if "receipt" in decision
                }
                start = time.perf_counter()
                certified = self.reads.read_pages(raw)
                self.source_s += time.perf_counter() - start
            else:
                certified = {
                    key: decision["value"]
                    for key, decision in result.items() if decision["certified"]
                }
            for key in missing:
                if key in certified:
                    route = "rebuilt" if mode == "rebuilt" else "certified"
                    self.memo[key] = (certified[key], route)
                elif mode == "rebuilt":
                    raise RuntimeError(f"Published rebuild did not serve {key}: {result[key]['reason']}")
                else:
                    reason = result[key]["reason"] if self.arm == "summary" else "page-rejected"
                    counts[reason] = counts.get(reason, 0) + 1
            missing = [key for key in missing if key not in self.memo]
        if missing:
            start = time.perf_counter()
            values = self.reads.read_rows(missing)
            self.source_s += time.perf_counter() - start
            self.memo.update((key, (value, "source")) for key, value in values.items())
        return {key: self.memo[key] for key in keys}


def serve(offers: list[Offer], service: Service, p: Protocol, started: float):
    observations = []
    index = 0
    while index < len(offers):
        now = time.perf_counter() - started
        offer = offers[index]
        if now > offer.offset_s + p.deadline_s:
            observations.append((offer.key, offer.offset_s, None, None, "expired"))
            index += 1
            continue
        release = offer.offset_s + p.batch_hold_s
        if now < release:
            time.sleep(release - now)
            continue
        batch = []
        while index < len(offers) and len(batch) < p.batch_size:
            offer = offers[index]
            if now < offer.offset_s:
                break
            batch.append(offer)
            index += 1
        values = service.resolve(list(dict.fromkeys(offer.key for offer in batch)))
        done = time.perf_counter() - started
        observations.extend(
            (offer.key, offer.offset_s, done, *values[offer.key]) for offer in batch
        )
    return observations


def _record_observations(path: Path, observations, oracle, deadline_s: float) -> dict:
    counts = {"completed": 0, "wrong": 0, "on_time": 0, "certified": 0, "expired": 0}
    with path.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["key", "arrived_s", "finished_s", "value_json", "path"])
        for key, arrival, finished, value, route in observations:
            writer.writerow([key, arrival, finished,
                             "" if finished is None else json.dumps(value), route])
            if finished is None:
                counts["expired"] += 1
                continue
            correct = oracle[key] == value
            counts["completed"] += 1
            counts["wrong"] += not correct
            counts["on_time"] += correct and finished <= arrival + deadline_s
            counts["certified"] += route == "certified"
    return counts


def measure_episode(geode, reader: Path, p: Protocol, *, run: Path, arm: str,
                    workload: str, block: int, seed: int, epoch: int) -> dict:
    run.mkdir()
    offers = make_trace(p, workload, seed)
    origin = str(uuid4())
    with PostgresLab(PG_BIN, run / "runtime") as lab:
        receipts, floor, relation, fill = seed_items(lab, p.resident_keys, origin)
        cache_fill = time.perf_counter()
        for index in range(1, p.resident_keys + 1, 1_024):
            end = min(index + 1_024, p.resident_keys + 1)
            if not geode.put({str(key): receipts[str(key)] for key in range(index, end)}):
                raise RuntimeError("Could not load the paired resident set")
        fill["geode_s"] = time.perf_counter() - cache_fill
        with lab.connect("standby") as standby:
            anchor, raw_summaries, prefix, staging = stage_summaries(
                standby, arm=arm, relation=relation, timeline=lab.origin_tli, floor=floor,
            )

        started, promotion, fault = crash_streaming_primary(lab, seed)
        capture = None
        error = None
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
            prep = time.perf_counter()
            if arm == "summary":
                try:
                    proof, capture = assemble_winner_proof(
                        reader=reader, survivor=lab.standby_dir, prefix=prefix, origin=origin,
                        relation=relation, floor=floor, promotion=promotion, binding=binding,
                        system_identifier=system_identifier,
                    )
                except (ValueError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
                    error = f"{type(exc).__name__}: {exc}"
            tail_s = time.perf_counter() - prep

            publication = time.perf_counter()
            if arm != "row":
                geode.install(proof)
            publish_s = time.perf_counter() - publication if arm != "row" else 0
            ready_s = time.perf_counter() - started
            winner.execute("SET synchronous_commit = on")
            winner.execute("INSERT INTO write_probe VALUES ('recovery request')")
            write_ack_s = time.perf_counter() - started

            service = Service(geode, reads, arm, proof)
            observations = serve(offers, service, p, started)
            counts = reads.measure()
            # The source work counter excludes this oracle, including its
            # scan of keys that expired before reaching the server.
            unique = list(dict.fromkeys(offer.key for offer in offers))
            oracle = current_projection(winner, unique)
            write_ok = scalar(winner, "SELECT count(*) = 1 FROM write_probe")
            plan = winner.execute(
                "EXPLAIN (FORMAT JSON, COSTS OFF) SELECT id, value FROM items WHERE id = ANY(%s)",
                ([int(key) for key in unique[:p.batch_size]],),
            ).fetchone()[0]
            metrics = {
                "arm": arm, "workload": workload, "block": block, "seed": seed, "origin": origin,
                "resident_keys": len(receipts), "resident_pages": p.resident_keys, "offered": len(offers),
                "anchor": anchor, "floor": floor, "promotion": promotion, "fault": fault,
                "winner_relation": winner_relation, "system_identifier": system_identifier,
                "fill": fill, "staging": staging,
                "tail_prepare_s": tail_s, "tail_lsn_bytes": (
                    None if capture is None else capture["end"] - capture["floor"]
                ),
                "tail_file_bytes": None if capture is None else capture.get("read_bytes"),
                "publish_s": publish_s, "ready_s": ready_s, "write_ack_s": write_ack_s,
                "durable_unrelated_write": write_ok, "proof_complete": proof["complete"],
                "proof_error": error, "relation_preserved": winner_relation == relation,
                "region_queries": service.region_queries, "geode_query_s": service.geode_s,
                "application_source_query_s": service.source_s, "refusals": service.refusals,
                **counts,
            }
        if arm == "summary":
            write_json(run / "staged-summaries.json", raw_summaries)
            write_json(run / "exact-tail.json", capture)
        with gzip.open(run / "receipts.json.gz", "wt", encoding="utf-8") as stream:
            json.dump(receipts, stream, sort_keys=True)
        write_json(run / "published-proof.json", proof)
        write_json(run / "oracle.json", oracle)
        write_json(run / "sample-source-plan.json", plan)
        metrics.update(_record_observations(run / "offers.csv", observations, oracle, p.deadline_s))
        write_json(run / "metrics.json", metrics)
    print(f"{run.name} requests={metrics['heap_index_block_requests']} "
          f"on_time={metrics['on_time']}/{len(offers)} "
          f"proof={metrics['proof_complete']} wrong={metrics['wrong']} "
          f"ready={1000 * metrics['ready_s']:.1f}ms", flush=True)
    return metrics


def assess(episodes, p: Protocol) -> dict:
    index = {(row["workload"], row["block"], row["arm"]): row for row in episodes}
    comparisons = {}
    invalid = []
    for row in episodes:
        cut = row["promotion"]["ancestor_end"]
        if (row["wrong"] or not row["durable_unrelated_write"] or not row["relation_preserved"]
                or cut <= row["anchor"] or cut < row["fault"]["required_items_cut"]
                or row["fault"]["writer"]["disconnect_s"] < 0
                or row["arm"] == "summary" and (
                    not row["proof_complete"] or not row["staging"]["selected"]
                    or not row["tail_lsn_bytes"]
                )):
            invalid.append([row["workload"], row["block"], row["arm"]])
    for workload in WORKLOADS:
        blocks = sorted({row["block"] for row in episodes if row["workload"] == workload})
        if not blocks:
            continue
        comparisons[workload] = {}
        for arm in ("page", "row"):
            pairs = [(index[workload, i, "summary"], index[workload, i, arm]) for i in blocks]
            candidate = [a["heap_index_block_requests"] for a, _ in pairs]
            control = [b["heap_index_block_requests"] for _, b in pairs]
            ontime = [(a["on_time"] - b["on_time"]) / a["offered"] for a, b in pairs]
            rng = random.Random(18471)
            simulations = []
            for _ in range(10_000):
                sample = rng.choices(range(len(blocks)), k=len(blocks))
                denominator = sum(control[i] for i in sample)
                if denominator:
                    simulations.append(1 - sum(candidate[i] for i in sample) / denominator)
            simulations.sort()
            comparison = {
                "summary_requests": candidate, "control_requests": control,
                "aggregate_work_reduction": 1 - sum(candidate) / sum(control) if sum(control) else None,
                "work_wins": sum(a < b for a, b in zip(candidate, control)),
                "bootstrap_95_work_reduction": (
                    [simulations[index] for index in (249, 9749)] if len(simulations) == 10_000 else None
                ),
                "paired_ontime_difference": ontime,
                "mean_ontime_difference": statistics.mean(ontime),
            }
            comparisons[workload][arm] = comparison
    broad = comparisons.get("broad", {})
    passes = (
        len(episodes) == len(WORKLOADS) * len(ARMS) * p.repeats and not invalid
        and all(
            item["aggregate_work_reduction"] is not None
            and item["aggregate_work_reduction"] >= p.min_work_reduction
            and item["bootstrap_95_work_reduction"] is not None
            and item["bootstrap_95_work_reduction"][0] > p.min_bootstrap_endpoint
            and item["work_wins"] >= p.min_winning_blocks
            and item["mean_ontime_difference"] >= -p.max_ontime_loss
            for item in broad.values()
        )
    )
    return {"comparisons": comparisons, "invalid": invalid, "threshold_pass": passes}


def main() -> None:
    from scale_wal import build_reader

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true", help="One uncounted broad block")
    args = parser.parse_args()
    reader = build_reader(PG_BIN)
    run = new_run("scale-smoke" if args.smoke else "scale")
    print(f"Evidence directory: {run}", flush=True)
    p = Protocol()
    protocol_path = PROJECT / "SCALE_PROTOCOL.md"
    (run / protocol_path.name).write_bytes(protocol_path.read_bytes())
    sources = (
        "src/scale_pilot.py", "src/scale_fixture.py", "src/scale_controls.py",
        "src/scale_wal.py", "src/evidence.py", "geode/GeodePilot.java",
        "src/pg_lab.py", "src/study.py", "src/geode_lab.py", "src/pilot.py", "wal_reader/read_tail.c",
    )
    write_json(run / "protocol.json", {
        "settings": asdict(p), "smoke": args.smoke, "arm_orders": list(permutations(ARMS)),
        "versions": {"postgres": "18.7", "geode": "2.0.3"},
        "sha256": {name: hashlib.sha256((PROJECT / name).read_bytes()).hexdigest()
                   for name in (*sources, protocol_path.name)},
        "reader_sha256": hashlib.sha256(reader.read_bytes()).hexdigest(),
    })
    rows = []
    with GeodeCluster(GEODE_HOME, run / "runtime") as geode:
        for workload in WORKLOADS[:1] if args.smoke else WORKLOADS:
            for block, order in enumerate(permutations(ARMS), 1):
                if block > (1 if args.smoke else p.repeats):
                    break
                seed = 949_100 + block
                paths = []
                for arm in order:
                    episode = run / f"{workload}-{block}-{arm}"
                    # Flush each completed episode even if the next one fails.
                    rows.append(measure_episode(
                        geode, reader, p, run=episode, arm=arm, workload=workload,
                        block=block, seed=seed, epoch=len(rows) + 1,
                    ))
                    paths.append(episode)
                    write_json(run / "episodes.json", rows)
                if len({(path / "oracle.json").read_bytes() for path in paths}) != 1:
                    raise RuntimeError(f"The paired target-table oracles differ in {workload}-{block}")
    write_json(run / "decision.json", assess(rows, p))


if __name__ == "__main__":
    main()
