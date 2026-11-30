"""Test immediate SQL service while a Geode WAL proof builds in the background."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import csv
from dataclasses import asdict
import gzip
from hashlib import sha256
import json
import math
import multiprocessing
import os
from pathlib import Path
import resource
import shutil
import signal
from statistics import mean
import time
from uuid import uuid4

import psycopg

from evidence import receipt_on_cut
from matched_serving import (
    ROWS, ObservedService, RecordedCluster, ScaleLab, backend_read_time,
    device_counters, device_delta, independent_projection, keys_for, load, put_batches,
    residency, scale_fixture,
)
from managed_history import managed_proof, observe_winner, stage_managed
from natural_recovery import exact_cut, expected_value
from pg_lab import scalar
from pilot import Offer, relation_identity
from pressure_trace import offered
from recovery_resource import _process, delta, snapshot
from scale_controls import RecoveryReads
from scale_fixture import crash_streaming_primary, stage_summaries
from scale_pilot import Protocol, _record_observations, serve
from scale_wal import build_reader
from study import GEODE_HOME, PG_BIN, PROJECT, new_run, write_json


ARMS = ("demand", "hybrid")
SMOKE_BLOCK = 601
FIRST_COUNTED_BLOCK = 602
PAIRS = 6
MIN_BASELINE_BYTES = 4 * 1024 ** 2
MAX_ON_TIME_LOSS_PP = 2
MIN_WINNER_SAVINGS = 0.30
MIN_HOST_SAVINGS = 0.20
DOC = PROJECT / "HYBRID_RECOVERY_PROTOCOL.md"


def child_cpu_ns():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return round((usage.ru_utime + usage.ru_stime) * 1_000_000_000)


def build_worker(channel):
    """Work in a separate interpreter so decoding cannot hold the serving GIL."""
    os.setsid()
    with channel:
        channel.send("ready")
        try:
            job = channel.recv()
        except EOFError:
            return
        before = child_cpu_ns()
        proof, route, attempts = managed_proof(**job)
        channel.send({"proof": proof, "route": route, "reader_cpu_ns": child_cpu_ns() - before})
        try:
            destination = channel.recv()
        except EOFError:
            return
        # The controller requests this only after it samples CPU and disk.
        write_json(destination, attempts)
        channel.send("archived")


@contextmanager
def proof_worker():
    context = multiprocessing.get_context("spawn")
    controller, peer = context.Pipe()
    process = context.Process(target=build_worker, args=(peer,))
    process.start()
    peer.close()
    try:
        if receive(controller) != "ready":
            raise RuntimeError("The background proof process did not initialize")
        yield process, controller
    finally:
        controller.close()
        process.join(3)
        if process.is_alive():
            process.terminate()
            process.join(3)
        if process.is_alive():
            process.kill()
            process.join()


def receive(channel):
    if not channel.poll(45):
        raise TimeoutError("The background proof process did not respond")
    return channel.recv()


def publish_when_ready(channel, job, geode, started):
    proof_started = time.perf_counter() - started
    try:
        channel.send(job)
        reply = receive(channel)
    except (EOFError, OSError, TimeoutError) as exc:
        reply = {"proof": job["binding"], "route": "demand-sql", "reader_cpu_ns": None,
                 "worker_error": f"{type(exc).__name__}: {exc}"}
    proof_ready = time.perf_counter() - started
    reply.update(proof_started_s=proof_started, proof_ready_s=proof_ready,
                 published_s=None, publication_error=None)
    if reply["proof"]["complete"]:
        try:
            geode.install(reply["proof"])
        except TimeoutError as exc:
            # Mutations run in order on the Java gateway. Acknowledging this
            # empty put drains the earlier install even if its reply was lost.
            geode.put({}, expected_epoch=reply["proof"]["epoch"])
            reply["publication_error"] = str(exc)
        except RuntimeError as exc:
            reply["publication_error"] = str(exc)
        else:
            reply["published_s"] = time.perf_counter() - started
    return reply


def stop_faulted_worker(worker):
    # The isolated group belongs to this test episode, including any decoder.
    try:
        os.killpg(worker.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    worker.join(5)
    if worker.is_alive():
        raise RuntimeError("A failed proof worker remains active")


class AuditedReads(RecoveryReads):
    def __init__(self, *args):
        super().__init__(*args)
        self.queries = []

    def read_rows(self, keys):
        pending = list(dict.fromkeys(key for key in keys if key not in self.row_values))
        values = super().read_rows(keys)
        if pending:
            self.queries.append(pending)
        return values


class HybridService(ObservedService):
    """Keep one answer memo and change the first-key route at a batch boundary."""

    def __init__(self, geode, reads, binding, future, started):
        super().__init__(geode, reads, "row", binding)
        self.started = started
        self.future = future
        self.activated_s = None
        self.batches = []

    def resolve(self, keys):
        if self.future is not None and self.future.done():
            result = self.future.result()
            self.future = None
            if result["published_s"] is not None:
                self.activated_s = time.perf_counter() - self.started
                self.proof = result["proof"]
                self.arm = "summary"
        batch_started = time.perf_counter() - self.started
        missing = [key for key in keys if key not in self.memo]
        outcome = super().resolve(keys)
        self.batches.append({"started_s": batch_started, "keys": keys, "first": missing,
                             "uses_proof": self.arm == "summary"})
        return outcome


def make_offers(protocol, block, keys):
    return [Offer(str(keys[int(offer.key) - 1]), offer.offset_s)
            for offer in offered(protocol, "stable", block)]


def trial(path, geode, reader, protocol, arm, block, epoch, keys, *, companion=None, lab_factory=ScaleLab):
    path.mkdir()
    origin = str(uuid4())
    offers = make_offers(protocol, block, keys)
    with lab_factory(PG_BIN, path / "runtime") as lab, ExitStack() as resources:
        receipts, floor, relation, _, pages, _ = scale_fixture(
            lab, keys, origin, setup_companion=companion.setup if companion is not None else None,
        )
        put_batches(geode, receipts)
        with lab.connect("standby") as standby:
            if arm == "hybrid":
                try:
                    summaries, staged, staging = stage_managed(standby, lab, origin, relation, floor)
                except (OSError, ValueError, IndexError, psycopg.Error) as exc:
                    summaries, staged, staging = [], None, {"source_error": str(exc)}
            else:
                _, summaries, _, staging = stage_summaries(
                    standby, arm="demand", relation=relation, timeline=lab.origin_tli, floor=floor)
        if arm == "hybrid":
            worker, channel = resources.enter_context(proof_worker())
            threads = resources.enter_context(ThreadPoolExecutor(max_workers=1))

        evictions = {}
        def evict_target():
            with lab.connect("standby") as standby:
                if companion is not None:
                    companion.evict(standby)
                for target in ("items", "items_pkey"):
                    evictions[target] = standby.execute(
                        "SELECT * FROM pg_buffercache_evict_relation(%s::regclass)", (target,),
                    ).fetchone()

            if hasattr(lab, "prepare_fault"):
                lab.prepare_fault()

        started, promotion, fault = crash_streaming_primary(
            lab, 604_000 + block, before_fault=evict_target,
        )
        cut = promotion["ancestor_end"]
        with lab.connect("standby") as winner:
            if (not exact_cut(promotion) or cut < fault["required_items_cut"]
                    or relation_identity(winner) != relation):
                raise RuntimeError("The winner does not contain the exact target cut")
            if arm == "hybrid":
                try:
                    winner_instance = observe_winner(winner, lab, promotion, relation)
                except (OSError, ValueError, IndexError, psycopg.Error) as exc:
                    winner_instance = None
                    staging["winner_error"] = str(exc)
            if companion is not None:
                companion.prepare(lab, winner, resources)
            winner_residency = residency(winner)
            direct_mode = scalar(winner, "SHOW debug_io_direct")
            binding = {"epoch": epoch, "origin": origin, "relation": relation, "floor": floor,
                       "replay_end": cut, "complete": False, "changed": {}}
            reads = AuditedReads(winner, binding)
            pg_read_ms_before = backend_read_time(winner)
            device_before = device_counters()
            before = snapshot(geode, lab, winner)
            worker_before = _process(worker.pid) if arm == "hybrid" else None
            winner.execute("SET synchronous_commit = on")
            winner.execute("INSERT INTO write_probe VALUES ('recovery request')")
            write_ack_s = time.perf_counter() - started

            if companion is not None:
                companion.start(started)
            future = None
            if arm == "hybrid":
                job = {"reader": reader, "staged": staged, "winner": winner_instance,
                       "promotion": promotion, "binding": binding}
                future = threads.submit(publish_when_ready, channel, job, geode, started)
            service = HybridService(geode, reads, binding, future, started)
            owner_replies = []
            geode.foreground = owner_replies
            service_started_s = time.perf_counter() - started
            try:
                observations = serve(offers, service, protocol, started)
            finally:
                geode.foreground = None
            service_finished_s = time.perf_counter() - started
            background = future.result() if future is not None else None
            worker_failed = background is not None and "worker_error" in background
            if worker_failed:
                stop_faulted_worker(worker)
            if companion is not None:
                companion_result = companion.finish()
            resource_finished_s = time.perf_counter() - started
            worker_after = _process(worker.pid) if arm == "hybrid" and not worker_failed else None
            after = snapshot(geode, lab, winner)
            device_after = device_counters()
            pg_read_ms_after = backend_read_time(winner)
            relation_reads = reads.measure()
            if worker_failed:
                write_json(path / "decoded-attempts.json", [])
            elif arm == "hybrid":
                channel.send(path / "decoded-attempts.json")
                if receive(channel) != "archived":
                    raise RuntimeError("The worker did not archive its decoded WAL")

            oracle = independent_projection(winner, keys)
            if oracle != {str(key): expected_value(key) for key in keys}:
                raise RuntimeError("The independent SQL oracle disagrees with the target edits")
            write_ok = scalar(winner, "SELECT count(*) = 1 FROM write_probe")
            data_dirs = [lab.data_dirs[role] for role in getattr(lab, "local_roles", lab.data_dirs)]

    usage = delta(before, after)
    winner_read = next((row["disk_read_bytes"] for row in usage["processes"]
                        if row["role"] == "winner:backend"), None)
    worker_cpu = None if worker_failed else 0
    if background is not None and not worker_failed:
        if worker_before["start_abstime"] != worker_after["start_abstime"]:
            raise RuntimeError("The proof worker process changed")
        worker_cpu = sum(worker_after[key] - worker_before[key] for key in ("user_ns", "system_ns"))
        worker_cpu += background["reader_cpu_ns"]
    metrics = {
        "arm": arm, "block": block, "epoch": epoch, "offered": len(offers), "fixture_rows": ROWS,
        "fixture_heap_pages": pages, "cached_keys": len(receipts), "fault": fault, "promotion": promotion,
        "write_ok": write_ok, "winner_residency": winner_residency, "direct_mode": direct_mode,
        "write_ack_s": write_ack_s, "service_started_s": service_started_s,
        "service_finished_s": service_finished_s, "resource_finished_s": resource_finished_s,
        "activated_s": service.activated_s, "geode_queries": service.region_queries,
        "geode_keys": service.geode_keys, "memo_hits": service.memo_hits,
        "winner_disk_read_bytes": winner_read, "host_device_read_bytes": device_delta(device_before, device_after),
        "source_backend_read_ms": pg_read_ms_after - pg_read_ms_before, "worker_cpu_ns": worker_cpu,
        "cpu_total_ns": None if usage["cpu_total_ns"] is None or worker_cpu is None
        else usage["cpu_total_ns"] + worker_cpu,
        **relation_reads,
    }
    metrics.update(_record_observations(path / "offers.csv", observations, oracle, protocol.deadline_s))
    if companion is not None:
        write_json(path / "companion.json", companion_result)
    write_json(path / "oracle.json", oracle)
    write_json(path / "metrics.json", metrics)
    write_json(path / "serving.json", {"batches": service.batches, "geode": owner_replies,
                                      "sql": reads.queries})
    write_json(path / "background.json", {"binding": binding, "result": background, "summaries": summaries,
                                         "staging": staging, "evictions": evictions})
    write_json(path / "resources.json", {"before": before, "after": after,
                                       "worker_before": worker_before, "worker_after": worker_after,
                                       "devices_before": device_before, "devices_after": device_after,
                                       "pg_read_ms": [pg_read_ms_before, pg_read_ms_after]})
    if arm == "hybrid":
        with gzip.open(path / "receipts.json.gz", "wt", encoding="utf-8") as stream:
            json.dump(receipts, stream)
    # The stopped test pair is disposable. Retain its logs, oracle, trace and proof evidence.
    for directory in data_dirs:
        shutil.rmtree(directory)
    print(f"{path.name}: {metrics['on_time']}/{metrics['offered']} on time, {metrics['wrong']} wrong, "
          f"{metrics['certified']} certified, winner/host read "
          f"{winner_read}/{metrics['host_device_read_bytes']} bytes", flush=True)
    return metrics


def score_trace(path, protocol, block, keys, metrics, oracle):
    schedule = make_offers(protocol, block, keys)
    with (path / "offers.csv").open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    if len(rows) != len(schedule) or len(rows) != metrics["offered"]:
        raise ValueError(f"Offer count differs at {path}")
    totals = dict.fromkeys(("expired", "completed", "wrong", "on_time", "certified"), 0)
    batches = []
    per_key = {}
    last_time = None
    for row, offer in zip(rows, schedule, strict=True):
        if (row["key"], float(row["arrived_s"])) != (offer.key, offer.offset_s):
            raise ValueError(f"Offer schedule differs at {path}")
        if row["finished_s"] == "":
            if row["path"] != "expired" or row["value_json"]:
                raise ValueError(f"Missing expiry data at {path}")
            totals["expired"] += 1
            continue
        ended = float(row["finished_s"])
        if (not max(offer.offset_s, metrics["service_started_s"]) <= ended <= metrics["service_finished_s"]
                or row["path"] not in {"certified", "source"}
                or last_time is not None and ended < last_time):
            raise ValueError(f"Invalid completion time or route at {path}")
        if ended != last_time:
            batches.append((ended, {}))
            last_time = ended
        if per_key.setdefault(offer.key, row["path"]) != row["path"]:
            raise ValueError(f"Memoized key changed route at {path}")
        batches[-1][1][offer.key] = row["path"]
        exact = json.loads(row["value_json"]) == oracle[offer.key]
        totals["completed"] += 1
        totals["wrong"] += not exact
        totals["on_time"] += exact and ended <= offer.offset_s + protocol.deadline_s
        totals["certified"] += row["path"] == "certified"
    if any(metrics[name] != value for name, value in totals.items()):
        raise ValueError(f"Offer totals differ at {path}")
    return batches


def audit_background(path, metrics):
    background = load(path / "background.json")
    binding, result = background["binding"], background["result"]
    if binding["epoch"] != metrics["epoch"] or binding["replay_end"] != metrics["promotion"]["ancestor_end"]:
        raise ValueError(f"Wrong initial binding at {path}")
    if (result is None) != (metrics["arm"] == "demand"):
        raise ValueError(f"Unexpected proof attempt at {path}")
    if result is not None:
        proof = result["proof"]
        clocks = (metrics["write_ack_s"], result["proof_started_s"], result["proof_ready_s"],
                  result["published_s"] if result["published_s"] is not None else result["proof_ready_s"],
                  metrics["resource_finished_s"])
        if (not all(math.isfinite(clock) for clock in clocks) or sorted(clocks) != list(clocks)
                or result["published_s"] is not None and not proof["complete"]
                or any(proof[key] != binding[key] for key in ("epoch", "relation", "replay_end", "origin", "floor"))):
            raise ValueError(f"Invalid background interval or proof binding at {path}")
        attempts = load(path / "decoded-attempts.json")
        accepted = [attempt for attempt in attempts if attempt.get("error") is None]
        if bool(accepted) != proof["complete"] or (accepted and (
                len(accepted) != 1 or accepted[0]["capture"]["end"] != proof["replay_end"])):
            raise ValueError(f"Decoded WAL disagrees with the proof outcome at {path}")
    return result


def audit_routes(path, metrics, observed, oracle, result):
    serving = load(path / "serving.json")
    if len(serving["batches"]) != len(observed):
        raise ValueError(f"Batch count differs at {path}")
    replies, sql = iter(serving["geode"]), iter(serving["sql"])
    proof = None
    receipts = {}
    if result is not None and result["published_s"] is not None:
        proof = result["proof"]
        with gzip.open(path / "receipts.json.gz", "rt", encoding="utf-8") as stream:
            receipts = json.load(stream)
    activated = metrics["activated_s"]
    if activated is not None and (proof is None or not result["published_s"] <= activated <= metrics["service_finished_s"]):
        raise ValueError(f"Foreground adopted without a published proof at {path}")
    seen = set()
    counts = dict.fromkeys(("memo_hits", "geode_queries", "geode_keys",
                            "first_before", "first_after", "first_certified"), 0)
    for (done, paths), batch in zip(observed, serving["batches"], strict=True):
        starts = batch["started_s"]
        new = [key for key in paths if key not in seen]
        expected_proof = activated is not None and starts >= activated
        if (list(paths) != batch["keys"] or new != batch["first"]
                or not metrics["service_started_s"] <= starts <= done
                or batch["uses_proof"] != expected_proof):
            raise ValueError(f"Unmatched first-key batch at {path}")
        seen.update(new)
        counts["memo_hits"] += len(paths) - len(new)
        counts["first_after" if expected_proof else "first_before"] += len(new)
        expected = dict.fromkeys(new, "source")
        if expected_proof and new:
            owner = next(replies, None)
            if (owner is None or owner["keys"] != new or set(owner["result"]) != set(new)
                    or owner["epoch"] != proof["epoch"] or owner["mode"] != "certify"):
                raise ValueError(f"Wrong Geode request at {path}")
            counts["geode_queries"] += 1
            counts["geode_keys"] += len(new)
            for key, row in owner["result"].items():
                receipt = receipts.get(key)
                certified = bool(receipt and receipt_on_cut(receipt, proof)
                                 and proof["changed"].get(str(receipt["block"]), 0) <= receipt["lo"])
                if (row["epoch"] != proof["epoch"] or not row["member"]
                        or row["certified"] != certified or certified and row["value"] != oracle[key]):
                    raise ValueError(f"Owner answer differs at {path} for key {key}")
                if certified:
                    expected[key] = "certified"
                    counts["first_certified"] += 1
        fallback = [key for key in new if expected[key] == "source"]
        if fallback and next(sql, None) != fallback:
            raise ValueError(f"SQL first-key route differs at {path}")
        if any(paths[key] != route for key, route in expected.items()):
            raise ValueError(f"First-key result used the wrong path at {path}")
    if (next(replies, None) is not None or next(sql, None) is not None
            or len(serving["sql"]) != metrics["source_revalidation_queries"]
            or sum(map(len, serving["sql"])) != metrics["source_revalidation_keys"]
            or any(counts[key] != metrics[key] for key in ("memo_hits", "geode_queries", "geode_keys"))):
        raise ValueError(f"Foreground evidence does not reconcile at {path}")
    return counts


def audit_io(path, metrics, result):
    raw = load(path / "resources.json")
    differences = delta(raw["before"], raw["after"])
    winner = next((row["disk_read_bytes"] for row in differences["processes"]
                   if row["role"] == "winner:backend"), None)
    devices = device_delta(raw["devices_before"], raw["devices_after"])
    worker_failed = result is not None and "worker_error" in result
    worker_cpu = None if worker_failed else 0
    if result is not None and not worker_failed:
        left, right = raw["worker_before"], raw["worker_after"]
        if left["start_abstime"] != right["start_abstime"]:
            raise ValueError(f"Worker identity differs at {path}")
        worker_cpu = sum(right[key] - left[key] for key in ("user_ns", "system_ns"))
        worker_cpu += result["reader_cpu_ns"]
    cpu = differences["cpu_total_ns"]
    measured_cpu = None if cpu is None or worker_cpu is None else cpu + worker_cpu
    if ((winner, devices, worker_cpu) != tuple(metrics[key] for key in
            ("winner_disk_read_bytes", "host_device_read_bytes", "worker_cpu_ns"))
            or metrics["cpu_total_ns"] != measured_cpu
            or metrics["source_backend_read_ms"] != raw["pg_read_ms"][1] - raw["pg_read_ms"][0]):
        raise ValueError(f"Resource totals differ at {path}")
    for key in ("heap_blks_read", "idx_blks_read", "backend_relation_read_bytes"):
        if metrics[key] != metrics["source_counters_after"][key] - metrics["source_counters_before"][key]:
            raise ValueError(f"PostgreSQL counters differ at {path}")


def verify_trial(path, protocol, block, arm, keys):
    metrics = load(path / "metrics.json")
    oracle = load(path / "oracle.json")
    clocks = [metrics[name] for name in ("write_ack_s", "service_started_s", "service_finished_s",
                                        "resource_finished_s")]
    if (not all(math.isfinite(value) for value in clocks) or clocks != sorted(clocks)
            or (metrics["block"], metrics["arm"]) != (block, arm)
            or not exact_cut(metrics["promotion"])
            or metrics["promotion"]["ancestor_end"] < metrics["fault"]["required_items_cut"]
            or not metrics["write_ok"] or oracle != {str(key): expected_value(key) for key in keys}
            or metrics["direct_mode"] != "data"):
        raise ValueError(f"Invalid target state or timing at {path}")
    observed = score_trace(path, protocol, block, keys, metrics, oracle)
    result = audit_background(path, metrics)
    routes = audit_routes(path, metrics, observed, oracle, result)
    audit_io(path, metrics, result)
    return {**metrics, **routes, "background": result}


def rate(numerator, denominator):
    return numerator / denominator


def block_order(smoke):
    blocks = (SMOKE_BLOCK,) if smoke else range(FIRST_COUNTED_BLOCK, FIRST_COUNTED_BLOCK + PAIRS)
    return {str(block): list(ARMS if block % 2 else ARMS[::-1]) for block in blocks}


def analyze(run):
    design = load(run / "protocol.json")
    protocol = Protocol(**design["parameters"])
    orders = block_order(design["smoke"])
    keys = keys_for("cold", protocol.resident_keys)
    if protocol != Protocol() or design["orders"] != orders or design["keys"] != keys:
        raise ValueError("Frozen schedule, keys or sizes differ")
    for relative, digest in design["source_sha256"].items():
        if sha256((run / "frozen-source" / relative).read_bytes()).hexdigest() != digest:
            raise ValueError(f"Frozen source hash differs for {relative}")
    pairs = []
    correct = storage = exposed = True
    totals = dict.fromkeys(("offered", "completed", "on_time", "wrong", "expired"), 0)
    for block in map(int, orders):
        demand, hybrid = [
            verify_trial(run / f"{block}-{arm}", protocol, block, arm, keys) for arm in ARMS
        ]
        correct &= not (demand["wrong"] or hybrid["wrong"])
        comparable = all(
            sum(row["winner_residency"].values()) == 0
            and row["winner_disk_read_bytes"] is not None and row["host_device_read_bytes"] is not None
            for row in (demand, hybrid)
        ) and all(demand[key] >= MIN_BASELINE_BYTES
                  for key in ("winner_disk_read_bytes", "host_device_read_bytes"))
        storage &= comparable
        exposed &= bool(hybrid["first_certified"])
        pair = {
            "block": block,
            "on_time_delta_pp": 100 * (rate(hybrid["on_time"], hybrid["offered"])
                                       - rate(demand["on_time"], demand["offered"])),
            "winner_savings": 1 - rate(hybrid["winner_disk_read_bytes"], demand["winner_disk_read_bytes"])
            if comparable else None,
            "host_savings": 1 - rate(hybrid["host_device_read_bytes"], demand["host_device_read_bytes"])
            if comparable else None,
        }
        for arm, row in (("demand", demand), ("hybrid", hybrid)):
            pair[arm] = {key: row[key] for key in (
                "on_time", "completed", "winner_disk_read_bytes", "host_device_read_bytes",
                "backend_relation_read_bytes", "cpu_total_ns", "worker_cpu_ns", "first_before",
                "first_after", "first_certified", "activated_s", "write_ack_s", "source_backend_read_ms",
            )}
            if arm == "hybrid":
                pair[arm]["published_s"] = row["background"]["published_s"]
                pair[arm]["route"] = row["background"]["route"]
            for key in totals:
                totals[key] += row[key]
        pairs.append(pair)
    effects = {key: mean(row[key] for row in pairs)
               if all(row[key] is not None for row in pairs) else None
               for key in ("on_time_delta_pp", "winner_savings", "host_savings")}
    # Avoid floating-point subtraction around exactly two percentage points.
    allowed_loss = protocol.offers_per_second * protocol.duration_s * MAX_ON_TIME_LOSS_PP / 100
    deadline_pairs = sum(pair["hybrid"]["on_time"] - pair["demand"]["on_time"] >= -allowed_loss
                         for pair in pairs)
    winners = {key: sum(row[key] is not None and row[key] > 0 for row in pairs)
               for key in ("winner_savings", "host_savings")}
    signal = (not design["smoke"] and correct and storage and exposed
              and sum(pair["hybrid"]["on_time"] - pair["demand"]["on_time"] for pair in pairs)
              >= -allowed_loss * len(pairs) and deadline_pairs >= 5
              and effects["winner_savings"] >= MIN_WINNER_SAVINGS
              and effects["host_savings"] >= MIN_HOST_SAVINGS and min(winners.values()) >= 5)
    return {"smoke": design["smoke"], "pairs": pairs, "totals": totals,
            "all_correct": correct, "storage_verified": storage, "proof_used_every_pair": exposed,
            "effects": effects, "deadline_pairs": deadline_pairs, "read_saving_pairs": winners,
            "pass": signal}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group(required=True)
    options.add_argument("--smoke", action="store_true")
    options.add_argument("--counted", action="store_true")
    options.add_argument("--audit", type=Path)
    args = parser.parse_args()
    if args.audit:
        print(json.dumps(analyze(args.audit), indent=2))
        return
    protocol = Protocol()
    run = new_run("hybrid-recovery-smoke" if args.smoke else "hybrid-recovery")
    reader = build_reader(PG_BIN)
    keys = keys_for("cold", protocol.resident_keys)
    orders = block_order(args.smoke)
    sources = [*sorted((PROJECT / "src").glob("*.py")), DOC, PROJECT / "geode/GeodePilot.java",
               PROJECT / "wal_reader/read_tail.c"]
    checksums = {}
    for source in sources:
        relative = source.relative_to(PROJECT)
        copy = run / "frozen-source" / relative
        copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, copy)
        checksums[str(relative)] = sha256(copy.read_bytes()).hexdigest()
    write_json(run / "protocol.json", {"smoke": args.smoke, "parameters": asdict(protocol),
               "keys": keys, "orders": orders, "source_sha256": checksums})
    (run / DOC.name).write_bytes((run / "frozen-source" / DOC.name).read_bytes())
    print(f"Evidence directory: {run}", flush=True)
    metrics = []
    with RecordedCluster(GEODE_HOME, run / "runtime") as geode:
        for block, arms in orders.items():
            for arm in arms:
                metrics.append(trial(run / f"{block}-{arm}", geode, reader, protocol,
                                     arm, int(block), len(metrics) + 1, keys))
                write_json(run / "episodes.json", metrics)
    result = analyze(run)
    write_json(run / "decision.json", result)
    print(json.dumps({key: value for key, value in result.items() if key != "pairs"}), flush=True)


if __name__ == "__main__":
    main()
