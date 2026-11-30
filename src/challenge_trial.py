"""Matched controller for the post-review operating-envelope challenge."""
import gzip
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from hashlib import sha256
import json
import multiprocessing
import os
import resource
import shutil
import signal
import time
from types import SimpleNamespace
from uuid import uuid4

import psycopg

from third_host_geode import RemoteGeodeCluster, trial_snapshot, split_counters
from adaptive_policy import AdmittedReader, Limits, decide, inspect_span
from pathlib import Path
from challenge_cold import cold_condition
from challenge_page import hold_fence, page_stage, page_winner, PageReads, PageService, publish_page, archive_page
from hybrid_recovery import (AuditedReads, HybridService, PG_BIN, ROWS, ScaleLab, _process,
    _record_observations, backend_read_time, crash_streaming_primary, delta, device_counters, device_delta,
    exact_cut, expected_value, independent_projection, make_offers, observe_winner, put_batches, relation_identity,
    residency, scalar, scale_fixture, serve, snapshot, stage_managed, stage_summaries, write_json)
from managed_history import managed_proof
from natural_recovery import make_physical_proof


def instance_witness(instance):
    return {"path_sha256": sha256(instance.data_dir.encode()).hexdigest(),
            "data_device_inode": list(instance.data_file), "wal_device_inode": list(instance.wal_file),
            "postmaster_pid": instance.postmaster_pid, "started_second": instance.started_second,
            "system_identifier": instance.system_identifier}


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
        mechanism = job.pop("mechanism")
        managed = mechanism in {"adaptive", "hardened"}
        make = managed_proof if managed else make_physical_proof
        guard_timing = {}
        if managed:
            job["guard_timing"] = guard_timing
        if mechanism == "adaptive":
            reader = job["reader"]
            wal = Path(job["winner"].data_dir) / "pg_wal"
            attempts = []
            try:
                reader.enter(wal)
                guard_timing["scanner_group"] = str(reader.cap.group)
                guard_timing["scanner_Bps"] = reader.cap.rate
                proof, route, attempts = make(**job)
                reader.check(wal)
            except (ValueError, OSError) as exc:
                proof, route = job["binding"], "demand-sql"
                for attempt in attempts:
                    if attempt.get("error") is None:
                        attempt["error"] = f"Post-scan admission check refused publication: {exc}"
                attempts.append({"error": str(exc)})
        else:
            proof, route, attempts = make(**job)
        channel.send({"proof": proof, "route": route, "reader_cpu_ns": child_cpu_ns() - before,
                      "guard_timing": guard_timing})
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
    if not channel.poll(270):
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


def trial(path, geode, reader, protocol, policy, block, epoch, keys, *, regime, companion=None, lab_factory=ScaleLab,
          adaptive_limits=None, scanner_cap=None, pin_no_prefix=False, archive_wal=False):
    path.mkdir()
    arm = "hybrid" if policy in {"adaptive", "hardened", "trusted"} else "page" if policy == "page" else "demand"
    stage_attestation = {}
    guard_cost = {}
    page_publication = page_witness = None
    origin = str(uuid4())
    offers = make_offers(protocol, block, keys)
    with lab_factory(PG_BIN, path / "runtime") as lab, ExitStack() as resources:
        if isinstance(geode, RemoteGeodeCluster):
            geode.verify_placement(lab.topology)
        receipts, floor, relation, _, pages, _ = scale_fixture(
            lab, keys, origin, setup_companion=companion.setup if companion is not None else None,
        )
        put_batches(geode, receipts)
        with lab.connect("standby") as standby:
            stage_start = time.perf_counter()
            if policy == "adaptive":
                staged_page = page_stage(standby, lab, origin, relation, floor)
            if policy in {"adaptive", "hardened"}:
                try:
                    summaries, staged, staging = stage_managed(standby, lab, origin, relation, floor, include_summaries=not pin_no_prefix)
                except (OSError, ValueError, IndexError, psycopg.Error) as exc:
                    summaries, staged, staging = [], None, {"source_error": str(exc)}
            elif policy == "trusted":
                _, summaries, prefix, staging = stage_summaries(
                    standby, arm="summary", relation=relation, timeline=lab.origin_tli, floor=floor)
            elif arm == "page":
                staged_page = page_stage(standby, lab, origin, relation, floor)
                summaries, staging = [], {}
            else:
                _, summaries, _, staging = stage_summaries(
                    standby, arm="demand", relation=relation, timeline=lab.origin_tli, floor=floor)
            if pin_no_prefix:
                staging["prefix_policy"] = "no staged summary contents"
                staging["available_ranges"] = [[int(tli),str(lo),str(hi)] for tli,lo,hi in
                    standby.execute("SELECT tli,start_lsn,end_lsn FROM pg_available_wal_summaries() "
                                    "ORDER BY tli,start_lsn,end_lsn")]
            guard_cost["stage_total_s"] = time.perf_counter() - stage_start
            if policy in {"adaptive", "hardened"} and staged:
                stage_attestation["staged"] = instance_witness(staged.instance)
        if arm == "hybrid":
            worker, channel = resources.enter_context(proof_worker())
            threads = resources.enter_context(ThreadPoolExecutor(max_workers=1))

        elif arm == "page":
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
            fence_pid = resources.enter_context(hold_fence(lab))
            fence_granted = bool(winner.execute(
                "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=%s AND relation='public.items'::regclass "
                "AND mode='ShareLock' AND granted)", (fence_pid,)).fetchone()[0])
            if not fence_granted:
                raise RuntimeError("Target write fence not held")
            if regime.startswith("cold"):
                cold_condition(lab, floor, promotion, path)
            post_start = time.perf_counter()
            if policy in {"adaptive", "hardened"}:
                try:
                    winner_instance = observe_winner(winner, lab, promotion, relation)
                except (OSError, ValueError, IndexError, psycopg.Error) as exc:
                    winner_instance = None
                    staging["winner_error"] = str(exc)
                if winner_instance:
                    stage_attestation["winner"] = instance_witness(winner_instance)
            elif policy == "trusted":
                system_id = scalar(winner, "SELECT system_identifier FROM pg_control_system()")
            guard_cost["winner_check_s"] = time.perf_counter() - post_start
            if companion is not None:
                companion.prepare(lab, winner, resources)
            winner_residency = residency(winner)
            direct_mode = scalar(winner, "SHOW debug_io_direct")
            binding = {"epoch": epoch, "origin": origin, "relation": relation, "floor": floor,
                       "replay_end": cut, "complete": False, "changed": {}}
            if arm == "page" or policy == "adaptive":
                pg_started = time.perf_counter()
                page_witness = page_winner(winner, lab, promotion, binding, staged_page, fence_pid)
                guard_cost["winner_check_s"] += time.perf_counter() - pg_started
            if policy == "adaptive":
                limits = adaptive_limits or Limits()
                decision = decide(limits, protocol.offers_per_second,
                                  protocol.duration_s - (time.perf_counter() - started),
                                  page_witness["verified"],
                                  lambda: inspect_span(staged, winner_instance, binding, promotion,
                                                       scanner_cap, limits))
                arm = {"wal": "hybrid", "page": "page", "sql": "demand"}[decision["route"]]
                if arm == "hybrid":
                    reader = AdmittedReader(Path(reader), scanner_cap, decision["survey"],
                                            min(time.monotonic_ns() + int(limits.max_scan_s * 1e9),
                                                int((started + protocol.duration_s) * 1e9)),
                                            winner_instance.system_identifier, winner_instance.wal_file)
                    decision["expires_ns"] = reader.expires_ns
                decision["finished_ns"] = time.monotonic_ns()
                decision["cap"] = ({"group": str(scanner_cap.group), "device": scanner_cap.device,
                                    "rbps": scanner_cap.rate} if scanner_cap else None)
                write_json(path / "admission.json", decision)
            reads = PageReads(winner, binding) if arm == "page" else AuditedReads(winner, binding)
            pg_read_ms_before = backend_read_time(winner)
            device_before = device_counters()
            before = trial_snapshot(geode, lab, winner)
            worker_before = _process(worker.pid) if arm == "hybrid" else None
            winner.execute("SET synchronous_commit = on")
            winner.execute("INSERT INTO write_probe VALUES ('recovery request')")
            write_ack_s = time.perf_counter() - started

            if companion is not None:
                companion.worker_pid = worker.pid if arm == "hybrid" else None
                companion.start(started)
                resources.callback(companion.stop_sampling.set)
            future = None
            if arm == "hybrid":
                if policy in {"adaptive", "hardened"}:
                    job = {"reader": reader, "staged": staged, "winner": winner_instance,
                           "promotion": promotion, "binding": binding}
                else:
                    job = {"reader": reader, "lab": SimpleNamespace(standby_dir=lab.standby_dir),
                           "prefix": prefix, "relation": relation, "floor": floor, "promotion": promotion,
                           "binding": binding, "system_identifier": system_id}
                job["mechanism"] = policy
                future = threads.submit(publish_when_ready, channel, job, geode, started)
            if arm == "page":
                page_future = threads.submit(publish_page, geode, binding, page_witness, started)
                service = PageService(geode, reads, binding, page_future, started)
            else:
                service = HybridService(geode, reads, binding, future, started)
            owner_replies = []
            geode.foreground = owner_replies
            service_started_s = time.perf_counter() - started
            try:
                observations = serve(offers, service, protocol, started)
            finally:
                geode.foreground = None
            service_finished_s = time.perf_counter() - started
            after_foreground = companion.budget.sample() if companion else None
            if arm == "page":
                page_publication = page_future.result()
            background = future.result() if future is not None else None
            worker_failed = background is not None and "worker_error" in background
            if worker_failed:
                stop_faulted_worker(worker)
            if companion is not None:
                companion_result = companion.finish()
                companion_result["resource_at_foreground_finish"] = after_foreground
            resource_finished_s = time.perf_counter() - started
            worker_after = _process(worker.pid) if arm == "hybrid" and not worker_failed else None
            after = trial_snapshot(geode, lab, winner)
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
            if archive_wal and arm == "hybrid" and not worker_failed and winner_instance:
                from adaptive_campaign import save_wal
                try:
                    save_wal(path, lab.standby_dir/"pg_wal", promotion["origin_tli"], floor, cut,
                             reader, winner_instance.system_identifier)
                except (OSError, ValueError) as exc:
                    # A later checkpoint can recycle an old file after the reader closes.
                    # Keep all foreground observations even if the optional byte copy fails.
                    write_json(path/"wal-archive-error.json", {"error": str(exc), "after_timing": True})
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
        "arm": arm, "policy": policy, "regime": regime, "target_fence": fence_granted,
        "target_fence_pid": fence_pid, "binding_timing": guard_cost,
        "block": block, "epoch": epoch, "offered": len(offers), "fixture_rows": ROWS,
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
    if isinstance(geode, RemoteGeodeCluster):
        metrics["three_host"] = split_counters(usage, worker_cpu, geode, lab.topology)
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
    write_json(path / "managed-binding.json", stage_attestation)
    if arm == "page":
        archive_page(path, staged_page, page_witness, page_publication, reads, receipts)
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


