"""Run the capacity gate with PostgreSQL on its own authenticated source host."""

import argparse
from dataclasses import asdict
import gzip
from hashlib import sha256
import json
from pathlib import Path
import platform
import shlex
import shutil
import time
from uuid import uuid4

from evidence import ExactTail, prepare_evidence
from geode_lab import GeodeCluster
from pg_lab import scalar
from pilot import relation_identity
from pressure_controls import prefetch_exact
from pressure_load import PressureSpec
from pressure_pilot import (
    MAX_FOREGROUND_LOSS, MIN_COMPANION_GAIN, MIN_WINS, REPEATS,
    client_cpu_snapshot, record_foreground_plan, score,
)
from pressure_trace import HOLDOUT_SEED, ORDERS, WORKLOADS, forecast, offered, train
from scale_challenge import wait_for_summary
from scale_controls import RecoveryReads
from scale_fixture import crash_streaming_primary, seed_items, stage_summaries
from scale_pilot import Protocol, Service, _record_observations, serve
from split_endpoint import EndpointError, SplitPostgresLab, private_ipv4, ssh_forward
from study import GEODE_HOME, PROJECT, current_projection, exact_tail, new_run, write_json


def make_proof(lab, prefix, binding, relation, promotion, system_identifier):
    cut = promotion["ancestor_end"]
    floor = binding["floor"]
    start = prefix[-1].end if prefix else floor
    timeline = promotion["origin_tli"]
    capture = lab.read_tail(timeline, start, cut, system_identifier=system_identifier)
    tail: ExactTail = exact_tail(capture, relation, timeline)
    evidence = prepare_evidence(
        origin=binding["origin"], relation=relation, timeline=timeline, floor=floor,
        cut=cut, summaries=prefix, tail=tail,
    )
    return evidence.proof_for(
        epoch=binding["epoch"], surviving_timeline=timeline, replay_end=cut,
        fork_lsn=promotion["fork_lsn"], relation=binding["relation"],
    ), capture


def recover_one(geode, lab, p, pressure, *, run, arm, workload, block, epoch,
                training, history, placement):
    run.mkdir()
    origin = str(uuid4())
    seed = HOLDOUT_SEED + block
    offers = offered(p, workload, block)
    error = capture = prefetch = None
    with lab:
        if placement and lab.source["hostname"] != placement["source"]["hostname"]:
            raise RuntimeError("The source endpoint disagrees with the placement record")
        with lab.connect("primary") as conn:
            from pressure_load import seed_pressure_relation
            facts = seed_pressure_relation(conn, pressure.work_units)
        receipts, floor, relation, fill = seed_items(lab, p.resident_keys, origin)
        keys = list(receipts)
        fill_started = time.perf_counter()
        for offset in range(0, len(keys), 1024):
            if not geode.put({key: receipts[key] for key in keys[offset:offset + 1024]}):
                raise RuntimeError("Could not load the matched resident set")
        fill["geode_s"] = time.perf_counter() - fill_started
        with lab.connect("standby") as standby:
            readiness = wait_for_summary(standby, lab.origin_tli, floor)
            anchor, raw_summaries, prefix, staging = stage_summaries(
                standby, arm=arm, relation=relation, timeline=lab.origin_tli, floor=floor,
            )
            round_trips = []
            for _ in range(12):
                began = time.perf_counter()
                scalar(standby, "SELECT 1")
                round_trips.append(time.perf_counter() - began)
        began = time.perf_counter()
        lab.prepare_companion(pressure)
        connect_s = time.perf_counter() - began
        started, promotion, fault = crash_streaming_primary(lab, seed)
        with lab.connect("standby") as winner:
            relation_at_cut = relation_identity(winner)
            system_identifier = int(scalar(winner, "SELECT system_identifier FROM pg_control_system()"))
            binding = {
                "epoch": epoch, "origin": origin, "relation": relation_at_cut,
                "floor": floor, "replay_end": promotion["ancestor_end"], "complete": False,
                "changed": {},
            }
            proof = binding
            reads = RecoveryReads(winner, binding)
            cpu_before = lab.source_cpu(winner.info.backend_pid)
            hot = training["keys"]
            clients_before = client_cpu_snapshot(geode)
            sent = time.perf_counter()
            release = lab.start_companion()
            treatment_started = time.perf_counter()
            if arm == "summary":
                try:
                    proof, capture = make_proof(lab, prefix, binding, relation, promotion, system_identifier)
                except (ValueError, OSError, EndpointError) as exc:
                    error = f"{type(exc).__name__}: {exc}"
            elif arm in {"hot", "bulk"}:
                prefetch = prefetch_exact(
                    winner, reads, resident_keys=p.resident_keys, hot_keys=hot if arm == "hot" else None,
                )
            prepare_s = time.perf_counter() - treatment_started
            publication = time.perf_counter()
            if arm == "summary":
                geode.install(proof)
            publish_s = time.perf_counter() - publication if arm == "summary" else 0.0
            ready_s = time.perf_counter() - started
            winner.execute("SET synchronous_commit = on")
            winner.execute("INSERT INTO write_probe VALUES ('recovery request')")
            write_ack_s = time.perf_counter() - started
            service = Service(geode, reads, arm, proof)
            foreground = serve(offers, service, p, started)
            cpu_after = lab.source_cpu(winner.info.backend_pid)
            work = reads.measure()
            background = lab.finish_companion()
            clients_after = client_cpu_snapshot(geode)
            oracle = current_projection(winner, list(dict.fromkeys(offer.key for offer in offers)))
            write_ok = scalar(winner, "SELECT count(*) = 1 FROM write_probe")
            plan = record_foreground_plan(winner, arm, hot)
            if prefetch:
                domain = keys if arm == "bulk" else hot
                write_json(run / "prefetched-memo.json", {key: reads.row_values[key] for key in domain})

    prediction = None
    if arm == "summary":
        prediction = forecast(p, proof, receipts, history)
        write_json(run / "staged-summaries.json", raw_summaries)
        write_json(run / "exact-tail.json", capture)
    with gzip.open(run / "receipts.json.gz", "wt", encoding="utf-8") as stream:
        json.dump(receipts, stream, sort_keys=True)
    write_json(run / "published-proof.json", proof)
    write_json(run / "oracle.json", oracle)
    write_json(run / "sample-source-plan.json", plan)
    shutil.copyfile(run / "runtime/companion.csv", run / "companion.csv")
    app = _record_observations(run / "foreground.csv", foreground, oracle, p.deadline_s)
    archive = run / "runtime/native-evidence.tar.gz"
    archive.rename(run / archive.name)
    metrics = {
        "arm": arm, "workload": workload, "block": block, "seed": seed, "origin": origin,
        "facts_rows": facts, "resident_keys": len(receipts), "resident_pages": len(receipts),
        "offered": len(offers), "system_identifier": system_identifier,
        "anchor": anchor, "floor": floor, "promotion": promotion, "fault": fault,
        "winner_relation": relation_at_cut, "relation_preserved": relation == relation_at_cut,
        "fill": fill, "staging": {**staging, **readiness},
        "source": lab.source, "transport": lab.transport, "source_sql_rtt_s": round_trips,
        "companion_start_s": sent - started, "companion_connect_s": connect_s,
        "companion_release_rtt_s": treatment_started - sent,
        "companion_source_monotonic_s": release["source_monotonic_s"],
        "preparation_s": prepare_s, "prefetch": prefetch, "publish_s": publish_s,
        "ready_s": ready_s, "write_ack_s": write_ack_s, "durable_unrelated_write": write_ok,
        "proof_complete": proof["complete"], "proof_error": error,
        "tail_lsn_bytes": None if capture is None else capture["end"] - capture["floor"],
        "tail_file_bytes": None if capture is None else capture["read_bytes"],
        "forecast": prediction, "region_queries": service.region_queries,
        "geode_query_s": service.geode_s, "application_source_query_s": service.source_s,
        "foreground_source_cpu_before_ns": cpu_before, "foreground_source_cpu_after_ns": cpu_after,
        "foreground_source_cpu_ns": (
            sum(cpu_after) - sum(cpu_before) if cpu_before is not None and cpu_after is not None else None
        ),
        "client_cpu_before": clients_before, "client_cpu_after": clients_after,
        "companion": background, **work, **app,
    }
    write_json(run / "metrics.json", metrics)
    print(f"{run.name} companion={background['on_time']}/{background['offered']} "
          f"foreground={app['on_time']}/{len(offers)} requests={work['heap_index_block_requests']} "
          f"proof={proof['complete']} wrong={app['wrong'] + background['wrong']}", flush=True)
    return metrics


def placement_record(path: Path) -> dict:
    record = json.loads(path.read_text())
    source, driver = record["source"], record["driver"]
    if (
        source["hostname"] == driver["hostname"]
        or not source["placement_id"]
        or not driver["placement_id"]
        or source["placement_id"] == driver["placement_id"]
        or not record.get("evidence")
    ):
        raise ValueError("Counted placement requires two independently documented hosts or domains")
    if platform.node() != driver["hostname"]:
        raise ValueError("The running driver disagrees with the recorded hostname")
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("calibration", type=Path, help="Source-host calibration.json with adjacent runs.json")
    parser.add_argument("--source-host", required=True, help="Authenticated SSH alias")
    parser.add_argument("--ssh-config", type=Path)
    parser.add_argument("--source-dir", required=True, type=Path)
    parser.add_argument("--direct-source")
    parser.add_argument("--driver-private")
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--rehearsal", action="store_true")
    modes.add_argument("--placement", type=Path)
    args = parser.parse_args()
    if not args.source_dir.is_absolute():
        parser.error("--source-dir must be an absolute path on the source host")
    if bool(args.direct_source) != bool(args.driver_private):
        parser.error("Direct SQL requires both source and driver private IPs")
    if args.placement and not args.direct_source:
        parser.error("Counted runs require the shared private-IP SQL path")
    placement = placement_record(args.placement) if args.placement else None

    calibration = args.calibration.resolve()
    profile = json.loads(calibration.read_text())
    if profile["selected"] is None:
        parser.error("The source host has no qualified calibration")
    if placement and profile["source_hostname"] != placement["source"]["hostname"]:
        parser.error("Calibration belongs to a different source host")
    pressure = PressureSpec(**profile["selected"])
    p = Protocol(repeats=REPEATS)
    ssh_options = ["-F", str(args.ssh_config.resolve())] if args.ssh_config else []
    ssh_options.extend(("-o", "BatchMode=yes", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3"))
    remote = [".venv/bin/python", "src/split_endpoint.py", "serve", "--runtime-root", ".source-runtime"]
    if args.direct_source:
        remote.extend(("--listen-private", private_ipv4(args.direct_source),
                       "--allow-client", private_ipv4(args.driver_private)))
    command = ["ssh", "-T", *ssh_options, args.source_host,
               f"cd {shlex.quote(args.source_dir.as_posix())} && exec {shlex.join(remote)}"]
    forwarding = None if args.direct_source else ssh_forward(args.source_host, ssh_options)

    doc = PROJECT / "SPLIT_PROTOCOL.md"
    run = new_run("split-rehearsal" if args.rehearsal else "split-pressure")
    print(f"Evidence directory: {run}", flush=True)
    shutil.copyfile(doc, run / doc.name)
    shutil.copyfile(calibration, run / "source-calibration.json")
    shutil.copyfile(calibration.with_name("runs.json"), run / "source-calibration-runs.json")
    training = {workload: train(p, workload) for workload in WORKLOADS}
    write_json(run / "training.json", {key: value[0] for key, value in training.items()})
    inputs = (
        "src/split_pressure.py", "src/split_endpoint.py", "src/split_calibration.py",
        "src/pressure_pilot.py", "src/pressure_trace.py", "src/pressure_controls.py",
        "src/pressure_load.py", "src/scale_pilot.py", "src/scale_challenge.py",
        "src/scale_controls.py", "src/scale_fixture.py", "src/scale_wal.py",
        "src/pg_lab.py", "src/geode_lab.py", "src/pilot.py", "src/evidence.py",
        "src/study.py", "wal_reader/read_tail.c", "geode/GeodePilot.java", doc.name,
    )
    write_json(run / "protocol.json", {
        "foreground": asdict(p), "pressure": asdict(pressure), "orders": ORDERS,
        "smoke": args.rehearsal, "rehearsal": args.rehearsal,
        "placement": placement, "driver_hostname": platform.node(),
        "driver_platform": platform.platform(), "postgres": "18.7", "geode": "2.0.3",
        "calibration_sha256": sha256(calibration.read_bytes()).hexdigest(),
        "calibration_observations_sha256": sha256(calibration.with_name("runs.json").read_bytes()).hexdigest(),
        "training_sha256": sha256((run / "training.json").read_bytes()).hexdigest(),
        "thresholds": {
            "min_companion_gain": MIN_COMPANION_GAIN, "min_wins": MIN_WINS,
            "max_foreground_loss": MAX_FOREGROUND_LOSS, "bootstrap_lower_min": 0.0,
        },
        "sha256": {name: sha256((PROJECT / name).read_bytes()).hexdigest() for name in inputs},
    })

    rows = []
    with GeodeCluster(GEODE_HOME, run / "runtime") as geode:
        for workload in WORKLOADS[:1] if args.rehearsal else WORKLOADS:
            learned, history = training[workload]
            for block, order in enumerate(ORDERS[:1] if args.rehearsal else ORDERS, 1):
                oracles = []
                for arm in order:
                    episode = run / f"{workload}-{block}-{arm}"
                    lab = SplitPostgresLab(
                        command, episode / "runtime", forward=forwarding,
                        allow_direct=bool(args.direct_source), sample_wal=block == 1 and arm == "summary",
                    )
                    try:
                        row = recover_one(
                            geode, lab, p, pressure, run=episode, arm=arm, workload=workload,
                            block=block, epoch=len(rows) + 1, training=learned, history=history,
                            placement=placement,
                        )
                    except Exception as exc:
                        write_json(run / "interrupted.json", {
                            "episode": episode.name, "completed_episodes": len(rows),
                            "error": f"{type(exc).__name__}: {exc}",
                        })
                        raise
                    rows.append(row)
                    oracles.append((episode / "oracle.json").read_bytes())
                    write_json(run / "episodes.json", rows)
                if len(set(oracles)) != 1:
                    raise RuntimeError(f"Target state disagrees in {workload}-{block}")

    result = score(rows, pressure)
    result["rehearsal"] = args.rehearsal
    if args.rehearsal:
        result["threshold_pass"] = False
    write_json(run / "decision.json", result)


if __name__ == "__main__":
    main()
