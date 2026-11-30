"""Test native Geode recovery alongside a calibrated, independent SQL workload."""

import argparse
from dataclasses import asdict
import gzip
from hashlib import sha256
import json
from pathlib import Path
import platform
import random
import resource
import statistics
import subprocess
import time
from uuid import uuid4

from geode_lab import GeodeCluster
from pg_lab import PostgresLab, scalar
from pilot import relation_identity
from pressure_controls import HOT_SQL, prefetch_exact
from pressure_load import (
    CompanionLoad, PressureSpec, read_backend_cpu_ns, seed_pressure_relation, write_pressure_csv,
)
from pressure_trace import ARMS, HOLDOUT_SEED, ORDERS, WORKLOADS, forecast, offered, train
from scale_challenge import BULK_SQL, wait_for_summary
from scale_controls import RecoveryReads
from scale_fixture import assemble_winner_proof, crash_streaming_primary, seed_items, stage_summaries
from scale_pilot import Protocol, Service, _record_observations, serve
from scale_wal import build_reader
from study import GEODE_HOME, PG_BIN, PROJECT, current_projection, new_run, write_json


REPEATS = 8
MIN_COMPANION_GAIN = 0.03
MAX_FOREGROUND_LOSS = 0.02
MIN_WINS = 6


def client_cpu_snapshot(geode):
    child = resource.getrusage(resource.RUSAGE_CHILDREN)
    return {
        "python_ns": time.process_time_ns(),
        "child_cpu_s": child.ru_utime + child.ru_stime,
        "java_cpu_ns": {str(proc.pid): read_backend_cpu_ns(proc.pid) for proc in geode._processes},
    }


def record_foreground_plan(conn, arm, hot_keys):
    if arm == "bulk":
        return conn.execute("EXPLAIN (FORMAT JSON, COSTS OFF) " + BULK_SQL).fetchone()[0]
    if arm == "hot":
        return conn.execute(
            "EXPLAIN (FORMAT JSON, COSTS OFF) " + HOT_SQL, ([int(key) for key in hot_keys],)
        ).fetchone()[0]
    return None


def recover_one(geode, reader, p, pressure, *, run, arm, workload, block, epoch,
                training, history):
    run.mkdir()
    origin = str(uuid4())
    seed = HOLDOUT_SEED + block
    offers = offered(p, workload, block)
    error = capture = None
    prefetch = None
    with PostgresLab(PG_BIN, run / "runtime") as lab:
        with lab.connect("primary") as source:
            facts = seed_pressure_relation(source, pressure.work_units)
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
        before_connect = time.perf_counter()
        companion = CompanionLoad(lambda: lab.connect("standby"), pressure).prepare()
        connect_s = time.perf_counter() - before_connect
        try:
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
                cpu_before = read_backend_cpu_ns(winner.info.backend_pid)
                hot = training["keys"]
                clients_before = client_cpu_snapshot(geode)
                companion_start = time.perf_counter()
                companion.release(companion_start)
                if arm == "summary":
                    try:
                        proof, capture = assemble_winner_proof(
                            reader=reader, survivor=lab.standby_dir, prefix=prefix, origin=origin,
                            relation=relation, floor=floor, promotion=promotion, binding=binding,
                            system_identifier=system_identifier,
                        )
                    except (ValueError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
                        error = f"{type(exc).__name__}: {exc}"
                elif arm in {"hot", "bulk"}:
                    prefetch = prefetch_exact(
                        winner, reads, resident_keys=p.resident_keys,
                        hot_keys=hot if arm == "hot" else None,
                    )
                prepare_s = time.perf_counter() - companion_start
                publish_s = 0.0
                if arm == "summary":
                    publish_started = time.perf_counter()
                    geode.install(proof)
                    publish_s = time.perf_counter() - publish_started

                ready_s = time.perf_counter() - started
                winner.execute("SET synchronous_commit = on")
                winner.execute("INSERT INTO write_probe VALUES ('recovery request')")
                write_ack_s = time.perf_counter() - started
                service = Service(geode, reads, arm, proof)
                foreground = serve(offers, service, p, started)
                cpu_after = read_backend_cpu_ns(winner.info.backend_pid)
                work = reads.measure()
                background, background_work = companion.finish()
                clients_after = client_cpu_snapshot(geode)
                # All target scans for the oracle and plan occur after work sampling.
                oracle = current_projection(winner, list(dict.fromkeys(offer.key for offer in offers)))
                write_ok = scalar(winner, "SELECT count(*) = 1 FROM write_probe")
                plan = record_foreground_plan(winner, arm, hot)
                if prefetch:
                    domain = keys if arm == "bulk" else hot
                    write_json(run / "prefetched-memo.json", {key: reads.row_values[key] for key in domain})
        finally:
            companion.cancel()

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
        app = _record_observations(run / "foreground.csv", foreground, oracle, p.deadline_s)
        write_pressure_csv(run / "companion.csv", background)
        metrics = {
            "arm": arm, "workload": workload, "block": block, "seed": seed, "origin": origin,
            "facts_rows": facts, "resident_keys": len(receipts), "resident_pages": len(receipts),
            "offered": len(offers), "system_identifier": system_identifier,
            "anchor": anchor, "floor": floor, "promotion": promotion, "fault": fault,
            "winner_relation": relation_at_cut, "relation_preserved": relation == relation_at_cut,
            "fill": fill, "staging": {**staging, **readiness},
            "companion_start_s": companion_start - started, "companion_connect_s": connect_s,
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
            "companion": background_work, **work, **app,
        }
        write_json(run / "metrics.json", metrics)
    print(f"{run.name} companion={background_work['on_time']}/{background_work['offered']} "
          f"foreground={app['on_time']}/{len(offers)} requests={work['heap_index_block_requests']} "
          f"proof={proof['complete']} wrong={app['wrong'] + background_work['wrong']}", flush=True)
    return metrics


def _pct_gap(first, second, endpoint):
    return first[endpoint]["on_time"] / first[endpoint]["offered"] - (
        second[endpoint]["on_time"] / second[endpoint]["offered"]
    )


def _bootstrap_mean(differences):
    rng = random.Random(8913)
    means = sorted(statistics.mean(rng.choices(differences, k=len(differences)))
                   for _ in range(10_000))
    return [means[249], means[9749]]


def score(rows, pressure):
    index = {(row["workload"], row["block"], row["arm"]): row for row in rows}
    invalid = []
    for identity, row in index.items():
        cut = row["promotion"]["ancestor_end"]
        if (row["wrong"] or row["companion"]["wrong"] or not row["durable_unrelated_write"]
                or not row["relation_preserved"] or cut <= row["anchor"]
                or cut < row["fault"]["required_items_cut"]
                or row["companion"]["measured_cpu_sessions"] != pressure.workers
                or not row["staging"]["closed_ready"]
                or row["arm"] == "summary" and (
                    not row["proof_complete"] or not row["staging"]["selected"] or not row["tail_lsn_bytes"]
                )):
            invalid.append(list(identity))
    comparisons = {}
    predictions = []
    stable_pressure = {}
    for workload in WORKLOADS:
        blocks = sorted({row["block"] for row in rows if row["workload"] == workload})
        if not blocks:
            continue
        candidate = [index[workload, block, "summary"] for block in blocks]
        comparisons[workload] = {}
        for arm in ("hot", "bulk", "demand"):
            controls = [index[workload, block, arm] for block in blocks]
            companions = [_pct_gap(left, right, "companion") for left, right in zip(candidate, controls)]
            foregrounds = [(left["on_time"] - right["on_time"]) / left["offered"]
                           for left, right in zip(candidate, controls)]
            comparisons[workload][arm] = {
                "companion_paired_gap": companions,
                "companion_mean_gap": statistics.mean(companions),
                "companion_bootstrap95": _bootstrap_mean(companions),
                "companion_wins": sum(gap > 0 for gap in companions),
                "foreground_paired_gap": foregrounds,
                "foreground_mean_gap": statistics.mean(foregrounds),
            }
        for block, row in zip(blocks, candidate):
            bulk = index[workload, block, "bulk"]
            predictions.append({
                "workload": workload, "block": block,
                "predict_less_than_bulk": row["forecast"]["predict_less_than_bulk"],
                "measured_less_than_bulk": row["heap_index_block_requests"] < bulk["heap_index_block_requests"],
                "forecast_buffer_requests": row["forecast"]["forecast_buffer_requests"],
                "summary_buffer_requests": row["heap_index_block_requests"],
                "bulk_buffer_requests": bulk["heap_index_block_requests"],
            })
        if workload == "stable":
            for arm in ARMS:
                cohort = [index[workload, block, arm]["companion"] for block in blocks]
                fraction = sum(row["on_time"] for row in cohort) / sum(row["offered"] for row in cohort)
                stable_pressure[arm] = {
                    "on_time_fraction": fraction,
                    "theoretical_max_gain": 1 - fraction,
                    "cpu_seconds_per_scheduled_second": (
                        statistics.mean(row["sampled_cpu_ns"] for row in cohort) / 1e9 / pressure.duration_s
                    ),
                }

    passed = (
        len(rows) == len(ARMS) * len(WORKLOADS) * REPEATS and not invalid
        and all(
            row["companion_mean_gap"] >= MIN_COMPANION_GAIN
            and row["companion_bootstrap95"][0] > 0
            and row["companion_wins"] >= MIN_WINS
            and row["foreground_mean_gap"] >= -MAX_FOREGROUND_LOSS
            for row in comparisons["stable"].values()
        )
    )
    return {
        "comparisons": comparisons, "invalid": invalid, "stable_measured_load": stable_pressure,
        "predictions": predictions, "threshold_pass": passed,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("calibration", type=Path, help="Selected controls-only calibration.json")
    parser.add_argument("--smoke", action="store_true", help="One uncounted stable block")
    args = parser.parse_args()
    calibration = args.calibration.resolve()
    selected = json.loads(calibration.read_text())["selected"]
    if selected is None:
        parser.error("This calibration did not identify an eligible pressure setting")
    pressure = PressureSpec(**selected)
    p = Protocol(repeats=REPEATS)
    reader = build_reader(PG_BIN)
    document = PROJECT / "PRESSURE_PROTOCOL.md"
    run = new_run("pressure-smoke" if args.smoke else "pressure-pilot")
    print(f"Evidence directory: {run}", flush=True)
    (run / document.name).write_bytes(document.read_bytes())
    training = {workload: train(p, workload) for workload in WORKLOADS}
    write_json(run / "training.json", {key: value[0] for key, value in training.items()})
    sources = (
        "src/pressure_pilot.py", "src/pressure_trace.py", "src/pressure_controls.py",
        "src/pressure_load.py", "src/pressure_calibration.py", "src/scale_controls.py",
        "src/scale_challenge.py", "src/scale_pilot.py", "src/scale_fixture.py",
        "src/scale_wal.py", "src/pg_lab.py", "src/geode_lab.py", "src/pilot.py",
        "src/evidence.py", "src/study.py", "wal_reader/read_tail.c", "geode/GeodePilot.java",
        document.name,
    )
    write_json(run / "protocol.json", {
        "foreground": asdict(p), "pressure": asdict(pressure),
        "calibration_file": calibration.relative_to(PROJECT).as_posix(),
        "calibration_sha256": sha256(calibration.read_bytes()).hexdigest(),
        "calibration_observations_sha256": sha256(calibration.with_name("runs.json").read_bytes()).hexdigest(),
        "training_sha256": sha256((run / "training.json").read_bytes()).hexdigest(),
        "host": platform.platform(),
        "postgres": "18.7", "geode": "2.0.3", "smoke": args.smoke, "orders": ORDERS,
        "thresholds": {
            "min_companion_gain": MIN_COMPANION_GAIN, "min_wins": MIN_WINS,
            "max_foreground_loss": MAX_FOREGROUND_LOSS, "bootstrap_lower_min": 0.0,
        },
        "sha256": {name: sha256((PROJECT / name).read_bytes()).hexdigest() for name in sources},
        "reader_sha256": sha256(reader.read_bytes()).hexdigest(),
    })

    rows = []
    with GeodeCluster(GEODE_HOME, run / "runtime") as geode:
        for workload in WORKLOADS[:1] if args.smoke else WORKLOADS:
            learned, history = training[workload]
            for block, order in enumerate(ORDERS[:1] if args.smoke else ORDERS, 1):
                oracles = []
                for arm in order:
                    episode = run / f"{workload}-{block}-{arm}"
                    try:
                        row = recover_one(
                            geode, reader, p, pressure, run=episode, arm=arm, workload=workload,
                            block=block, epoch=len(rows) + 1, training=learned, history=history,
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
    write_json(run / "decision.json", score(rows, pressure))


if __name__ == "__main__":
    main()
