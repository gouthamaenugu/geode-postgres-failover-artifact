"""Regenerate the promoted-database capacity pilot from frozen, per-offer evidence."""

import argparse
from collections import Counter
import csv
from decimal import Decimal
from functools import lru_cache
import gzip
import hashlib
import json
import math
from pathlib import Path
import random
import statistics

from audit_challenge import stock_check
from audit_scale import (
    BUFFER_FIELDS, PROJECT, expected_oracle_value, load, parse_lsn, recover_changed_pages,
    require, sha256,
)


ARMS = ("summary", "hot", "bulk", "demand")
WORKLOADS = ("stable", "shift")
HISTORY_SEEDS = (82111, 82157, 82201, 82223)
HOLDOUT_SEED = 74900
BOOTSTRAP_SAMPLES = 10000
FOREGROUND_COUNTS = ("offered", "completed", "wrong", "on_time", "expired", "certified")
COMPANION_COUNTS = ("offered", "submitted", "completed", "wrong", "on_time", "expired",
                    "timeouts", "late_correct")


def integer_keys(workload: str, resident: int, count: int, seed: int, *, training: bool) -> list[int]:
    """Recreate the registered request distribution with independently typed keys."""
    catalog = list(range(1, resident + 1))
    random.Random(6107).shuffle(catalog)
    stable = workload == "stable"
    if not stable and not training:
        popular = catalog[:64] + catalog[128:192]
    else:
        popular = catalog[:128]
    popular_set = set(popular)
    remainder = [key for key in catalog if key not in popular_set]
    rng = random.Random(seed)
    rng.shuffle(remainder)
    cold = iter(remainder)
    cutoff = 0.90 if stable else (0.25 if training else 0.20)
    return [popular[rng.randrange(128)] if rng.random() < cutoff else next(cold)
            for _ in range(count)]


def training_reference(settings: dict, workload: str) -> tuple[dict, list[list[int]]]:
    """Rebuild rank and frontier cost without importing the treatment driver."""
    universe = settings["resident_keys"]
    offered = round(settings["duration_s"] * settings["offers_per_second"])
    past = [integer_keys(workload, universe, offered, seed, training=True)
            for seed in HISTORY_SEEDS]
    frequencies = Counter(key for trace in past for key in trace)
    rank = sorted(range(1, universe + 1), key=lambda key: (-frequencies[key], key))
    per_batch = round(settings["batch_hold_s"] * settings["offers_per_second"])
    costs = {}
    for size in (32, 64, 128, 256, 512):
        total = 0
        for trace in past:
            already = set(rank[:size])
            batch_with_miss = 0
            for start in range(0, len(trace), per_batch):
                fresh = set(trace[start:start + per_batch]) - already
                if fresh:
                    batch_with_miss += 1
                    already |= fresh
            total += len(already) + 8 * (1 + batch_with_miss)
        costs[str(size)] = total
    frontier = min((int(n) for n in costs), key=lambda n: (costs[str(n)], n))
    return {
        "history_seeds": list(HISTORY_SEEDS),
        "keys": [str(key) for key in rank[:frontier]],
        "frontier_size": frontier,
        "costs": costs,
        "prefetched_training_share": sum(frequencies[key] for key in rank[:frontier])
        / (offered * len(past)),
    }, past


@lru_cache(maxsize=None)
def companion_answers(work_units: int) -> tuple[int, ...]:
    # Direct finite aggregation avoids relying on the treatment's periodic oracle.
    return tuple(
        sum(((key * 131) % 4093 + phase) % 4093
            for key in range(1 + phase * 2039, 1 + phase * 2039 + work_units))
        for phase in range(17)
    )


def reference_offsets(settings: dict) -> list[float]:
    rate = settings["offers_per_second"]
    duration = settings["duration_s"]
    start = settings["start_offset_s"]
    low_rate = settings.get("low_offers_per_second", 0)
    if not low_rate:
        return [start + i / rate for i in range(round(rate * duration))]
    elapsed = Decimal(0)
    segments = [(Decimal(str(settings["burst_high_s"])), rate),
                (Decimal(str(settings["burst_low_s"])), low_rate)]
    stop = Decimal(str(duration))
    offsets = []
    while elapsed < stop:
        for length, segment_rate in segments:
            sampled = min(length, stop - elapsed)
            offsets.extend(start + float(elapsed + Decimal(i) / segment_rate)
                           for i in range(round(sampled * segment_rate)))
            elapsed += sampled
    return offsets


def audit_companion(path: Path, settings: dict, metadata: dict, *, preconnected: bool) -> dict:
    offsets = reference_offsets(settings)
    offered = len(offsets)
    expected = companion_answers(settings["work_units"])
    deadline = settings["deadline_s"]
    counts = dict.fromkeys(COMPANION_COUNTS, 0)
    latency = []
    submitted_lags = []
    last_finish = 0.0
    workers_seen = Counter()

    with path.open(newline="") as stream:
        for i, (row, planned) in enumerate(zip(csv.DictReader(stream), offsets, strict=True)):
            counts["offered"] += 1
            arrival = float(row["arrived_s"])
            worker = int(row["worker"])
            require(int(row["sequence"]) == i
                    and int(row["phase"]) == i % len(expected)
                    and math.isclose(arrival, planned, rel_tol=0, abs_tol=1e-12)
                    and int(row["expected"]) == expected[i % len(expected)]
                    and 0 <= worker < settings["workers"], "invalid companion offer identity")
            outcome = row["outcome"]
            if outcome == "expired":
                require(not any(row[field] for field in ("submitted_s", "finished_s", "answer")),
                        "an expired companion offer has an execution result")
                counts["expired"] += 1
                continue

            start, finish = float(row["submitted_s"]), float(row["finished_s"])
            require(math.isfinite(finish) and arrival <= start <= finish
                    and start <= arrival + deadline, "bad companion execution interval")
            last_finish = max(last_finish, finish)
            workers_seen[worker] += 1
            counts["submitted"] += 1
            submitted_lags.append(start - arrival)
            if outcome == "timeout":
                require(not row["answer"], "timed-out companion offer has a result")
                counts["timeouts"] += 1
                continue
            require(outcome == "returned", "unknown companion offer result")
            counts["completed"] += 1
            latency.append(finish - arrival)
            right = int(row["answer"]) == expected[i % len(expected)]
            on_time = right and finish <= arrival + deadline
            counts["wrong"] += not right
            counts["on_time"] += on_time
            counts["late_correct"] += right and not on_time

    require(counts["offered"] == metadata["offered"] == offered
            and counts["completed"] + counts["expired"] + counts["timeouts"] == offered,
            "companion denominator mismatch")
    require(all(metadata[key] == value for key, value in counts.items()),
            "companion counters disagree with the raw offers")

    sessions = metadata["sessions"]
    ids = {session["worker"] for session in sessions}
    require(len(sessions) == settings["workers"] and ids == set(range(settings["workers"]))
            and len({session["pid"] for session in sessions}) == len(sessions),
            "companion process census differs from frozen workers")
    cpu_deltas = []
    for session in sessions:
        ready = session["ready_s"]
        require(math.isfinite(ready)
                and (not preconnected or ready <= 0), "companion worker not ready before release")
        before, after = session["cpu_before_ns"], session["cpu_after_ns"]
        if before is not None and after is not None:
            require(len(before) == len(after) == 2
                    and all(0 <= a <= b for a, b in zip(before, after, strict=True)),
                    "companion CPU sample reset or invalid")
            cpu_deltas.append(sum(after) - sum(before))
    cpu_ns = sum(cpu_deltas)
    require(len(cpu_deltas) == metadata["measured_cpu_sessions"]
            and cpu_ns == metadata["sampled_cpu_ns"], "companion CPU total differs")
    median_latency = statistics.median(latency) if latency else None
    require(median_latency == metadata["median_returned_latency_s"],
            "companion median response latency differs")
    return {
        **counts,
        "sampled_cpu_ns": cpu_ns,
        "measured_cpu_sessions": len(cpu_deltas),
        "cpu_seconds_per_offered_second": cpu_ns / (1e9 * settings["duration_s"]),
        "last_returned_or_timed_out_s": last_finish,
        "return_latency_median_s": median_latency,
        "submit_lag_median_s": statistics.median(submitted_lags) if submitted_lags else None,
        "worker_submissions": dict(sorted(workers_seen.items())),
    }


def audit_promotion(episode: Path, metrics: dict, proof: dict, epoch: int) -> dict:
    promotion = metrics["promotion"]
    previous, history_lsn, _ = promotion["history"].split(maxsplit=2)
    cut = promotion["ancestor_end"]
    require(int(previous) == promotion["origin_tli"] < promotion["target_tli"]
            and parse_lsn(history_lsn) == promotion["fork_lsn"]
            and cut == min(promotion["replay_end"], promotion["fork_lsn"]),
            "promoted history and survivor cut differ")
    fault = metrics["fault"]
    require(metrics["floor"] <= metrics["anchor"] < cut
            and fault["required_items_cut"] <= fault["pre_fault_replay"] <= cut
            and fault["pre_fault_replay"] <= fault["pre_fault_receive"]
            and fault["writer"]["acknowledged"] > 0
            and 0 <= fault["writer"]["disconnect_s"] <= fault["promoted_s"],
            "fault telemetry does not identify the live survivor cut")
    require(0 < fault["primary_down_s"] <= fault["promoted_s"]
            <= metrics["companion_start_s"] <= metrics["ready_s"] <= metrics["write_ack_s"],
            "companion clock and foreground activation are out of order")
    phases = ("companion_connect_s", "preparation_s", "publish_s", "geode_query_s",
              "application_source_query_s")
    require(all(math.isfinite(metrics[key]) and metrics[key] >= 0 for key in phases)
            and metrics["companion_start_s"] + metrics["preparation_s"] + metrics["publish_s"]
            <= metrics["ready_s"] + 1e-8, "treatment costs exceed observed readiness interval")
    require((proof["epoch"], proof["origin"], proof["relation"], proof["floor"], proof["replay_end"])
            == (epoch, metrics["origin"], metrics["winner_relation"], metrics["floor"], cut)
            and metrics["proof_complete"] == proof["complete"],
            "published proof does not identify the promoted state")
    readiness = metrics["staging"]
    require(math.isfinite(readiness["closed_wait_s"]) and readiness["closed_wait_s"] >= 0
            and (metrics["arm"] == "summary" or not readiness["selected"]),
            "unexpected staged summary availability")
    changed = {}
    if metrics["arm"] == "summary" and proof["complete"]:
        require(metrics["proof_error"] is None, "complete proof has a recorded error")
        changed = recover_changed_pages(episode, metrics, proof)
    elif metrics["arm"] != "summary":
        require(not proof["complete"] and not proof["changed"]
                and metrics["tail_file_bytes"] is None and metrics["tail_lsn_bytes"] is None,
                "control consumed a Geode proof")
    return changed


def read_receipts(episode: Path, resident: int, proof: dict) -> dict[int, dict]:
    with gzip.open(episode / "receipts.json.gz", "rt", encoding="utf-8") as stream:
        receipts = {int(key): value for key, value in json.load(stream).items()}
    require(receipts.keys() == set(range(1, resident + 1))
            and len({row["block"] for row in receipts.values()}) == resident,
            "receipt population or page census mismatch")
    require(all(row["origin"] == proof["origin"] and row["relation"] == proof["relation"]
                and row["value"] == f"{key:08d}:original"
                for key, row in receipts.items()), "receipt identity or payload mismatch")
    return receipts


def eligible(key: int, receipts: dict[int, dict], proof: dict, changed: dict) -> bool:
    row = receipts[key]
    return (proof["complete"] and row["xmax"] == 0
            and proof["floor"] <= row["lo"] <= row["hi"] <= proof["replay_end"]
            and changed.get(str(row["block"]), 0) <= row["lo"])


def audit_prefetch(episode: Path, metrics: dict, resident: int, training: dict) -> set[int]:
    arm = metrics["arm"]
    prefetch = metrics["prefetch"]
    if arm not in ("hot", "bulk"):
        require(prefetch is None, "unexpected exact prefill")
        return set()
    if arm == "bulk":
        domain = set(range(1, resident + 1))
        sql = "SELECT id, value FROM items ORDER BY id"
    else:
        domain = set(map(int, training["keys"]))
        sql = "SELECT id, value FROM items WHERE id = ANY(%s) ORDER BY id"
    require(prefetch["prefetched_domain_keys"] == len(domain)
            and prefetch["prefetch_rows"] == sum(expected_oracle_value(key) is not None for key in domain)
            and prefetch["prefetch_queries"] == 1 and prefetch["prefetch_sql"] == sql
            and 0 <= prefetch["prefetch_s"] <= metrics["preparation_s"],
            "one-shot exact prefill provenance or cost mismatch")
    plan = load(episode / "sample-source-plan.json")[0]["Plan"]
    queue = [plan]
    items = []
    for node in queue:
        queue.extend(node.get("Plans", []))
        if node.get("Relation Name") == "items":
            items.append(node["Node Type"])
    require(bool(items), "sample prefill plan does not access the target relation")

    memo = {int(key): payload for key, payload in load(episode / "prefetched-memo.json").items()}
    require(memo.keys() == domain
            and all(value == expected_oracle_value(key) for key, value in memo.items()),
            "raw prefilled memo fails exact key or tombstone audit")
    return domain


def audit_foreground(episode: Path, settings: dict, metrics: dict, proof: dict,
                     receipts: dict[int, dict], changed: dict, prefetched: set[int]) -> dict:
    count = round(settings["offers_per_second"] * settings["duration_s"])
    keys = integer_keys(metrics["workload"], settings["resident_keys"], count,
                        HOLDOUT_SEED + metrics["block"], training=False)
    require(metrics["seed"] == HOLDOUT_SEED + metrics["block"]
            and metrics["seed"] not in HISTORY_SEEDS, "evaluation seed leaked into training")
    oracle = {int(key): value for key, value in load(episode / "oracle.json").items()}
    require(oracle.keys() == set(keys)
            and all(value == expected_oracle_value(key) for key, value in oracle.items()),
            "post-promotion SQL oracle differs from fixture or demanded keys")
    counts = dict.fromkeys(FOREGROUND_COUNTS, 0)
    used_source = set()
    demand_batches = set()
    geode_batches = set()
    routes = {}
    latency = []
    prefetched_answers = 0
    fixture_distinct = set()

    with (episode / "foreground.csv").open(newline="") as stream:
        for i, (row, key) in enumerate(zip(csv.DictReader(stream), keys, strict=True)):
            arrival = float(row["arrived_s"])
            require(int(row["key"]) == key and arrival == i / settings["offers_per_second"],
                    "foreground trace differs from held-out offers")
            counts["offered"] += 1
            route = row["path"]
            if not row["finished_s"]:
                require(route == "expired" and not row["value_json"], "bad foreground expiry")
                counts["expired"] += 1
                continue

            finish = float(row["finished_s"])
            require(math.isfinite(finish) and finish >= max(arrival, metrics["write_ack_s"]),
                    "foreground completion predates offer or recovery activation")
            value = json.loads(row["value_json"])
            exact = value == oracle[key]
            counts["completed"] += 1
            counts["wrong"] += not exact
            counts["on_time"] += exact and finish <= arrival + settings["deadline_s"]
            latency.append(finish - arrival)
            if key not in routes and metrics["arm"] == "summary" and proof["complete"]:
                geode_batches.add(finish)
            require(route == routes.setdefault(key, route), "memoized key changed route")
            if route == "certified":
                require(metrics["arm"] == "summary" and eligible(key, receipts, proof, changed)
                        and value == receipts[key]["value"],
                        "certified answer fails independent physical receipt gate")
                counts["certified"] += 1
            elif route == "source":
                if key in prefetched:
                    prefetched_answers += 1
                elif key not in used_source:
                    demand_batches.add(finish)
                used_source.add(key)
            else:
                require(False, "invalid foreground result route")
            fixture_distinct.add(key)

    require(counts["offered"] == count == counts["expired"] + counts["completed"]
            and all(metrics[key] == value for key, value in counts.items()),
            "foreground offer or answer counts differ from raw data")
    require(metrics["source_revalidation_keys"] == len(prefetched | used_source)
            and metrics["source_revalidation_queries"] == len(demand_batches)
            and metrics["region_queries"] == len(geode_batches),
            "observed source memo or query batches differ")
    return {
        **counts,
        "median_return_latency_s": statistics.median(latency) if latency else None,
        "distinct_consumed_source_keys": len(used_source),
        "distinct_demand_source_keys": len(used_source - prefetched),
        "distinct_completed_keys": len(fixture_distinct),
        "prefetch_served_offers": prefetched_answers,
        "demand_source_queries": len(demand_batches),
        "trace_sha256": hashlib.sha256(",".join(map(str, keys)).encode()).hexdigest(),
        "oracle_sha256": sha256(episode / "oracle.json"),
    }


def audit_forecast(metrics: dict, settings: dict, proof: dict, receipts: dict, changed: dict,
                   past: list[list[int]]) -> dict | None:
    claim = metrics["forecast"]
    if metrics["arm"] != "summary":
        require(claim is None, "a control emitted the Geode crossover forecast")
        return None
    skip = round(settings["offers_per_second"] * 0.25)
    distinct_fallbacks = [
        sum(not eligible(key, receipts, proof, changed) for key in set(trace[skip:]))
        for trace in past
    ]
    mean = statistics.mean(distinct_fallbacks)
    requests = mean * 4.65
    reference = {
        "trained_fallback_unique": distinct_fallbacks,
        "forecast_fallback_keys": mean,
        "forecast_buffer_requests": requests,
        "bulk_buffer_reference": 484,
        "predict_less_than_bulk": requests < 484,
    }
    require(claim == reference, "buffer crossover forecast does not follow frozen historical data")
    return reference


def audit_client_cpu(metrics: dict) -> dict:
    before, after = metrics["client_cpu_before"], metrics["client_cpu_after"]
    python_ns = after["python_ns"] - before["python_ns"]
    child_s = after["child_cpu_s"] - before["child_cpu_s"]
    require(python_ns >= 0 and math.isfinite(child_s) and child_s >= 0
            and before["java_cpu_ns"].keys() == after["java_cpu_ns"].keys(),
            "client CPU census changed or sample reset")
    java = {}
    for pid, prior in before["java_cpu_ns"].items():
        later = after["java_cpu_ns"][pid]
        if prior is None or later is None:
            java[pid] = None
            continue
        require(len(prior) == len(later) == 2
                and all(0 <= a <= b for a, b in zip(prior, later, strict=True)),
                "Geode runtime CPU sample reset")
        java[pid] = sum(later) - sum(prior)
    return {
        "python_cpu_ns": python_ns,
        "reaped_child_cpu_s": child_s,
        "java_cpu_ns_by_pid": java,
        "java_cpu_ns": None if None in java.values() else sum(java.values()),
    }


def audit_episode(episode: Path, metrics: dict, protocol: dict, epoch: int,
                  training: dict, past: list[list[int]]) -> dict:
    settings, pressure = protocol["foreground"], protocol["pressure"]
    resident = settings["resident_keys"]
    proof = load(episode / "published-proof.json")
    require(metrics["resident_keys"] == metrics["resident_pages"] == resident
            and metrics["facts_rows"] == pressure["work_units"] + 16 * 2039
            and metrics["source_page_queries"] == metrics["source_page_blocks"] == 0,
            "fixture residents, pressure facts or source query scope differs")
    changed = audit_promotion(episode, metrics, proof, epoch)
    receipts = read_receipts(episode, resident, proof)
    prefetched = audit_prefetch(episode, metrics, resident, training)
    foreground = audit_foreground(episode, settings, metrics, proof, receipts, changed, prefetched)
    companion = audit_companion(episode / "companion.csv", pressure,
                                metrics["companion"], preconnected=True)
    prediction = audit_forecast(metrics, settings, proof, receipts, changed, past)
    before, after = metrics["source_counters_before"], metrics["source_counters_after"]
    require(before.keys() == after.keys() and set(BUFFER_FIELDS) <= before.keys(),
            "target-buffer snapshot census differs")
    deltas = {key: after[key] - value for key, value in before.items()}
    require(all(value == metrics[key] and value >= 0 for key, value in deltas.items()),
            "derived target-buffer component differs")
    buffers = sum(deltas[key] for key in BUFFER_FIELDS)
    require(buffers == metrics["heap_index_block_requests"], "derived buffer total differs")
    source_cpu = metrics["foreground_source_cpu_ns"]
    require(source_cpu is None or source_cpu >= 0, "foreground backend CPU sample reset")
    invalid = (
        foreground["wrong"] > 0 or companion["wrong"] > 0
        or not metrics["durable_unrelated_write"] or not metrics["relation_preserved"]
        or companion["measured_cpu_sessions"] != pressure["workers"]
        or not metrics["staging"]["closed_ready"]
        or metrics["arm"] == "summary" and (
            not proof["complete"] or not metrics["staging"]["selected"] or not metrics["tail_lsn_bytes"]
        )
    )
    return {
        "arm": metrics["arm"], "workload": metrics["workload"], "block": metrics["block"],
        "origin": metrics["origin"], "system_identifier": metrics["system_identifier"],
        "foreground": foreground, "companion": companion, "prediction": prediction,
        "prefetch": metrics["prefetch"], "buffer_requests": buffers,
        "buffer_deltas": {key: deltas[key] for key in BUFFER_FIELDS},
        "foreground_source_cpu_ns": source_cpu, "client_cpu": audit_client_cpu(metrics),
        "tail_file_bytes": metrics["tail_file_bytes"],
        "prepare_s": metrics["preparation_s"], "companion_start_s": metrics["companion_start_s"],
        "ready_s": metrics["ready_s"], "write_ack_s": metrics["write_ack_s"],
        "geode_query_s": metrics["geode_query_s"],
        "source_query_s": metrics["application_source_query_s"], "invalid": invalid,
    }


def paired_bootstrap(values: list[float]) -> list[float]:
    # Draw matched block indices, never individual requests.
    generator = random.Random(8913)
    block_ids = tuple(range(len(values)))
    estimates = [
        statistics.mean(values[index] for index in generator.choices(block_ids, k=len(block_ids)))
        for _ in range(BOOTSTRAP_SAMPLES)
    ]
    estimates.sort()
    return [estimates[math.ceil(q * len(estimates)) - 1] for q in (0.025, 0.975)]


def compare(summary: list[dict], control: list[dict], claim: dict) -> dict:
    background_diff = []
    foreground_diff = []
    for left, right in zip(summary, control, strict=True):
        bg1, bg2 = left["companion"], right["companion"]
        fg1, fg2 = left["foreground"], right["foreground"]
        require(bg1["offered"] == bg2["offered"] and fg1["offered"] == fg2["offered"],
                "paired treatments have different offer denominators")
        background_diff.append(bg1["on_time"] / bg1["offered"] - bg2["on_time"] / bg2["offered"])
        foreground_diff.append((fg1["on_time"] - fg2["on_time"]) / fg1["offered"])
    audited = {
        "companion_paired_gap": background_diff,
        "companion_mean_gap": statistics.mean(background_diff),
        "companion_bootstrap95": paired_bootstrap(background_diff),
        "companion_wins": sum(gap > 0 for gap in background_diff),
        "foreground_paired_gap": foreground_diff,
        "foreground_mean_gap": statistics.mean(foreground_diff),
    }
    require(audited == claim, "reported paired comparison or block bootstrap differs")
    return audited


def aggregate(rows: list[dict], duration: float) -> dict:
    endpoints = {}
    for name, fields in (("foreground", FOREGROUND_COUNTS), ("companion", COMPANION_COUNTS)):
        totals = {key: sum(row[name][key] for row in rows) for key in fields}
        endpoints[name] = {
            **totals, "exact_on_time_fraction": totals["on_time"] / totals["offered"],
        }
    cpu_samples = [row["foreground_source_cpu_ns"] for row in rows
                   if row["foreground_source_cpu_ns"] is not None]
    java = [row["client_cpu"]["java_cpu_ns"] for row in rows
            if row["client_cpu"]["java_cpu_ns"] is not None]
    return {
        **endpoints,
        "median_java_cpu_ms": statistics.median(java) / 1e6 if java else None,
        "median_python_cpu_ms": statistics.median(
            row["client_cpu"]["python_cpu_ns"] for row in rows
        ) / 1e6,
        "median_child_cpu_ms": statistics.median(
            row["client_cpu"]["reaped_child_cpu_s"] for row in rows
        ) * 1000,
        "cpu_seconds_per_scheduled_second": statistics.mean(
            row["companion"]["sampled_cpu_ns"] for row in rows
        ) / (1e9 * duration),
        "source_buffer_requests": sum(row["buffer_requests"] for row in rows),
        "source_buffer_requests_read": sum(
            row["buffer_deltas"]["heap_blks_read"] + row["buffer_deltas"]["idx_blks_read"] for row in rows
        ),
        "source_backend_cpu_ms_median": statistics.median(cpu_samples) / 1e6 if cpu_samples else None,
        "source_queries_on_demand": sum(row["foreground"]["demand_source_queries"] for row in rows),
        "prefetch_served_offers": sum(row["foreground"]["prefetch_served_offers"] for row in rows),
        "median_ready_s": statistics.median(row["ready_s"] for row in rows),
        "median_preparation_s": statistics.median(row["prepare_s"] for row in rows),
        "median_geode_query_s": statistics.median(row["geode_query_s"] for row in rows),
    }


def audit_calibration(protocol: dict) -> dict:
    path = PROJECT / protocol["calibration_file"]
    attempts = path.with_name("runs.json")
    require(sha256(path) == protocol["calibration_sha256"]
            and sha256(attempts) == protocol["calibration_observations_sha256"],
            "selected calibration metadata differs from frozen inputs")
    calibration = load(path)
    require(calibration["selected"] == protocol["pressure"], "pressure point was not frozen")
    rows = load(attempts)
    require(calibration["attempts"] == len(rows), "calibration attempt count differs")
    audited = []
    for row in rows:
        source = attempts.parent / row["offers_file"]
        result = audit_companion(source, row["settings"], row, preconnected=True)
        fraction = result["on_time"] / result["offered"]
        require(row["fraction"] == fraction and math.isclose(
            row["average_cpu_cores"], result["cpu_seconds_per_offered_second"]
        ), "calibration pressure or CPU arithmetic differs")
        audited.append({
            "purpose": row["purpose"], "settings": row["settings"], "fraction": fraction,
            "raw_sha256": sha256(source), **result,
        })
    accepted = [
        row for row in audited if row["purpose"] == "confirm"
        and row["settings"] == protocol["pressure"]
    ]
    require(len(accepted) == 2 and len(audited) >= 4, "missing matched pressure confirmations")
    latest = max(index for index, row in enumerate(audited) if row == accepted[-1])
    preceding = audited[latest - 3:latest - 1]
    low_fraction = statistics.mean(row["fraction"] for row in preceding)
    high_fraction = statistics.mean(row["fraction"] for row in accepted)
    pressure_cores = statistics.mean(row["cpu_seconds_per_offered_second"] for row in accepted)
    require(all(row["purpose"] == "light" for row in preceding)
            and all(row["wrong"] == 0 and row["measured_cpu_sessions"] == row["settings"]["workers"]
                    for row in accepted + preceding)
            and low_fraction >= calibration["light_fraction_min"]
            and calibration["target_fraction_min"] <= high_fraction <= calibration["target_fraction_max"]
            and pressure_cores >= calibration["minimum_backend_cpu_cores"],
            "selected pressure schedule misses SQL-only qualification")
    return {
        "selected": calibration["selected"], "light_exact_on_time": low_fraction,
        "target_exact_on_time": high_fraction, "cpu_seconds_per_scheduled_second": pressure_cores,
        "raw_trials": audited,
    }


def audit(run: Path) -> dict:
    protocol = load(run / "protocol.json")
    thresholds = protocol["thresholds"]
    registered = {
        "min_companion_gain": 0.03, "min_wins": 6,
        "max_foreground_loss": 0.02, "bootstrap_lower_min": 0.0,
    }
    repeats = protocol["foreground"]["repeats"]
    require(not protocol["smoke"] and repeats == 8 and thresholds == registered,
            "counted predicate or gate differs from the protocol")
    for name, digest in protocol["sha256"].items():
        path = run / name if name == "PRESSURE_PROTOCOL.md" else PROJECT / name
        require(sha256(path) == digest, f"frozen file changed {name}")
    require(any(sha256(binary) == protocol["reader_sha256"]
                for binary in (PROJECT / ".tools" / "wal-reader").glob("pg18-read-tail-*")),
            "frozen reader executable is missing")
    training_path = run / "training.json"
    require(sha256(training_path) == protocol["training_sha256"], "training data changed")
    recorded_training = load(training_path)
    training = {workload: training_reference(protocol["foreground"], workload)
                for workload in WORKLOADS}
    require(recorded_training == {workload: value[0] for workload, value in training.items()},
            "SQL prefetch training outcome differs from historical-only costs")
    calibration = audit_calibration(protocol)

    orders = [[ARMS[(position + index) % 4] for position in (0, 1, 3, 2)]
              for index in range(repeats)]
    require(protocol["orders"] == orders, "order design differs from balanced failover blocks")
    planned = [(workload, i, arm) for workload in WORKLOADS
               for i, order in enumerate(orders, start=1) for arm in order]
    listed = load(run / "episodes.json")
    identities = [(row["workload"], row["block"], row["arm"]) for row in listed]
    require(identities == planned, "counted episodes are missing, duplicated, or out of sequence")
    episodes = {}
    for epoch, (record, identity) in enumerate(zip(listed, planned, strict=True), start=1):
        workload, block, arm = identity
        folder = run / f"{workload}-{block}-{arm}"
        require(load(folder / "metrics.json") == record,
                f"episode index or metrics file differs for {folder.name}")
        try:
            episodes[identity] = audit_episode(folder, record, protocol, epoch, *training[workload])
        except (KeyError, ValueError, TypeError, OSError) as error:
            raise ValueError(f"{folder.name} {error}") from error
    for key in ("origin", "system_identifier"):
        require(len({row[key] for row in episodes.values()}) == len(episodes),
                f"duplicate source lineage {key}")

    decision = load(run / "decision.json")
    comparisons = {}
    predictions = []
    groups = {}
    invalid = [list(identity) for identity, row in episodes.items() if row["invalid"]]
    for workload in WORKLOADS:
        peers = {arm: [episodes[workload, block, arm] for block in range(1, repeats + 1)]
                 for arm in ARMS}
        for block in range(1, repeats + 1):
            matched = [episodes[workload, block, arm]["foreground"] for arm in ARMS]
            require(all(len({row[key] for row in matched}) == 1
                        for key in ("trace_sha256", "oracle_sha256")),
                    "matched failovers differ in trace or target state")
        groups[workload] = {
            arm: aggregate(rows, protocol["pressure"]["duration_s"]) for arm, rows in peers.items()
        }
        comparisons[workload] = {
            arm: compare(peers["summary"], peers[arm], decision["comparisons"][workload][arm])
            for arm in ARMS if arm != "summary"
        }
        for summary, bulk in zip(peers["summary"], peers["bulk"], strict=True):
            predictions.append({
                "workload": workload, "block": summary["block"],
                "predict_less_than_bulk": summary["prediction"]["predict_less_than_bulk"],
                "measured_less_than_bulk": summary["buffer_requests"] < bulk["buffer_requests"],
                "forecast_buffer_requests": summary["prediction"]["forecast_buffer_requests"],
                "summary_buffer_requests": summary["buffer_requests"],
                "bulk_buffer_requests": bulk["buffer_requests"],
            })
    passed = not invalid and all(
        row["companion_mean_gap"] >= thresholds["min_companion_gain"]
        and row["companion_wins"] >= thresholds["min_wins"]
        and row["companion_bootstrap95"][0] > thresholds["bootstrap_lower_min"]
        and row["foreground_mean_gap"] >= -thresholds["max_foreground_loss"]
        for row in comparisons["stable"].values()
    )
    require(invalid == decision["invalid"] and passed == decision["threshold_pass"]
            and predictions == decision["predictions"], "gate or buffer forecast differs from actor")
    for arm, row in groups["stable"].items():
        measured = decision["stable_measured_load"][arm]
        require(measured["on_time_fraction"] == row["companion"]["exact_on_time_fraction"]
                and measured["theoretical_max_gain"] == 1 - measured["on_time_fraction"]
                and math.isclose(row["cpu_seconds_per_scheduled_second"],
                                 measured["cpu_seconds_per_scheduled_second"]),
                "stable workload pressure accounting differs")
    native = []
    for workload in WORKLOADS:
        sample = run / f"{workload}-1-summary"
        if load(sample / "published-proof.json")["complete"]:
            native.append(stock_check(sample))
    return {
        "protocol_sha256": sha256(run / "protocol.json"),
        "actor_decision_sha256": sha256(run / "decision.json"),
        "audit_code_sha256": sha256(Path(__file__)),
        "audit_dependency_sha256": {name: sha256(Path(__file__).with_name(name))
                                    for name in ("audit_scale.py", "audit_challenge.py")},
        "episodes_verified": len(episodes), "capacity_gate_passed": passed,
        "invalid_episodes": invalid, "calibration": calibration, "training": recorded_training,
        "groups": groups, "comparisons": comparisons, "predictions": predictions,
        "correct_prediction_blocks": sum(row["predict_less_than_bulk"]
                                         == row["measured_less_than_bulk"] for row in predictions),
        "native_spot_checks": native, "episodes": list(episodes.values()),
        "scope": (
            "Independent rescore from all offers, independently derived answers and frozen paired "
            "orders in a colocated physical-replication pilot. Companion backend CPU covers the "
            "executed SQL and its drain, normalized by the scheduled window. Foreground CPU "
            "samples one source backend. Client CPU covers driver threads, running Geode JVMs, "
            "and reaped child deltas across the co-run. These are process counter scopes rather "
            "than a full-machine CPU total. Target buffer requests include hits. The exact prefill "
            "plan is a separately recorded sample and the memo is checked on its complete domain."
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    args = parser.parse_args()
    run = args.run.resolve()
    rescore = audit(run)
    path = run / "independent-audit.json"
    path.write_text(json.dumps(rescore, indent=2, sort_keys=True) + "\n")
    print(f"Verified {rescore['episodes_verified']} episodes. Capacity gate {rescore['capacity_gate_passed']}. {path}")


if __name__ == "__main__":
    main()
