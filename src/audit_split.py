"""Independently verify retained evidence from the split capacity driver."""

import argparse
import hashlib
import json
import math
from pathlib import Path
import statistics
import tarfile

from audit_challenge import stock_check
from audit_pressure import (
    ARMS, WORKLOADS, aggregate, audit_companion, audit_episode, compare,
    training_reference,
)
from audit_scale import PROJECT, load, require, sha256


THRESHOLDS = {
    "min_companion_gain": 0.03, "min_wins": 6, "max_foreground_loss": 0.02,
    "bootstrap_lower_min": 0.0,
}


def archive_check(episode: Path) -> str:
    """Check that inspected native files came from the retained source export."""
    archive = episode / "native-evidence.tar.gz"
    names = set()
    runtime = (episode / "runtime").resolve()
    with tarfile.open(archive, mode="r:gz") as bundle:
        for item in bundle:
            target = (runtime / item.name).resolve()
            require(target.is_relative_to(runtime) and item.isfile() and item.name not in names,
                    f"unexpected native archive member {item.name}")
            names.add(item.name)
            digest = hashlib.sha256()
            with bundle.extractfile(item) as source:
                for chunk in iter(lambda: source.read(1024 * 1024), b""):
                    digest.update(chunk)
            require(target.is_file() and sha256(target) == digest.hexdigest(),
                    f"extracted native evidence differs for {item.name}")
    require({"primary.log", "standby.log", "companion.csv"} <= names,
            "native process or companion evidence is missing")
    require(sha256(episode / "companion.csv") == sha256(runtime / "companion.csv"),
            "raw companion trace differs from the source export")
    return sha256(archive)


def audit_calibration(run: Path, protocol: dict, raw_dir: Path | None) -> dict:
    chosen = run / "source-calibration.json"
    attempts = run / "source-calibration-runs.json"
    require(sha256(chosen) == protocol["calibration_sha256"]
            and sha256(attempts) == protocol["calibration_observations_sha256"],
            "frozen calibration metadata changed")
    summary, rows = load(chosen), load(attempts)
    require(summary["selected"] == protocol["pressure"] and summary["attempts"] == len(rows),
            "selected source profile is not frozen or the trial census differs")
    light = [row for row in rows if row["purpose"] == "light"]
    confirms = [row for row in rows if row["purpose"] == "confirm"
                and row["settings"] == protocol["pressure"]][-2:]
    require(len(confirms) == summary["required_confirmations"] == len(light) == 2,
            "missing light-load or matched confirmation trials")
    verified = []
    for row in rows:
        fraction = row["on_time"] / row["offered"]
        cpu = row["sampled_cpu_ns"] / (1e9 * row["settings"]["duration_s"])
        require(fraction == row["fraction"]
                and math.isclose(cpu, row["cpu_per_scheduled_second"]),
                "calibration counters disagree")
        if raw_dir is None:
            continue
        name = row["offers_file"]
        require(Path(name).name == name, "invalid raw calibration path")
        record = raw_dir / name
        result = audit_companion(record, row["settings"], row, preconnected=True)
        verified.append({"file": name, "sha256": sha256(record), **result})
    for row in light + confirms:
        require(row["wrong"] == 0 and row["measured_cpu_sessions"] == row["settings"]["workers"],
                "selected calibration trial has an invalid oracle or worker census")
    lower, upper = summary["target_fraction"]
    require(all(row["fraction"] >= summary["light_floor"] for row in light)
            and all(lower <= row["fraction"] <= upper
                    and row["cpu_per_scheduled_second"] >= summary["min_cpu_per_scheduled_second"]
                    for row in confirms), "source profile did not qualify")
    rate = statistics.mean(row["fraction"] for row in confirms)
    require(rate == summary["confirm_average_ontime"], "confirmation mean differs")
    return {
        "policy": summary, "raw_trials_verified": len(verified), "raw_trials": verified,
        "light_exact_on_time": statistics.mean(row["fraction"] for row in light),
        "confirmation_exact_on_time": rate,
        "confirmation_cpu_per_scheduled_second": statistics.mean(
            row["cpu_per_scheduled_second"] for row in confirms
        ),
    }


def verify_transport(episode: Path, metrics: dict, protocol: dict) -> dict:
    source = metrics["source"]
    require(source["hostname"] != protocol["driver_hostname"],
            "source and driver reported the same hostname")
    require(source["platform"].startswith("Linux"), "expected a Linux PostgreSQL source")
    latency = metrics["source_sql_rtt_s"]
    require(len(latency) == 12 and all(math.isfinite(delay) and delay > 0 for delay in latency),
            "missing or invalid pre-episode SQL RTT sample")
    before, after = metrics["foreground_source_cpu_before_ns"], metrics["foreground_source_cpu_after_ns"]
    if before is None or after is None:
        require(metrics["foreground_source_cpu_ns"] is None, "invented backend CPU delta")
    else:
        require(len(before) == len(after) == 2
                and all(0 <= a <= b for a, b in zip(before, after, strict=True))
                and sum(after) - sum(before) == metrics["foreground_source_cpu_ns"],
                "source-only CPU delta differs")
    rtt = metrics["companion_release_rtt_s"]
    source_released = metrics["companion_source_monotonic_s"]
    require(math.isfinite(rtt) and rtt >= 0 and math.isfinite(source_released) and source_released > 0
            and metrics["companion_start_s"] + rtt + metrics["preparation_s"] + metrics["publish_s"]
            <= metrics["ready_s"] + 1e-8, "release acknowledgement overlaps treatment preparation")
    archive = archive_check(episode)
    transport = metrics["transport"]
    allowed = {"ssh-loopback", "private-tcp"} if protocol["rehearsal"] else {"private-tcp"}
    require(transport in allowed, "SQL transport differs from registered topology")
    return {"source": source, "transport": transport, "sql_rtt_median_s": statistics.median(latency),
            "release_ack_s": rtt, "native_archive_sha256": archive}


def verify_scope(protocol: dict, calibration: dict, topology_rows: list[dict]) -> dict:
    sources = {json.dumps(row["source"], sort_keys=True) for row in topology_rows}
    require(len(sources) == 1 and len({row["transport"] for row in topology_rows}) == 1,
            "source runtime identity, WAL reader or SQL transport changed")
    source = topology_rows[0]["source"]
    settings = calibration["policy"]
    effective = len(source["cpu_affinity"]) if source["cpu_affinity"] is not None else source["cpus"]
    require(settings["source_available_cpus"] == effective
            and settings["source_hostname"] == source["hostname"]
            and settings["source_platform"] == source["platform"],
            "source identity differs from the calibration")
    placement = protocol["placement"]
    if protocol["rehearsal"]:
        require(placement is None, "rehearsal unexpectedly claims physical placement")
    else:
        source_record, driver_record = placement["source"], placement["driver"]
        require(bool(placement["evidence"])
                and source_record["hostname"] == source["hostname"] == settings["source_hostname"]
                and driver_record["hostname"] == protocol["driver_hostname"]
                and source_record["placement_id"] and driver_record["placement_id"]
                and source_record["placement_id"] != driver_record["placement_id"],
                "supplied placement record does not bind distinct source and driver domains")
    return {
        "rehearsal": protocol["rehearsal"], "source": source, "driver": protocol["driver_hostname"],
        "driver_platform": protocol["driver_platform"], "supplied_placement": placement,
        "placement_scope": ("rehearsal on shared physical hardware" if protocol["rehearsal"] else
                            "record and endpoint consistency checked; provider placement attestation external"),
    }


def audit(run: Path, raw_calibration_dir: Path | None = None) -> dict:
    protocol, decision = load(run / "protocol.json"), load(run / "decision.json")
    rehearsing = protocol["rehearsal"]
    require(rehearsing == protocol["smoke"] == decision["rehearsal"]
            and protocol["thresholds"] == THRESHOLDS and protocol["foreground"]["repeats"] == 8,
            "protocol role, repeat count or gate differs")
    for name, digest in protocol["sha256"].items():
        path = run / name if name == "SPLIT_PROTOCOL.md" else PROJECT / name
        require(sha256(path) == digest, f"frozen input changed: {name}")
    if raw_calibration_dir is None and (run / "source-calibration").is_dir():
        raw_calibration_dir = run / "source-calibration"
    require(rehearsing or raw_calibration_dir is not None,
            "counted audit requires raw source-calibration offers")
    calibration = audit_calibration(run, protocol, raw_calibration_dir)
    training = {workload: training_reference(protocol["foreground"], workload)
                for workload in WORKLOADS}
    training_path = run / "training.json"
    require(sha256(training_path) == protocol["training_sha256"]
            and load(training_path) == {k: value[0] for k, value in training.items()},
            "prefetch training cohort changed")

    orders = [[ARMS[(position + i) % 4] for position in (0, 1, 3, 2)] for i in range(8)]
    require(orders == protocol["orders"], "Williams order changed")
    workloads, repeats = WORKLOADS[:1] if rehearsing else WORKLOADS, 1 if rehearsing else 8
    planned = [(workload, i, arm) for workload in workloads
               for i, order in enumerate(orders[:repeats], start=1) for arm in order]
    listed = load(run / "episodes.json")
    identities = [(row["workload"], row["block"], row["arm"]) for row in listed]
    require(identities == planned, "missing, duplicate or out-of-order matched episodes")

    episodes, topology = {}, []
    for epoch, (record, identity) in enumerate(zip(listed, planned, strict=True), start=1):
        workload, block, arm = identity
        folder = run / f"{workload}-{block}-{arm}"
        require(load(folder / "metrics.json") == record, f"{folder.name} index differs")
        try:
            episodes[identity] = audit_episode(folder, record, protocol, epoch, *training[workload])
            topology.append(verify_transport(folder, record, protocol))
        except (OSError, KeyError, TypeError, ValueError) as error:
            raise ValueError(f"{folder.name}: {error}") from error
    for key in ("origin", "system_identifier"):
        require(len({row[key] for row in episodes.values()}) == len(episodes),
                f"duplicate source lineage {key}")
    scope = verify_scope(protocol, calibration, topology)

    groups, comparisons, predictions = {}, {}, []
    for workload in workloads:
        by_arm = {arm: [episodes[workload, block, arm] for block in range(1, repeats + 1)]
                  for arm in ARMS}
        for block in range(1, repeats + 1):
            matched = [episodes[workload, block, arm]["foreground"] for arm in ARMS]
            require(all(len({row[key] for row in matched}) == 1
                        for key in ("trace_sha256", "oracle_sha256")),
                    "matched arms differ in fixed foreground trace or target state")
        groups[workload] = {arm: aggregate(rows, protocol["pressure"]["duration_s"])
                            for arm, rows in by_arm.items()}
        comparisons[workload] = {
            arm: compare(by_arm["summary"], by_arm[arm], decision["comparisons"][workload][arm])
            for arm in ARMS if arm != "summary"
        }
        for summary, bulk in zip(by_arm["summary"], by_arm["bulk"], strict=True):
            prediction = summary["prediction"]
            predictions.append({
                "workload": workload, "block": summary["block"],
                "predict_less_than_bulk": prediction["predict_less_than_bulk"],
                "measured_less_than_bulk": summary["buffer_requests"] < bulk["buffer_requests"],
                "forecast_buffer_requests": prediction["forecast_buffer_requests"],
                "summary_buffer_requests": summary["buffer_requests"],
                "bulk_buffer_requests": bulk["buffer_requests"],
            })

    invalid = [list(identity) for identity, row in episodes.items() if row["invalid"]]
    passed = not rehearsing and not invalid and all(
        row["companion_mean_gap"] >= THRESHOLDS["min_companion_gain"]
        and row["companion_wins"] >= THRESHOLDS["min_wins"]
        and row["companion_bootstrap95"][0] > THRESHOLDS["bootstrap_lower_min"]
        and row["foreground_mean_gap"] >= -THRESHOLDS["max_foreground_loss"]
        for row in comparisons["stable"].values()
    )
    require(invalid == decision["invalid"] and passed == decision["threshold_pass"]
            and predictions == decision["predictions"], "reported gate or buffer forecast differs")
    for arm, row in groups["stable"].items():
        measured = decision["stable_measured_load"][arm]
        companion = row["companion"]["exact_on_time_fraction"]
        require(measured["on_time_fraction"] == companion
                and measured["theoretical_max_gain"] == 1 - companion
                and math.isclose(row["cpu_seconds_per_scheduled_second"],
                                 measured["cpu_seconds_per_scheduled_second"]),
                "stable workload pressure accounting differs")
    native = [stock_check(run / f"{workload}-1-summary") for workload in workloads
              if load(run / f"{workload}-1-summary" / "published-proof.json")["complete"]]
    return {
        "protocol_sha256": sha256(run / "protocol.json"),
        "actor_decision_sha256": sha256(run / "decision.json"),
        "audit_code_sha256": sha256(Path(__file__)),
        "audit_dependency_sha256": {name: sha256(Path(__file__).with_name(name))
                                    for name in ("audit_pressure.py", "audit_scale.py", "audit_challenge.py")},
        "episodes_verified": len(episodes), "capacity_gate_passed": passed,
        "topology": scope, "episode_transport": topology, "invalid_episodes": invalid,
        "calibration": calibration, "groups": groups, "comparisons": comparisons,
        "predictions": predictions, "native_spot_checks": native, "episodes": list(episodes.values()),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--calibration-dir", type=Path, help="Source calibration directory with raw CSVs")
    args = parser.parse_args()
    result = audit(args.run.resolve(), args.calibration_dir)
    output = args.run / "independent-audit.json"
    output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(f"Verified {result['episodes_verified']} episodes. Capacity gate {result['capacity_gate_passed']}. {output}")


if __name__ == "__main__":
    main()
