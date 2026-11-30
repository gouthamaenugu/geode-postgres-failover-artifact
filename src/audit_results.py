"""Regenerate the counted outcome from original answers and the SQL oracle."""

import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path


def load(path: Path):
    return json.loads(path.read_text())


def rescore(trial: Path, deadline: float, expected_count: int):
    oracle = load(trial / "sql-oracle.json")
    trace = []
    wrong = 0
    on_time = 0
    with (trial / "offered-reads.csv").open(newline="") as stream:
        for answer in csv.DictReader(stream):
            key = answer["key"]
            offset = float(answer["arrived_s"])
            trace.append((key, offset))
            if not answer["completed_s"]:
                if answer["value_json"] or answer["exact_answer"]:
                    raise ValueError(f"Incomplete answer had a recorded value: {trial}")
                continue
            observed = json.loads(answer["value_json"])
            correct = observed == oracle[key]
            if correct != (answer["exact_answer"] == "True"):
                raise ValueError(f"Wrong equality label: {trial}, key {key}")
            wrong += not correct
            on_time += correct and float(answer["completed_s"]) <= offset + deadline
    if len(trace) != expected_count:
        raise ValueError(f"Wrong offered-read count: {trial}")
    return trace, wrong, on_time


def audit(root: Path) -> dict:
    protocol = load(root / "frozen-protocol.json")
    published = load(root / "result.json")
    settings = protocol["settings"]
    expected_count = round(settings["offers_per_second"] * settings["window_s"])
    if protocol["instrumentation_only"]:
        raise ValueError("Pass a counted pilot directory")
    groups = defaultdict(lambda: {"on_time": 0, "offered": 0, "wrong": 0})
    expected_arms = {"summary", "page", "row"}
    for workload in ("stable", "shared-page"):
        for index in range(1, protocol["repeats"] + 1):
            common_trace = None
            for arm in sorted(expected_arms):
                trial = root / f"{workload}-{index}-{arm}"
                trace, wrong, on_time = rescore(trial, settings["deadline_s"], expected_count)
                if common_trace is not None and common_trace != trace:
                    raise ValueError(f"Arms received different offered traces: {workload}-{index}")
                common_trace = trace
                metrics = load(trial / "metrics.json")
                if (metrics["wrong"], metrics["on_time"], metrics["offered"]) != (wrong, on_time, len(trace)):
                    raise ValueError(f"Published metrics differ from the raw answers: {trial}")
                group = groups[(workload, arm)]
                group["on_time"] += on_time
                group["offered"] += len(trace)
                group["wrong"] += wrong
    expected_episodes = 2 * protocol["repeats"] * len(expected_arms)
    if len(published["performance"]) != expected_episodes:
        raise ValueError("Unexpected number of counted episodes")
    return {
        "episodes": expected_episodes,
        "wrong": sum(group["wrong"] for group in groups.values()),
        "offered": sum(group["offered"] for group in groups.values()),
        "groups": {
            f"{workload}/{arm}": {**group, "fraction": group["on_time"] / group["offered"]}
            for (workload, arm), group in groups.items()
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    print(json.dumps(audit(parser.parse_args().run), indent=2, sort_keys=True))
