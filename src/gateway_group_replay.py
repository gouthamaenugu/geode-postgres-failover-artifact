"""Replay identical keys and proof with original or combined Geode submissions."""

import argparse
import gzip
from hashlib import sha256
import json
from pathlib import Path
from statistics import mean
import time
from types import SimpleNamespace

from geode_lab import GeodeCluster
from matched_serving import load, put_batches
from recovery_resource import delta, snapshot
from study import GEODE_HOME, PROJECT, new_run, write_json

DOC = PROJECT / "GATEWAY_REPLAY_PROTOCOL.md"


def comparable(rows):
    return {key: {k: v for k, v in row.items() if k != "member"} for key, row in rows.items()}


def replay(geode, batches, epoch):
    answers = {}
    for batch in batches:
        reply = geode.query(batch, epoch)
        if set(reply) != set(batch) or any(not row.get("member") for row in reply.values()):
            raise ValueError("Incomplete owner response")
        answers.update(reply)
    return answers


def measure(geode, batches, epoch, expected):
    empty_lab = SimpleNamespace(started=[])
    before = snapshot(geode, empty_lab)
    started = time.perf_counter()
    answers = replay(geode, batches, epoch)
    seconds = time.perf_counter() - started
    after = snapshot(geode, empty_lab)
    usage = delta(before, after)["groups"]["geode"]
    if not usage["complete"] or usage["matched_processes"] != 4:
        raise ValueError("Incomplete JVM process census")
    return {"before": before, "after": after, "elapsed_s": seconds, "cpu_ns": usage["cpu_ns"],
            "calls": len(batches), "answers": answers, "exact": comparable(answers) == expected}


def main(source):
    run = new_run("gateway-group-replay")
    inputs = {}
    for block in range(701, 705):
        folder = source / f"{block}-hybrid4"
        inputs[str(block)] = {name: sha256((folder / name).read_bytes()).hexdigest()
                              for name in ("serving.json", "receipts.json.gz", "background.json")}
    recorded = [DOC, Path(__file__), PROJECT / "geode/GeodePilot.java",
                *(PROJECT / "src" / name for name in ("geode_lab.py","matched_serving.py","recovery_resource.py","study.py"))]
    for path in recorded:
        target = run / "frozen-source" / path.relative_to(PROJECT)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(path.read_bytes())
    write_json(run / "inputs.json", {"source": source.name, "sha256": inputs})
    print(run, flush=True)
    result = []
    with GeodeCluster(GEODE_HOME, run / "runtime") as geode:
        for block in range(701, 705):
            folder = source / f"{block}-hybrid4"
            with gzip.open(folder / "receipts.json.gz", "rt") as stream:
                put_batches(geode, json.load(stream))
            proof = load(folder / "background.json")["result"]["proof"]
            geode.install(proof)
            records = load(folder / "serving.json")["geode"]
            calls = [record["keys"] for record in records]
            merged = [sum(calls[i:i + 3], []) for i in range(0, len(calls), 3)]
            expected = comparable({key: value for record in records for key, value in record["result"].items()})
            if len(expected) != sum(map(len, calls)):
                raise ValueError("First-key submissions repeat a key")
            variants = {"A": calls, "B": merged}
            order = "ABBA" if block % 2 else "BAAB"
            warm_exact = []
            for code in order[:2]:
                warm_exact.append(comparable(replay(geode, variants[code], proof["epoch"])) == expected)
            passes = []
            for code in order:
                passes.append({"code": code, **measure(geode, variants[code], proof["epoch"], expected)})
            means = {code: mean(p["cpu_ns"] for p in passes if p["code"] == code) for code in variants}
            outcome = {"block": block, "keys": len(expected), "original_calls": len(calls),
                       "combined_calls": len(merged), "mean_jvm_cpu_ns": means,
                       "saving": 1 - means["B"] / means["A"],
                       "exact": all(warm_exact) and all(p["exact"] for p in passes)}
            write_json(run / f"{block}.json", {"passes": passes, "warm_exact": warm_exact, **outcome})
            result.append(outcome)
    savings = [row["saving"] for row in result]
    passed = all(row["exact"] for row in result) and mean(savings) >= .2 and sum(s > 0 for s in savings) >= 3
    write_json(run / "decision.json", {"blocks": result, "mean_saving": mean(savings), "pass": passed})
    print(f"Same-proof grouping: {mean(savings):.1%} mean CPU savings, pass={passed}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    main(parser.parse_args().source.resolve())
