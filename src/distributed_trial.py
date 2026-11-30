"""Run the preregistered two-host Linux failover comparison."""
import argparse
from dataclasses import asdict, replace
from functools import partial
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
import traceback

from distributed_companion import FixedCompanion
from distributed_lab import DistributedLab
from hybrid_recovery import GEODE_HOME, PG_BIN, PROJECT, Protocol, RecordedCluster, build_reader, keys_for, new_run, trial, write_json
from linux_budget import Budget


def parameters():
    return replace(Protocol(), duration_s=8., batch_hold_s=.012)


def schedule(smoke):
    return {str(b): (["demand", "hybrid"] if b % 2 else ["hybrid", "demand"])
            for b in ([920] if smoke else range(921, 927))}


def freeze(run, smoke, args):
    source = [*sorted((PROJECT / "src").glob("*.py")), PROJECT / "DISTRIBUTED_TRIAL_PROTOCOL.md",
              PROJECT / "scripts/run_distributed.sh", PROJECT / "geode/GeodePilot.java",
              PROJECT / "wal_reader/read_tail.c", PROJECT / "requirements.txt"]
    hashes = {}
    for file in source:
        rel = file.relative_to(PROJECT)
        dest = run / "frozen-source" / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(file, dest)
        hashes[str(rel)] = sha256(dest.read_bytes()).hexdigest()
    write_json(run / "protocol.json", {"smoke": smoke, "orders": schedule(smoke),
               "parameters": asdict(parameters()), "source_sha256": hashes,
               "primary": args.primary, "winner": args.winner})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--smoke", action="store_true")
    modes.add_argument("--counted", action="store_true")
    parser.add_argument("--primary", default="192.0.2.10")
    parser.add_argument("--winner", default="192.0.2.11")
    parser.add_argument("--alias", default="study-primary")
    args = parser.parse_args()
    run = new_run("distributed-linux-smoke" if args.smoke else "distributed-linux")
    print(f"Evidence directory {run}", flush=True)
    freeze(run, args.smoke, args)
    budget = Budget(run)
    try:
        calibration = budget.calibrate(run)
        write_json(run / "calibration.json", calibration)
        if not calibration["valid"]:
            raise RuntimeError("Independent storage calibration failed")
        print("Verified storage bandwidth limit", calibration["cap_Bps"], flush=True)
        lab = partial(DistributedLab, primary=args.primary, winner=args.winner, alias=args.alias, budget=budget)
        protocol = parameters()
        keys = keys_for("cold", protocol.resident_keys)
        reader = build_reader(PG_BIN)
        epoch = 0
        failures = []
        with RecordedCluster(GEODE_HOME, run / "runtime", timeout=90) as geode:
            for block, arms in schedule(args.smoke).items():
                for arm in arms:
                    epoch += 1
                    path = run / f"{block}-{arm}"
                    try:
                        trial(path, geode, reader, protocol, arm, int(block), epoch, keys,
                              companion=FixedCompanion(int(block), budget), lab_factory=lab)
                    except Exception as error:
                        failures.append({"block": int(block), "arm": arm, "error": repr(error)})
                        (path / "failure.txt").write_text(traceback.format_exc())
                        write_json(run / "failures.json", failures)
                        if args.smoke:
                            raise
        if failures:
            raise RuntimeError(f"{len(failures)} counted episodes failed; consult failures.json")
        from score_distributed import analyze
        result = analyze(run)
        write_json(run / "decision.json", result)
        print(json.dumps({k: result[k] for k in ("pass", "qualified", "gates")}), flush=True)
    except BaseException:
        (run / "failure.txt").write_text(traceback.format_exc())
        raise
    finally:
        budget.disable()


if __name__ == "__main__":
    main()
