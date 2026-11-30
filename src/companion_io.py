"""Run paired SQL-first failovers with four concurrent cold SQL readers."""
import argparse
from dataclasses import asdict, replace
from hashlib import sha256
import shutil

from companion_workload import Companion
from hybrid_recovery import (GEODE_HOME, PG_BIN, PROJECT, Protocol, RecordedCluster,
                             build_reader, keys_for, new_run, trial, write_json)


def main(smoke):
    run = new_run("companion-io-smoke" if smoke else "companion-io")
    print(run, flush=True)
    protocol = replace(Protocol(), batch_hold_s=.012)
    keys = keys_for("cold", protocol.resident_keys)
    reader = build_reader(PG_BIN)
    hashes = {}
    for path in [*sorted((PROJECT / "src").glob("*.py")), PROJECT / "COMPANION_IO_PROTOCOL.md",
                 PROJECT / "geode/GeodePilot.java", PROJECT / "wal_reader/read_tail.c"]:
        name = path.relative_to(PROJECT)
        copy = run / "frozen-source" / name
        copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, copy)
        hashes[str(name)] = sha256(copy.read_bytes()).hexdigest()
    orders = {str(b): (["demand", "hybrid"] if b % 2 else ["hybrid", "demand"])
              for b in ([800] if smoke else range(801, 807))}
    write_json(run / "protocol.json", {"parameters": asdict(protocol), "keys": keys, "orders": orders,
                                      "smoke": smoke, "source_sha256": hashes})
    epoch = 0
    with RecordedCluster(GEODE_HOME, run / "runtime") as geode:
        for b, arms in orders.items():
            for arm in arms:
                epoch += 1
                trial(run / f"{b}-{arm}", geode, reader, protocol, arm, int(b), epoch, keys,
                      companion=Companion(int(b)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group(required=True)
    options.add_argument("--smoke", action="store_true")
    options.add_argument("--counted", action="store_true")
    main(parser.parse_args().smoke)
