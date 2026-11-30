"""Run the four-arm cold failover batching experiment."""

from dataclasses import asdict, replace
from hashlib import sha256
from pathlib import Path
import shutil

from hybrid_recovery import (GEODE_HOME, PG_BIN, PROJECT, Protocol, RecordedCluster,
                             build_reader, keys_for, new_run, trial, write_json)

ARMS = {"A": ("demand", 4), "B": ("hybrid", 4), "C": ("demand", 12), "D": ("hybrid", 12)}
ORDERS = dict(zip(range(701, 705), ("ABDC", "BCAD", "CDBA", "DACB"), strict=True))
DOC = PROJECT / "BATCH_HOLD_PROTOCOL.md"


def main():
    run = new_run("batch-hold")
    keys = keys_for("cold", Protocol().resident_keys)
    reader = build_reader(PG_BIN)
    sources = [*sorted((PROJECT / "src").glob("*.py")), DOC, PROJECT / "geode/GeodePilot.java",
               PROJECT / "wal_reader/read_tail.c"]
    hashes = {}
    for path in sources:
        relative = path.relative_to(PROJECT)
        target = run / "frozen-source" / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
        hashes[str(relative)] = sha256(target.read_bytes()).hexdigest()
    write_json(run / "protocol.json", {"orders": ORDERS, "arms": ARMS, "parameters": asdict(Protocol()),
                                      "keys": keys, "source_sha256": hashes})
    print(run, flush=True)
    epoch = 0
    with RecordedCluster(GEODE_HOME, run / "runtime") as geode:
        for block, order in ORDERS.items():
            for code in order:
                arm, hold_ms = ARMS[code]
                protocol = replace(Protocol(), batch_hold_s=hold_ms / 1000)
                epoch += 1
                trial(run / f"{block}-{arm}{hold_ms}", geode, reader, protocol, arm, block, epoch, keys)
                print(f"Finished {block} {arm}{hold_ms}", flush=True)


if __name__ == "__main__":
    main()
