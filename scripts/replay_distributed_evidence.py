"""Independently reconcile promoted timeline history and published page bounds."""
import argparse
import json
from pathlib import Path
from random import Random
import sys


def audit(run):
    # Reuse the earlier independent record-chain checker in the frozen run.
    sys.path.insert(0, str(run / "frozen-source/src"))
    from audit_natural_recovery import extract_capture, parse_lsn, require

    def load(path):
        return json.loads(path.read_text())

    design = load(run / "protocol.json")
    counts = {"history_records": 0, "reconstructed_proofs": 0, "exact_tail_records": 0}
    for block, arms in design["orders"].items():
        for arm in arms:
            folder = run / f"{block}-{arm}"
            metrics = load(folder / "metrics.json")
            promotion, fault = metrics["promotion"], metrics["fault"]
            history = [line.split(None, 2) for line in promotion["history"].splitlines()
                       if line.strip() and not line.lstrip().startswith("#")]
            parent, fork, *_ = history[-1]
            timeline, cut = int(parent), parse_lsn(fork)
            require(timeline == promotion["origin_tli"] == promotion["target_tli"] - 1
                    and cut == promotion["ancestor_end"] == promotion["fork_lsn"] == promotion["replay_end"],
                    "promoted history disagrees with reported cut")
            require(fault["delay_s"] == Random(604_000 + int(block)).uniform(.027, .081)
                    and fault["required_items_cut"] <= fault["pre_fault_replay"] <= fault["pre_fault_receive"]
                    and fault["pre_fault_replay"] <= cut, "fault dwell or pre-fault receive/replay bounds differ")
            counts["history_records"] += 1
            if arm == "demand":
                continue
            bg = load(folder / "background.json")
            binding = bg["binding"]
            result = bg["result"]
            attempts = load(folder / "decoded-attempts.json")
            proof = result["proof"]
            if not proof["complete"]:
                require(not proof["changed"] and result["published_s"] is None, "incomplete proof published")
                continue
            accepted = [a for a in attempts if not a.get("error")]
            require(len(accepted) == 1 and accepted[0]["route"] == result["route"], "accepted decode differs")
            route = result["route"]
            frontier = binding["floor"]
            changed = {}
            if route == "staged":
                for old_tli, start, end in bg["staging"]["selected"]:
                    matches = [s for s in bg["summaries"]
                               if (s["tli"],s["start"],s["end"]) == (old_tli,start,end)]
                    require(old_tli == timeline and start <= frontier < end <= cut and len(matches) == 1,
                            "observed summary chain does not cover its declared interval")
                    for entry in matches[0]["contents"]:
                        if entry["relation"] == binding["relation"] and entry["fork"] == 0:
                            require(not entry["is_limit"], "published a relation limit")
                            changed[str(entry["block"])] = end
                    frontier = end
            else:
                require(route == "full-wal", "unexpected successful physical evidence route")
            tail = accepted[0]["capture"]
            additions = extract_capture(tail, timeline, frontier, cut, binding["relation"])
            lifecycle = {"database", "storage", "tablespace", "relmap"}
            require(not any(r["rmgr"].lower() in lifecycle for r in tail["records"]),
                    "published unsupported relation lifecycle")
            for page, high in additions.items():
                changed[page] = max(changed.get(page, 0), high)
            require(changed == proof["changed"], "independent per-page bounds differ from published proof")
            counts["reconstructed_proofs"] += 1
            counts["exact_tail_records"] += len(tail["records"])
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    print(json.dumps(audit(parser.parse_args().run), sort_keys=True))
