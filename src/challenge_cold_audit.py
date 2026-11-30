"""Replay the challenge's file-scoped conditioning, native counters and time windows."""
import argparse
import json
from pathlib import Path

from challenge_cold import DEFAULT_WAL_SEGMENT_SIZE, segment_ranges, window_read_bounds


def load(path):
    return json.loads(path.read_text())


def check(ok, label):
    if not ok:
        raise ValueError(f"WAL challenge evidence mismatch: {label}")


def conditioning(path, promo, floor, origin_ns, service_ns):
    doc = load(path / "wal-conditioning.json")
    tli, cut = promo["origin_tli"], promo["ancestor_end"]
    size, pg = doc["segment_size"], doc["page_size"]
    check(doc["error"] is None and size == DEFAULT_WAL_SEGMENT_SIZE and pg > 0 and size % pg == 0,
          "incomplete conditioning or invalid page size")
    check((doc["floor"], doc["cut"], doc["timeline"], doc["target_tli"]) ==
          (floor, cut, tli, promo["target_tli"]), "conditioning did not cover the binding's old WAL")
    expected = list(segment_ranges(tli, floor, cut, size))
    check(len(doc["segments"]) == len(expected), "missing/extra conditioned WAL segment")
    previous = doc["start_ns"]
    pages = before = after = 0
    check(origin_ns <= previous < doc["end_ns"] <= service_ns, "conditioning outside fault-to-service clock")
    identities = set()
    for item, (name, lo, hi) in zip(doc["segments"], expected):
        a, b = lo//pg*pg, (hi+pg-1)//pg*pg
        count = (b-a)//pg
        check((item["name"], item["low"], item["high"], item["size"], item["advice_low"],
               item["advice_high"], item["pages"]) == (name, lo, hi, size, a, b, count),
              "advice bounds or old segment name")
        check(previous <= item["start_ns"] <= item["end_ns"] <= doc["end_ns"], "per-file clock")
        check(0 <= item["before"] <= count and 0 <= item["after"] <= count and
              item["inode"] > 0 and item["device"] >= 0, "invalid page census or inode")
        identities.add((item["device"], item["inode"]))
        previous = item["end_ns"]
        pages += count
        before += item["before"]
        after += item["after"]
    check(len(identities) == len(expected), "distinct retained segments alias one inode")
    return {"files": len(expected), "floor": floor, "cut": cut, "range_pages": pages,
            "resident_before": before, "resident_after": after,
            "nonresident_fraction_after": 1-after/pages, "cold_qualified": (pages-after)*100 >= 95*pages,
            "after_fault_start_s": (doc["start_ns"]-origin_ns)/1e9,
            "after_fault_end_s": (doc["end_ns"]-origin_ns)/1e9,
            "duration_s": (doc["end_ns"]-doc["start_ns"])/1e9}


def audit_cold(path, metrics, companion):
    path = Path(path)
    bg = load(path/"background.json")
    binding, promo = bg["binding"], metrics["promotion"]
    floor, cut = binding["floor"], promo["ancestor_end"]
    lineage = [line.split(None, 2) for line in promo["history"].splitlines()
               if line.strip() and not line.lstrip().startswith("#")]
    parent, fork, *_ = lineage[-1]
    high, low = (int(v,16) for v in fork.split("/"))
    check(int(parent) == promo["origin_tli"] < promo["target_tli"] and
          (high << 32 | low) == cut == promo["replay_end"] == promo["fork_lsn"] == binding["replay_end"]
          and floor <= metrics["fault"]["required_items_cut"] <= cut, "unverified ancestor cut")
    clock = round(companion["clock_origin"]*1e9)
    service = clock + round(metrics["service_started_s"]*1e9)
    drain = round(companion["resource_after_service"]["time_s"]*1e9)
    cold = metrics["regime"].startswith("cold")
    check((path/"wal-conditioning.json").is_file() == cold, "wrong conditioning policy")
    condition = conditioning(path, promo, floor, clock, service) if cold else None
    wal_arm = metrics["arm"] == "hybrid" if metrics["policy"] == "adaptive" else metrics["policy"] in ("trusted","hardened")
    result = bg["result"]
    check(wal_arm == (result is not None), "missing or unexpected WAL worker")
    attempts = load(path/"decoded-attempts.json") if wal_arm else []
    expected = [a for a in attempts if a.get("route") in ("staged","full-wal")]
    selected = bg["staging"].get("selected", [])
    samples = [s["native"] for s in companion["resource_points"]]
    check(all(a["end_ns"] <= b["begin_ns"] for a,b in zip(samples,samples[1:])), "poll clock order")
    scans = sorted((load(f) for f in path.glob("wal-io-*.json")), key=lambda v:v["start_ns"])
    check(not scans or wal_arm, "non-WAL control executed the decoder")
    scan_data = []
    matched = set()
    for s in scans:
        pg = s["page_size"]
        n = (s["cut"]+pg-1)//pg - s["floor"]//pg
        check(s["cut"] == cut and s["timeline"] == int(parent) and floor <= s["floor"] < cut
              and s["range_pages"] == n and 0 <= s["range_resident"] <= n-s["range_unavailable"]
              and 0 <= s["range_unavailable"] <= n, "invalid native scan bounds/residency")
        check(s["system_identifier"] > 0, "missing native system identifier")
        if metrics["policy"] in {"adaptive","hardened"}:
            observed = load(path/"managed-binding.json")
            check(observed.get("staged") == observed.get("winner") and
                  observed["winner"]["system_identifier"] == s["system_identifier"],
                  "native scan and managed source identity differ")
        attempt = None
        for i,a in enumerate(expected):
            start = selected[-1][2] if selected and a["route"] == "staged" else floor
            if i not in matched and s["floor"] == start:
                matched.add(i)
                attempt = a
                break
        capture = attempt.get("capture") if attempt else None
        if capture:
            check((capture["floor"], capture["end"], capture["timeline"]) ==
                  (s["floor"],s["cut"],s["timeline"]), "native scan and decoded capture disagree")
        count = s["proc_read_after"] - s["proc_read_before"]
        check(0 <= count and s["host_read_before"] <= s["host_read_after"]
              and clock <= s["start_ns"] <= s["end_ns"] <= drain, "invalid native resource/clock interval")
        if attempt and not attempt.get("error"):
            check(s["completed_scan"] and capture, "successful attempt lacks a closed capture")
        unavailable = s["range_unavailable"]
        fraction = (n-s["range_resident"]-unavailable)/n
        scan_data.append({"pid":s["pid"],"timeline":s["timeline"],"system_identifier":s["system_identifier"],
                          "floor":s["floor"],"cut":cut,"route":attempt.get("route") if attempt else None,
                          "completed_scan":s["completed_scan"],"range_pages":n,
                          "resident":s["range_resident"],"unavailable":unavailable,
                          "nonresident_fraction":fraction,
                          "cold_qualified":not unavailable and (n-s["range_resident"])*100 >= 95*n,
                          "native_charged_B":count,"whole_device_scan_B":s["host_read_after"]-s["host_read_before"],
                          "logical_read_B":capture["read_bytes"] if capture else None,
                          "start_after_fault_s":(s["start_ns"]-clock)/1e9,"end_after_fault_s":(s["end_ns"]-clock)/1e9,
                          "inline_read_B":window_read_bounds(s,samples,clock+2_000_000_000,clock+7_000_000_000),
                          "after8_read_B":window_read_bounds(s,samples,clock+8_000_000_000)})
    errors = [a["error"] for a in attempts if a.get("error")]
    if result:
        errors += [result[k] for k in ("worker_error","publication_error") if result.get(k)]
    worker_failed = bool(result and result.get("worker_error"))
    missing = len(expected)-len(matched)
    orphan = len(scans)-len(matched)
    complete = not missing and not orphan and not worker_failed
    total = sum(s["native_charged_B"] for s in scan_data)
    windows = {k: {"lower_B":sum(s[k]["lower_B"] for s in scan_data),
                   "upper_B":sum(s[k]["upper_B"] for s in scan_data) if complete else None}
               for k in ("inline_read_B","after8_read_B")}
    refusal = bool(result is not None and result["published_s"] is None)
    return {"conditioning":condition, "cut":{k:promo[k] for k in ("origin_tli","target_tli",
                "fork_lsn","replay_end","ancestor_end")}, "wal_calls":scan_data,
            "native_attempts":len(expected),"unmatched_attempts":missing,"unmatched_scans":orphan,
            "native_coverage_complete":complete,"sample_errors":sum(len(s["unavailable"]) for s in samples),
            "native_timeout_s":120, "attempt_errors":errors,
            "reported_timeout":any("timeout" in str(e).lower() or "timed out" in str(e).lower() for e in errors),
            "publication_refused_or_failed":refusal,"published_s":result["published_s"] if result else None,
            "measured_native_charged_B":total,"native_charged_B":total if complete else None, **windows,
            "cold_condition_qualified":condition["cold_qualified"] if cold else None,
            "cold_exposure_qualified":bool(condition and condition["cold_qualified"] and
                any(s["cold_qualified"] and s["inline_read_B"]["lower_B"] > 0 for s in scan_data))
                if cold and wal_arm else None}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("episode", type=Path)
    args = parser.parse_args()
    print(json.dumps(audit_cold(args.episode,load(args.episode/"metrics.json"),
                              load(args.episode/"companion.json")),indent=2))
