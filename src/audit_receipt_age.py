"""Validate a frozen receipt-age cohort using the standard library, optionally the native reader."""
import argparse
from collections import Counter
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
from statistics import median

ORDERS = ((3, 12, 27), (12, 27, 3), (27, 3, 12))
VIEWS = ("complete", "latest", "closed")


def read(path):
    if path.suffix == ".gz":
        with gzip.open(path, "rt") as stream:
            return json.load(stream)
    return json.loads(path.read_text())


def check(condition, issue):
    if not condition:
        raise ValueError(issue)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def prefix_rows(raw, m):
    frontier = m["floor"]
    prefix = []
    for s in sorted(raw, key=lambda r: (r["start"], r["end"])):
        if s["tli"] != m["promotion"]["origin_tli"] or not frontier < s["end"] <= m["anchor"]:
            continue
        if s["start"] > frontier:
            break
        prefix.append(s)
        frontier = s["end"]
    return prefix, frontier


def validate_summary_text(tool, path, data, relation):
    output = subprocess.check_output([tool, "-i", path], text=True)
    prefix = "TS %s, DB %s, REL %s, FORK main: " % tuple(relation.split("/"))
    relevant = [line.removeprefix(prefix) for line in output.splitlines() if line.startswith(prefix)]
    expected = [("block " + str(row["block"])) for row in data["contents"]
                if row["fork"] == 0 and row["relation"] == relation and not row["is_limit"]]
    check(Counter(relevant) == Counter(expected), f"Stock summary file contents {path}")


def native_replay(reader, folder, m, row, attempts, begin_staged):
    from scale_wal import read_promoted_tail
    with tempfile.TemporaryDirectory(prefix="receipt-age-audit-") as tmp:
        data = Path(tmp)
        wal = data / "pg_wal"
        wal.mkdir()
        for name in row["files"]:
            with gzip.open(folder / (name + ".gz"), "rb") as inp, (wal / name).open("wb") as out:
                shutil.copyfileobj(inp, out)
        for a in attempts:
            begin = begin_staged if a["route"] == "staged" else m["floor"]
            try:
                result = read_promoted_tail(reader, data, timeline=m["promotion"]["origin_tli"],
                                            start=begin, end=m["promotion"]["ancestor_end"],
                                            system_identifier=m["system_id"])
            except subprocess.CalledProcessError as exc:
                check(a["error"] and "is unavailable" in exc.stderr, "Unexpected native rejection")
            else:
                check(result == a["capture"], "Native exact-tail capture changed")
                check(not a["error"], "Unexpected native success")


def validate_view(folder, view, m, receipts, oracle, prefix, frontier, reader):
    row = m["views"][view]
    files = m["archived"]
    if view == "latest":
        files = [name for name in files if name == m["end_file"]]
    elif view == "closed":
        files = [name for name in files if name < m["end_file"]]
    check(files == row["files"], "Archive policy differs")
    path = folder / view
    p = read(path / "proof.json")
    attempts = read(path / "attempts.json.gz")
    answers = read(path / "answers.json.gz")
    failures = read(path / "failure-diagnostics.json")
    check(len(failures) == sum(bool(a["error"]) for a in attempts), "Failure evidence missing")
    for fail in failures:
        match = re.search(r"segment ([0-9A-F]{24}) is unavailable", fail["stderr"])
        check(fail["returncode"] and match and match[1] not in files, "Missing segment diagnosis")
    cut = m["promotion"]["ancestor_end"]
    check(p["epoch"] == row["epoch"] and p["origin"] == m["origin"] and
          p["relation"] == m["relation"] and p["replay_end"] == cut and p["floor"] == m["floor"],
          "Binding mismatch")
    changed = {}
    expected_attempts = (["staged", "full-wal"] if prefix else ["full-wal"])
    for i, a in enumerate(attempts):
        check(a["route"] == expected_attempts[i], "Retry order differs")
        if a["error"]:
            continue
        cap = a["capture"]
        begin = frontier if a["route"] == "staged" else m["floor"]
        check(cap["floor"] == begin and cap["end"] == cut, "Wrong native bounds")
        prev = cap["predecessor"]
        check(prev["start"] < prev["end"] <= begin, "Missing predecessor")
        by_start = {}
        for record in cap["records"]:
            check(record["prev"] == prev["start"] and prev["end"] <= record["start"] < record["end"],
                  "Record chain discontinuity")
            by_start[record["start"]] = record
            prev = record
        check(prev["end"] == cut and cap["timeline"] == m["promotion"]["origin_tli"], "Wrong terminal cut")
        if a["route"] == "staged":
            for s in prefix:
                for entry in s["contents"]:
                    if entry["fork"] == 0 and entry["relation"] == m["relation"]:
                        check(not entry["is_limit"], "Unadmissible relation lifecycle")
                        changed[str(entry["block"])] = s["end"]
        for entry in cap["blocks"]:
            r = by_start[entry["start"]]
            check(r["end"] == entry["end"] and r["xid"] == entry["xid"], "Orphan block tag")
            if entry["fork"] == 0 and entry["relation"] == m["relation"]:
                changed[str(entry["block"])] = entry["end"]
        check(a is attempts[-1] and cap["read_bytes"] == row["read_bytes"], "Incomplete winning attempt")
    success = not attempts[-1]["error"]
    check(p["complete"] == success and p["changed"] == changed, "Rebuilt proof differs")
    check((attempts[-1]["route"] if success else "demand-sql") == row["route"], "Proof route mismatch")
    check(set(answers["owner"]) == set(receipts) == set(oracle), "Requested domain mismatch")
    refused = set()
    for key, receipt in receipts.items():
        reply = answers["owner"][key]
        eligible = bool(success and receipt["origin"] == p["origin"] and receipt["relation"] == p["relation"]
                        and p["floor"] <= receipt["lo"] <= receipt["hi"] <= cut and not receipt["xmax"]
                        and changed.get(str(receipt["block"]), 0) <= receipt["lo"])
        check(reply["certified"] == eligible and reply["epoch"] == p["epoch"], "Incorrect owner disposition")
        if eligible:
            check(reply["value"] == receipt["value"] == oracle[key], "Incorrect cached value")
        else:
            refused.add(key)
            check(answers["sql"][key] == oracle[key], "Incorrect SQL fallback")
    check(refused == set(answers["sql"]) and len(refused) == row["fallback"] and row["wrong"] == 0,
          "Fallback counts inconsistent")
    if reader:
        native_replay(reader, folder, m, row, attempts, frontier)


def validate_trial(folder, reader, pg_summary):
    m = read(folder / "metrics.json")
    receipts = read(folder / "receipts.json.gz")
    oracle = read(folder / "oracle.json.gz")
    writes = read(folder / "writes.json.gz")
    raw = read(folder / "summaries.json.gz")
    check(m["offered"] == m["age"] * 240 and len(writes) == m["acknowledged"] and
          [r[0] for r in writes] == list(range(1, len(writes)+1)), "Incorrect write schedule")
    check(all(0 <= r[1] <= r[2] for r in writes), "Write timings invalid")
    check(m["relation"] == m["winner_relation"] and m["horizon"] == m["promotion"]["ancestor_end"] - m["floor"] and
          m["promotion"]["ancestor_end"] == m["promotion"]["fork_lsn"] == m["promotion"]["replay_end"],
          "Promotion binding mismatch")
    expect = {str(i): f"{i:08}:original" for i in range(1,12289)}
    check({k:v["value"] for k,v in receipts.items()} == expect and
          len({v["block"] for v in receipts.values()}) == len(expect), "Initial receipts changed")
    for seq in range(16, m["surviving"] + 1, 16):
        expect[str((seq // 16 * 97) % len(expect) + 1)] = f"write-{seq}"
    check(expect == oracle, "Surviving stream oracle mismatch")
    selected, frontier = prefix_rows(raw, m)
    check([[s["tli"],s["start"],s["end"]] for s in selected] == m["staging"]["selected"] and
          frontier-m["floor"] == m["prefix"], "Available summary prefix mismatch")
    for s in raw:
        name = f"{s['tli']:08X}{s['start']:016X}{s['end']:016X}.summary"
        check((folder / name).stat().st_size == m["prefault_summary_sizes"][name], "Summary size")
        if pg_summary:
            validate_summary_text(pg_summary, folder / name, s, m["relation"])
    for view in VIEWS:
        validate_view(folder, view, m, receipts, oracle, selected, frontier, reader)
    return m


def summarize(rows):
    for age in (3, 12, 27):
        group = [r for r in rows if r["age"] == age]
        if not group:
            continue
        def mid(fn):
            return median(fn(m) for m in group)
        print(f"age={age}s n={len(group)} attained={mid(lambda m:m['acknowledged']/m['actual_age']):.2f}/s "
              f"WAL={mid(lambda m:m['horizon'])/2**20:.2f}MiB prefix={mid(lambda m:m['prefix'])/2**20:.2f}MiB")
        for v in VIEWS:
            print(f"  {v:8s} routes={dict(Counter(m['views'][v]['route'] for m in group))} "
                  f"proof={mid(lambda m:m['views'][v]['proof_s'])*1000:.2f}ms "
                  f"fallback={mid(lambda m:m['views'][v]['fallback'])} "
                  f"SQL={mid(lambda m:m['views'][v]['sql_s'])*1000:.2f}ms")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("root", type=Path)
    ap.add_argument("--reader", type=Path)
    ap.add_argument("--pg-walsummary", type=Path)
    args = ap.parse_args()
    manifest = read(args.root / "sha256.json")
    for path, checksum in manifest.items():
        check(digest(args.root / path) == checksum, f"SHA-256 mismatch: {path}")
    rows = [validate_trial(path, args.reader, args.pg_walsummary)
            for path in sorted(args.root.glob("block-*"))]
    expected = ((3,),) if read(args.root / "runtime.json")["smoke"] else ORDERS
    actual = [(r["block"],r["age"]) for r in sorted(rows, key=lambda m:m["ix"])]
    check(actual == [(i,a) for i,order in enumerate(expected,1) for a in order], "Missing or extra counted trial")
    summarize(rows)
    print(f"PASS: {len(rows)} failovers, {len(rows)*3} proof views, {len(rows)*3*12288:,} answers")
    if args.reader:
        print("Replayed native exact-tail reader on archived original WAL")
    if args.pg_walsummary:
        print("Decoded stock summary files with pg_walsummary")


if __name__ == "__main__":
    main()
