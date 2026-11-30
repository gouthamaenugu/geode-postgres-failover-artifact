"""Verify public repository checksums and the short independent diagnostic witnesses."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[1]


def audit_buffered_page(report):
    before,replayed,winner=(report[key] for key in ("before","replayed","winner"))
    assert before["sql_value"]=="before" and replayed["sql_value"]==winner["sql_value"]=="after"
    assert report["xmax"]==0 and 0<report["L"]<=report["U"]<=report["target"]<=report["cut"]
    assert replayed["dirty"] and replayed["file_lsn"]<=report["L"]<replayed["buffer_lsn"]<=report["target"]
    assert winner["dirty"] and winner["file_lsn"]<=report["L"]<winner["buffer_lsn"]
    assert before["buffer_lsn"]==before["file_lsn"] and not before["dirty"]


def audit_page_move(report):
    stable,old,new=(report["rows"][key] for key in ("1","17","117"))
    assert report["published"] and report["verified"]
    cut=report["cut"]
    promotion=report["promotion"]
    assert cut==promotion["ancestor_end"]==promotion["fork_lsn"]==promotion["replay_end"]
    assert promotion["origin_tli"]!=promotion["target_tli"]
    assert stable["origin_block"]==stable["winner_block"] and old["origin_block"]!=new["winner_block"]
    assert stable["raw_xmax"]==old["raw_xmax"]==0 and old["winner_block"] is None
    assert 0<stable["page_end"]<=stable["lower"]<=stable["upper"]<=cut
    assert 0<old["lower"]<=old["upper"]<old["page_end"]<=cut
    assert [r["route"] for r in (stable,old,new)]==["certified","source","source"]
    assert all(r["returned_digest"]==r["sql_digest"] for r in (stable,old,new))
    assert old["sql_digest"] is None and stable["sql_digest"] and new["sql_digest"]
    assert stable["sql_digest"]!=new["sql_digest"]


def main():
    for line in (ROOT/"SHA256SUMS").read_text().splitlines():
        expected,name=line.split("  ",1)
        with (ROOT/name).open("rb") as stream:
            assert hashlib.file_digest(stream,"sha256").hexdigest()==expected,name
    d=ROOT/"data"
    subprocess.run([sys.executable,"-B",ROOT/"scripts/audit_fence_duration.py",d/"fence-duration"],check=True)
    audit_buffered_page(json.loads((d/"buffered-page/checks.json").read_bytes()))
    audit_page_move(json.loads((d/"guarded-page-move/checks.json").read_bytes()))
    subprocess.run([sys.executable,"-B",ROOT/"scripts/audit_tail_topology.py",d/"tail-span"],check=True)
    subprocess.run([sys.executable,"-B",ROOT/"scripts/audit_sql_device_replay.py",d/"sql-device"],check=True)
    assert (d/"sql-device/executed-source.sha256").read_text().strip()==hashlib.sha256(
        (ROOT/"src/sql_device_replay.py").read_bytes()).hexdigest()
    preflight=d/"controlled-span-preflight"
    for name,digest in json.loads((preflight/"frozen-sweep.json").read_bytes()).items():
        assert hashlib.sha256((preflight/"original-source"/name).read_bytes()).hexdigest()==digest,name
    for name,digest in json.loads((preflight/"framed-addendum-before-cloud.json").read_bytes())["sources"].items():
        assert hashlib.sha256((ROOT/name).read_bytes()).hexdigest()==digest,name
    method=json.loads((preflight/"method.json").read_bytes())
    sample=json.loads((preflight/"kernel-residency.json").read_bytes())
    assert method["serving_episodes"]==0
    assert method["requested_missing_bytes"]==[o["requested_missing_B"] for o in sample]==[0,262144,0,262144]
    for row in sample:
        assert row["cut"]-row["start"]==sum(s["length"] for s in row["segments"])==method["tested_span_bytes"]
        missing=sum(s["pages"]-s["resident"] for s in row["segments"])*row["page_B"]
        assert missing==row["measured_missing_B"]==row["requested_missing_B"]
    controlled=json.loads((d/"controlled-tail/spans.json").read_text())
    assert [r["target_mib"] for r in controlled]==[4,16,32,64,160]
    for row in controlled:
        assert row["cut"]-row["start"]==row["actual_span"]
        assert 0<=row["actual_span"]-row["target_mib"]*2**20<32768
        assert row["records"]>0 and row["setup_s"]>0
    eviction=json.loads((d/"tail-span/eviction-witness.json").read_text())
    assert len(eviction)==8
    assert {(r["repeat"],r["mode"]) for r in eviction}=={
        (rep,mode) for rep in (1,2) for mode in ("warm","clustered","scattered","evict-after-survey")}
    for r in eviction:
        if r["mode"]=="evict-after-survey":
            assert r["cold_bytes"]==0 and r["cold_after"]>=r["actual_span"] and r["outcome"]=="timeout"
        else:
            assert r["cold_bytes"]==r["cold_after"] and r["outcome"]=="decoded" and r["records"]>0
    floor=json.loads((d/"floor-toast/witness.json").read_text())
    assert floor["new_span"]<=floor["max_span_bytes"]<floor["old_span"]
    assert floor["floor_before"]<floor["floor_after"]<=floor["cut"]
    assert floor["external_chunk_rows"]>0 and floor["receipt_value_bytes"]==12000
    assert {k:v["certified"] for k,v in floor["outcomes"].items()}=={
        "1":False,"2":True,"3":False,"4":False,"5":False}
    probe=json.loads((d/"cache-transport/result.json").read_text())
    assert probe["owners"]==["member-a","member-b"] and not probe["stale_put_applied"]
    assert probe["late_delivery"]["1"]["reason"]=="stale-epoch"
    for key, end in zip(probe["before"]["processes"],probe["after"]["processes"],strict=True):
        assert (key["role"],key["pid"],key["start_abstime"])==(end["role"],end["pid"],end["start_abstime"])
        assert probe["cpu_ns"][key["role"]]==sum(end[c]-key[c] for c in ("user_ns","system_ns"))
    print("Verified repository file hashes, five controlled spans, eight admission/eviction cases, floor and external-value witness, remote owner roles and CPU counters.")


if __name__=="__main__":
    main()
