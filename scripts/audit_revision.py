"""Verify public repository checksums and the short independent diagnostic witnesses."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[1]


def main():
    for line in (ROOT/"SHA256SUMS").read_text().splitlines():
        expected,name=line.split("  ",1)
        with (ROOT/name).open("rb") as stream:
            assert hashlib.file_digest(stream,"sha256").hexdigest()==expected,name
    d=ROOT/"data"
    subprocess.run([sys.executable,"-B",ROOT/"scripts/audit_tail_topology.py",d/"tail-span"],check=True)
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
    print("Verified repository file hashes, floor and external-value witness, remote owner roles and CPU counters.")


if __name__=="__main__":
    main()
