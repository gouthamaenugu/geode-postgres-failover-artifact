"""Local Linux mechanism checks on disposable files in a dedicated cgroup-v2 service."""
from dataclasses import asdict
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

from adaptive_policy import AdmittedReader, Limits, MIB, decide, disk_device, provision, survey
from challenge_cold import segment_ranges
from linux_budget import controller_path
from scale_wal import DEFAULT_WAL_SEGMENT_SIZE as SEGMENT


def main():
    group = controller_path()
    limits = Limits(sql_capacity_qps=200, decode_Bps=256*MIB)
    cap = provision(SimpleNamespace(group=group, device=disk_device("/var/tmp")), limits.scanner_Bps)
    (group / "io.max").write_text(f"{cap.device} rbps={10*MIB}")
    results = {"fixture": "disposable ordinary files, no PostgreSQL records or gateway traffic",
               "kernel": platform.release(), "limits": asdict(limits), "observations": []}
    with tempfile.TemporaryDirectory(dir="/var/tmp") as directory:
        wal = Path(directory)
        cap.verify(wal)
        identity = (wal.stat().st_dev, wal.stat().st_ino)
        start = SEGMENT
        sizes = (4,16,32,64,160,320)
        data = b'x'*MIB
        names = [name for name,_,_ in segment_ranges(1, start, start+max(sizes)*MIB)]
        for name in names:
            with (wal/name).open("wb") as output:
                for _ in range(SEGMENT//MIB):
                    output.write(data)
                output.flush()
                os.fsync(output.fileno())
        (group/"io.max").write_text(f"{cap.device} rbps={10*MIB}")
        for temperature in ("warm", "cold"):
            if temperature == "cold":
                for name in names:
                    with (wal/name).open("rb") as file:
                        os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            for size in sizes:
                cut = start+size*MIB
                begin = time.monotonic_ns()
                measured = survey(wal, 1, start, cut, identity, max(sizes)*MIB)
                elapsed = time.monotonic_ns()-begin
                def inspect():
                    cap.verify(wal)
                    if size*MIB > limits.max_span_B:
                        return dict(span_B=size*MIB)
                    return survey(wal, 1, start, cut, identity, limits.max_span_B)
                high = decide(limits,5000,8,True,inspect)
                spare = decide(limits,200,8,True,inspect)
                results["observations"].append(dict(temperature=temperature, size_MiB=size,
                    observation=measured, survey_ns=elapsed, high=high, spare=spare))
        # Fire the same group entry and coordinate checks as the proof worker, then
        # charge a direct device read in its native child to verify the kernel throttle.
        evidence = survey(wal,1,start,start+4*MIB,identity,limits.max_span_B)
        reader = AdmittedReader(Path("/usr/bin/dd"), cap, evidence,
                                time.monotonic_ns()+int(15e9), 7, identity)
        before = (cap.group/"io.stat").read_text()
        reader.enter(wal)
        reader.native_timeout(wal,1,start,start+4*MIB,SEGMENT,7)
        t0=time.monotonic()
        child = subprocess.Popen(["dd",f"if={wal/names[0]}","of=/dev/null",
                                  "iflag=direct","bs=64K","count=64","status=none"])
        child_group = controller_path(child.pid)
        child.wait(15)
        if child.returncode or child_group != cap.group:
            raise RuntimeError("Direct read failed or ran outside verified child group")
        elapsed=time.monotonic()-t0
        def rbytes(raw):
            for line in raw.splitlines():
                device,*fields = line.split()
                if device == cap.device:
                    return int(dict(field.split("=") for field in fields).get("rbytes", 0))
            return 0
        after=(cap.group/"io.stat").read_text()
        results["cap_probe"] = dict(group=str(child_group), rbps=cap.rate,
            aggregate=(group/"io.max").read_text(), readback=(cap.group/"io.max").read_text(),
            device=cap.device, direct_B=4*MIB, charged_B=rbytes(after)-rbytes(before), elapsed_s=elapsed)
        if results["cap_probe"]["charged_B"] < 4*MIB or not 3.0 <= elapsed <= 10.0:
            raise RuntimeError(f"Direct-read bandwidth outside expected envelope: {results['cap_probe']}")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
