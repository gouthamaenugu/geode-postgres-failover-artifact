"""Time known native WAL ranges with a paced, direct 8 KiB foreground probe.

Run in one disposable systemd unit with io.max set on the named block devices.
Input WAL must be on the chosen guest filesystem. Output times are decoder and
synthetic probe times, not SQL, Geode, or end-to-end promotion measurements.
"""
import argparse
import hashlib
import json
import mmap
import os
from pathlib import Path
import random
import subprocess
import threading
import time

MIB = 1024**2
SIZE = 8192


def probes(path, start, result):
    with mmap.mmap(-1,SIZE) as aligned:
        fd = os.open(path,os.O_RDONLY | os.O_DIRECT)
        try:
            rng = random.Random(71)
            blocks = os.fstat(fd).st_size // SIZE
            replies = []
            for i in range(256):
                due = start + i/128
                time.sleep(max(0,due-time.monotonic()))
                n = os.preadv(fd,[aligned],SIZE*rng.randrange(blocks))
                if n != SIZE:
                    raise OSError("Short direct foreground read")
                replies.append(time.monotonic()-due)
            result.extend(replies)
        finally:
            os.close(fd)


def run(args):
    meta = json.loads((args.fixture/"fixture.json").read_text())
    cgroup = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    limits = (cgroup/"io.max").read_text().strip()
    if not limits or not all(str(dev) in limits for dev in args.device):
        raise RuntimeError("The requested device caps were not installed")
    for i,(span,block) in enumerate(args.order):
        for seg in args.wal.iterdir():
            with seg.open("rb") as file:
                os.posix_fadvise(file.fileno(),0,0,os.POSIX_FADV_DONTNEED)
        io_before = (cgroup/"io.stat").read_text()
        start = time.monotonic()
        delays = []
        fg = threading.Thread(target=probes,args=(args.probe,start,delays))
        fg.start()
        native = None
        elapsed = None
        if span:
            lo = meta["starts"][str(span)]
            native = subprocess.run([args.reader,args.wal,str(meta["promotion"]["origin_tli"]),str(lo),
                str(meta["cut"]),str(meta["segment_size"]),meta["system"]],capture_output=True,timeout=120,check=True)
            elapsed = time.monotonic()-start
        fg.join()
        assert len(delays)==256
        row = dict(model=args.model,replicate=block,target_mib=span,
            span_bytes=meta["cut"]-meta["starts"][str(span)] if span else 0,
            decoder_s=elapsed,decoder_sha256=hashlib.sha256(native.stdout).hexdigest() if span else None,
            timely_75ms=sum(dt<=.075 for dt in delays),offered=len(delays),
            p99_probe_ms=1000*sorted(delays)[253],io_before=io_before,io_after=(cgroup/"io.stat").read_text(),
            limits=limits,cap_devices=args.device)
        with args.log.open("a") as output:
            output.write(json.dumps(row)+"\n")
        print(args.model,span,block,elapsed,flush=True)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ("fixture","wal","probe","reader","log"):
        parser.add_argument("--"+name,type=Path,required=True)
    parser.add_argument("--model",required=True)
    parser.add_argument("--device",action="append",required=True)
    parser.add_argument("--block",type=int,required=True)
    args=parser.parse_args()
    spans = [0,4,16,32,64,160]
    random.Random(41+args.block).shuffle(spans)
    args.order = [(s,args.block) for s in spans]
    run(args)
