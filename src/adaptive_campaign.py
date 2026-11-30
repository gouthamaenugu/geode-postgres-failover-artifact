"""Ten held-out matched blocks for the controlled, three-host policy comparison."""
import gzip
import hashlib
import json
from pathlib import Path
import os
import stat
import tempfile

from challenge_cold import segment_ranges
from scale_wal import DEFAULT_WAL_SEGMENT_SIZE


def schedule():
    policies = ("adaptive", "demand12", "hardened", "page")
    order = (0,1,3,2)
    regimes = ("resident-high","cold-high","cold-spare")
    answer = []
    for offset, block in enumerate(range(951,961)):
        for pos in range(3):
            regime = regimes[(pos+offset)%3]
            answer += [(block,regime,policies[(i+offset+pos)%4]) for i in order]
    return answer


def save_wal(path, wal, timeline, floor, cut, reader, identifier):
    """After timing, retain segments covering the successful scan and its predecessor."""
    events = json.loads((path/"decoded-attempts.json").read_text())
    capture = next((event["capture"] for event in events
                    if event.get("error") is None and event.get("capture")), None)
    if not capture or not capture.get("predecessor"):
        return
    start = capture["floor"]
    predecessor = capture["predecessor"]["start"]
    conditioned_file = path/"wal-conditioning.json"
    observations = {}
    by_inode = {}
    if conditioned_file.is_file():
        conditioned = json.loads(conditioned_file.read_bytes())
        observations = {row["name"]:(row["device"],row["inode"]) for row in conditioned["segments"]}
        for file in wal.iterdir():
            if len(file.name)==24 and all(c in "0123456789ABCDEF" for c in file.name):
                info=file.lstat()
                if stat.S_ISREG(info.st_mode):
                    by_inode[(info.st_dev,info.st_ino)] = file
    files = {}
    retained_names = {}
    with tempfile.TemporaryDirectory(dir=path) as temporary:
        archive = Path(temporary)
        for name, _, _ in segment_ranges(timeline,min(predecessor,start),cut):
            identity = observations.get(name)
            source = by_inode.get(identity) if identity else wal/name
            if source is None:
                raise ValueError(f"Original WAL inode unavailable for {name}")
            with source.open("rb") as inp, gzip.open(archive/(name+".gz"),"wb",compresslevel=1) as out:
                before = os.fstat(inp.fileno())
                if (not stat.S_ISREG(before.st_mode) or before.st_size != DEFAULT_WAL_SEGMENT_SIZE
                        or identity and (before.st_dev,before.st_ino) != identity):
                    raise ValueError(f"Original WAL identity differs for {name}")
                h = hashlib.sha256()
                while chunk := inp.read(1024*1024):
                    h.update(chunk)
                    out.write(chunk)
                after = os.fstat(inp.fileno())
                if before.st_mtime_ns != after.st_mtime_ns or before.st_size != after.st_size:
                    raise ValueError(f"WAL changed while archiving {name}")
            files[name] = h.hexdigest()
            retained_names[name] = source.name
        recipe = dict(segment_sha256=files, retained_names=retained_names, system_identifier=identifier,
                      timeline=timeline, floor=floor, start=start, cut=cut, segment_size=DEFAULT_WAL_SEGMENT_SIZE,
                      decoder_sha256=hashlib.sha256(Path(reader).read_bytes()).hexdigest(),
                      argv=["linux-read-tail","pg_wal",str(timeline),str(start),str(cut),
                            str(DEFAULT_WAL_SEGMENT_SIZE),str(identifier)])
        (archive/"manifest.json").write_text(json.dumps(recipe,indent=2)+"\n")
        archive.rename(path/"native-replay")
