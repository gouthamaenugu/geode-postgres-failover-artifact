"""Ten held-out matched blocks for the controlled, three-host policy comparison."""
import gzip
import hashlib
import json
from pathlib import Path
import shutil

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
    dest = path/"native-replay"
    dest.mkdir()
    start = capture["floor"]
    predecessor = capture["predecessor"]["start"]
    files = {}
    for name, _, _ in segment_ranges(timeline,min(predecessor,start),cut):
        h = hashlib.sha256()
        with (wal / name).open("rb") as inp, gzip.open(dest/(name+".gz"),"wb",compresslevel=1) as out:
            while chunk := inp.read(1024*1024):
                h.update(chunk)
                out.write(chunk)
        files[name] = h.hexdigest()
    recipe = dict(segment_sha256=files, system_identifier=identifier, timeline=timeline,
                  floor=floor, start=start, cut=cut, segment_size=DEFAULT_WAL_SEGMENT_SIZE,
                  decoder_sha256=hashlib.sha256(Path(reader).read_bytes()).hexdigest(),
                  argv=["linux-read-tail","pg_wal",str(timeline),str(start),str(cut),
                        str(DEFAULT_WAL_SEGMENT_SIZE),str(identifier)])
    (dest/"manifest.json").write_text(json.dumps(recipe,indent=2)+"\n")
