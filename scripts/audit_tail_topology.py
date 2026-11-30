"""Check every reported storage trial and optionally re-decode the supplied WAL."""
import argparse
from collections import Counter,defaultdict
import gzip
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile


def counters(text):
    return {parts[0]:dict(item.split("=") for item in parts[1:])
            for line in text.splitlines() if (parts:=line.split())}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--reader",type=Path)
    args=parser.parse_args()
    rows=[json.loads(line) for line in (args.root/"observations.jsonl").read_text().splitlines()]
    sizes=(0,4,16,32,64,160)
    models=("shared","isolated","iops")
    expected={(m,r,s) for m in models for r in (1,2) for s in sizes}
    assert Counter((row["model"],row["replicate"],row["target_mib"]) for row in rows)==Counter(expected)
    digests=defaultdict(set)
    for row in rows:
        assert row['offered']==256 and 0<=row['timely_75ms']<=256
        m=row['model']
        caps=counters(row['limits'])
        prop='riops' if m=='iops' else 'rbps'
        assert caps['253:0'][prop]==('500' if m=='iops' else '11010048')
        if m=='isolated':
            assert caps['253:16']['rbps']=='11010048'
        if row['target_mib']:
            digests[row['target_mib']].add(row['decoder_sha256'])
            dev='253:16' if m=='isolated' else '253:0'
            after=int(counters(row['io_after'])[dev]['rbytes'])
            before=int(counters(row['io_before']).get(dev,{}).get('rbytes',0))
            assert after-before>=row['span_bytes']-8192,(m,row['target_mib'],after-before)
    assert all(len(v)==1 for v in digests.values())
    if args.reader:
        fixture=args.root/"raw-sample"
        meta=json.loads((fixture/"fixture.json").read_text())
        with tempfile.TemporaryDirectory() as tmp:
            for inp in fixture.glob("*.gz"):
                with gzip.open(inp,'rb') as src,(Path(tmp)/inp.stem).open('wb') as dst:
                    shutil.copyfileobj(src,dst)
            for s in sizes[1:]:
                cmd=[args.reader.resolve(),tmp,str(meta['promotion']['origin_tli']),str(meta['starts'][str(s)]),
                     str(meta['cut']),str(meta['segment_size']),meta['system']]
                out=subprocess.check_output(cmd)
                actual=hashlib.sha256(out).hexdigest()
                assert actual in digests[s],(s,actual,digests[s])
    print(f"PASS {len(rows)} observations, all device caps and physical-byte checks, {len(digests)} consistent decoder outputs.")
    if args.reader: print("All five decoder outputs reproduced from original WAL bytes.")


if __name__=="__main__":
    main()
