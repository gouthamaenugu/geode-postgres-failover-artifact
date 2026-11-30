"""Exercise the pre-decode residency decision with real retained WAL under eviction."""
import argparse
import json
import multiprocessing
import os
from pathlib import Path
import subprocess
import time
from types import SimpleNamespace

from adaptive_policy import AdmittedReader, Limits, MIB, decide, disk_device, provision, survey
from challenge_cold import segment_ranges
from linux_budget import controller_path
from scale_wal import read_promoted_tail


def child(pipe, reader, data, tli, start, cut, ident):
    try:
        reader.enter(data/"pg_wal")
        capture = read_promoted_tail(reader,data,timeline=tli,start=start,end=cut,system_identifier=ident)
        pipe.send(dict(outcome="decoded",records=len(capture["records"])))
    except subprocess.TimeoutExpired:
        pipe.send(dict(outcome="timeout"))
    except Exception as error:
        pipe.send(dict(outcome="error",reason=str(error)))
    finally:
        pipe.close()


def condition(wal,ranges,mode,page):
    pages=[]
    for name,lo,hi in ranges:
        with (wal/name).open('rb',buffering=0) as f:
            # Include segment boundary and predecessor overhead in the priming pass.
            while f.read(MIB):
                pass
        pages.extend((name,p) for p in range((lo+page-1)//page,hi//page))
    if mode=="clustered":
        missing=pages[len(pages)//2:len(pages)//2+64]
    elif mode=="scattered":
        missing=pages[32::max(1,len(pages)//64)][:64]
    else:
        missing=[]
    for name,p in missing:
        with (wal/name).open('rb') as f:
            os.posix_fadvise(f.fileno(),p*page,page,os.POSIX_FADV_DONTNEED)


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("root",type=Path)
    ap.add_argument("reader",type=Path)
    args=ap.parse_args()
    root=args.root;data=root/"probe-pair";wal=data/"pg_wal"
    meta=json.loads((root/"raw-sample/fixture.json").read_text())
    lo=meta["starts"]["16"];cut=meta["cut"];tli=meta["promotion"]["origin_tli"]
    ranges=list(segment_ranges(tli,lo,cut));ident=int(meta["system"])
    st=wal.stat(); pair=st.st_dev,st.st_ino
    limits=Limits(sql_capacity_qps=200,decode_Bps=256*MIB)
    cap=provision(SimpleNamespace(group=controller_path(),device=disk_device(wal)),limits.scanner_Bps)
    rows=[];ctx=multiprocessing.get_context("fork")
    for i in (1,2):
        modes=("warm","clustered","scattered","evict-after-survey")
        for mode in (modes if i==1 else reversed(modes)):
            condition(wal,ranges,mode,os.sysconf("SC_PAGE_SIZE"))
            decision=decide(limits,5000,8,True,lambda:survey(wal,tli,lo,cut,pair,limits.max_span_B))
            assert decision["route"]=="wal",decision
            row=dict(repeat=i,mode=mode,cold_bytes=decision["survey"]["cold_B"],
                     predicted_s=decision["predicted_scan_s"],actual_span=cut-lo)
            if mode=='evict-after-survey':
                for name,_,_ in ranges:
                    with (wal/name).open('rb') as f:
                        os.posix_fadvise(f.fileno(),0,0,os.POSIX_FADV_DONTNEED)
            row["cold_after"]=survey(wal,tli,lo,cut,pair,limits.max_span_B)["cold_B"]
            now=time.monotonic_ns()
            guarded=AdmittedReader(args.reader,cap,decision['survey'],now+2_000_000_000,ident,pair)
            parent,peer=ctx.Pipe(duplex=False)
            p=ctx.Process(target=child,args=(peer,guarded,data,tli,lo,cut,ident))
            p.start();peer.close()
            if not parent.poll(8):
                p.kill();p.join();raise RuntimeError("No native reader outcome")
            row.update(parent.recv());p.join(2);parent.close()
            assert p.exitcode==0 and row['outcome'] in ('decoded','timeout'),row
            row["elapsed_s"]=(time.monotonic_ns()-now)/1e9
            rows.append(row)
            (root/"eviction-witness.json").write_text(json.dumps(rows,indent=2)+"\n")
            print(i,mode,row["cold_bytes"],row["outcome"],row["elapsed_s"],flush=True)


if __name__=="__main__":
    main()
