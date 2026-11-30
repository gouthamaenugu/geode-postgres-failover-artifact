"""Measure point SQL against native WAL reads on a fenced promoted PostgreSQL fixture."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import tempfile
import time

from adaptive_policy import disk_device
from challenge_cold import segment_ranges,resident_pages
from linux_budget import controller_path
from natural_recovery import exact_cut
from pg_lab import PostgresLab,flush_lsn,scalar

MIB=1024**2
SEG=16*MIB
KEYS=1048576


class DiskLab(PostgresLab):
    def __init__(self,pg_bin,runtime,extra,isolated):
        super().__init__(pg_bin,runtime)
        self.extra=extra
        self.isolated=isolated
        self.mounted=False

    def _configure_primary(self):
        super()._configure_primary()
        with (self.primary_dir/'postgresql.conf').open('a') as f:
            f.write("\nwal_keep_size='512MB'\nmax_wal_size='2GB'\ncheckpoint_timeout='30min'\nshared_buffers='96MB'\n")

    def _start(self,role):
        if role=="standby":
            with (self.standby_dir/'postgresql.conf').open('a') as f:
                f.write("\ndebug_io_direct='data'\nio_method='sync'\n")
            if self.isolated:
                wal=self.standby_dir/'pg_wal'
                dest=self.extra/'wal'
                shutil.copytree(wal,dest)
                # The original backup stays intact beneath the disposable bind mount.
                subprocess.run(['sudo','-n','mount','--bind',dest,wal],check=True)
                self.mounted=True
        super()._start(role)

    def close(self):
        try: super().close()
        finally:
            if self.mounted:
                subprocess.run(['sudo','-n','umount',self.standby_dir/'pg_wal'],check=True)
                self.mounted=False


def raw_counter(pid,name):
    vals=dict(x.split() for x in (Path('/proc')/str(pid)/'io').read_text().splitlines())
    return int(vals[name+':'])


def limits(cgroup,devs,model,enabled):
    for device in devs:
        bps=11010048 if enabled and model!='shared-iops' else 'max'
        iops=500 if enabled and model=='shared-iops' else 'max'
        row=f'{device} rbps={bps} riops={iops}\n'
        subprocess.run(['sudo','-n','tee',cgroup/'io.max'],input=row,text=True,
                       stdout=subprocess.DEVNULL,check=True)
    return (cgroup/'io.max').read_text()


def fixture(lab):
    with lab.connect('primary') as c:
        c.execute('CREATE EXTENSION pg_buffercache')
        c.execute('CREATE TABLE items(id integer PRIMARY KEY, value text NOT NULL)')
        c.execute("INSERT INTO items SELECT i, lpad(i::text,12,'0')||repeat('v',112) FROM generate_series(1,%s) i",(KEYS,))
        c.execute('VACUUM (FREEZE,ANALYZE) items')
        c.execute('CREATE TABLE marker(payload text)')
        c.execute('ALTER TABLE marker ALTER COLUMN payload SET STORAGE PLAIN')
        c.execute('CHECKPOINT')
    lab.start_standby()
    with lab.connect('primary') as c:
        c.execute("INSERT INTO marker VALUES ('floor')")
        points=[flush_lsn(c)]
        while points[-1]-points[0]<161*MIB:
            c.execute("INSERT INTO marker SELECT repeat('w',7000) FROM generate_series(1,64)")
            points.append(flush_lsn(c))
        lab.wait_replay(points[-1])
    lab.stop_primary()
    promo=lab.promote()
    if not exact_cut(promo): raise RuntimeError('Unverified terminal cut')
    cut=promo['ancestor_end']
    return promo,{size:min(points,key=lambda start:abs(cut-start-size*MIB)) for size in (4,16,32,64,160)}


def run_trial(root,pg_bin,reader,second,model,block):
    result=root/f'{block}-{model}';result.mkdir()
    group=controller_path()
    with tempfile.TemporaryDirectory(dir=root) as td,tempfile.TemporaryDirectory(dir=second) as extra:
        with DiskLab(pg_bin,Path(td)/'db',Path(extra),model=='isolated-bytes') as lab:
            promo,starts=fixture(lab)
            wal=lab.standby_dir/'pg_wal';cut=promo['ancestor_end'];tli=promo['origin_tli']
            data_dev=disk_device(lab.standby_dir);wal_dev=disk_device(wal)
            if (data_dev!=wal_dev)!=(model=='isolated-bytes'): raise RuntimeError('Incorrect WAL placement')
            devs=sorted({data_dev,wal_dev})
            with lab.connect('standby') as fence, fence.transaction(), lab.connect('standby') as c:
                fence.execute('LOCK TABLE items IN SHARE MODE NOWAIT')
                pid=c.info.backend_pid
                sid=str(scalar(c,'SELECT system_identifier FROM pg_control_system()'))
                settings=c.execute("SELECT current_setting('debug_io_direct'),current_setting('io_method'),version()").fetchone()
                assert settings[0]=='data' and settings[1]=='sync' and 'PostgreSQL 18.7' in settings[2]
                (result/'setup.json').write_text(json.dumps(dict(promotion=promo,starts=starts,data_device=data_dev,
                    wal_device=wal_dev,settings=settings,system_identifier=sid),indent=2)+'\n')
                sizes=[0,4,16,32,64,160];random.Random(41+block).shuffle(sizes)
                for size in sizes:
                    for table in ('items','items_pkey'):
                        c.execute('SELECT * FROM pg_buffercache_evict_relation(%s::regclass)',(table,)).fetchone()
                    count=scalar(c,"SELECT count(*) FROM pg_buffercache WHERE reldatabase=(SELECT oid FROM pg_database WHERE datname=current_database()) AND relfilenode IN (pg_relation_filenode('items'),pg_relation_filenode('items_pkey'))")
                    if count: raise RuntimeError(f'{count} target buffers remain')
                    lo=starts.get(size,cut)
                    resident=0
                    for name,_,_ in segment_ranges(tli,min(starts.values()),cut):
                        with (wal/name).open('rb') as f:
                            os.fsync(f.fileno())
                            os.posix_fadvise(f.fileno(),0,0,os.POSIX_FADV_DONTNEED)
                    if size:
                        page=os.sysconf('SC_PAGE_SIZE')
                        for name,low,high in segment_ranges(tli,lo,cut):
                            base=low//page*page
                            with (wal/name).open('rb') as f:
                                resident+=resident_pages(f.fileno(),base,((high-base+page-1)//page)*page,page)
                        if resident: raise RuntimeError(f'{resident} pages of cold scan resident')
                    rng=random.Random(6700+block);keys=rng.sample(range(1,KEYS+1),256)
                    delays=[];charges=None;span_ns=None;digest=None;start_sector=None
                    spec=limits(group,devs,model,True)
                    try:
                        before=(group/'io.stat').read_text();db_before=raw_counter(pid,'read_bytes')
                        with tempfile.TemporaryFile(dir='/dev/shm') as capture:
                            started=time.monotonic()
                            proc=(subprocess.Popen([reader,wal,str(tli),str(lo),str(cut),str(SEG),sid],stdout=capture)
                                  if size else None)
                            # poll between requests; upper-bounds the finish time until service drains.
                            import threading
                            finishes=[]
                            def wait_reader():
                                code=proc.wait(120);finishes.append((code,time.monotonic()-started))
                            watcher=threading.Thread(target=wait_reader) if proc else None
                            if watcher: watcher.start()
                            for index,key in enumerate(keys):
                                due=started+index/128
                                time.sleep(max(0,due-time.monotonic()))
                                value=c.execute('SELECT value FROM items WHERE id=%s',(key,),prepare=True).fetchone()
                                delays.append(time.monotonic()-due)
                                assert value==(f'{key:012d}'+112*'v',)
                            if watcher:
                                watcher.join(125)
                                assert len(finishes)==1 and finishes[0][0]==0
                                span_ns=finishes[0][1];capture.seek(0)
                                digest=hashlib.sha256(capture.read()).hexdigest()
                            db_after=raw_counter(pid,'read_bytes')
                            after=(group/'io.stat').read_text()
                    finally: limits(group,devs,model,False)
                    record=dict(model=model,block=block,target_mib=size,span_bytes=cut-lo,decoder_s=span_ns,
                        decoder_sha256=digest,io_max=spec,nonresident_verified=bool(size),resident_pages=resident,
                        start_buffers=count,offered=256,correct=256,timely=sum(dt<=.075 for dt in delays),
                        service_delays_s=delays,sql_read_B=db_after-db_before,group_before=before,group_after=after)
                    (result/f'{size}.json').write_text(json.dumps(record,indent=2)+'\n')
                    print(model,block,size,record['timely'],span_ns,flush=True)


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    for opt in ('output','pg-bin','reader','second'): ap.add_argument('--'+opt,type=Path,required=True)
    args=ap.parse_args();args.output.mkdir(exist_ok=False)
    for b in (1,2):
        models=('shared-bytes','isolated-bytes','shared-iops')
        for model in models if b==1 else reversed(models):
            run_trial(args.output,args.pg_bin,args.reader,args.second,model,b)


if __name__=='__main__':
    main()
