"""Time cache reads and reopening writes at four crash-relative fence budgets."""
import argparse
from contextlib import nullcontext
from pathlib import Path
import random
import tempfile
import time
from uuid import uuid4

from geode_lab import GeodeCluster
from managed_history import managed_proof, observe_winner, stage_managed
from pg_lab import PostgresLab, flush_lsn, read_receipt_batch
from scale_controls import RecoveryReads
from scale_pilot import Service
from scale_wal import build_reader
from study import GEODE_HOME, PG_BIN, new_run, write_json
from write_handoff import WriteHandoff
from write_handoff_witness import connect

DURATION = 4
RATE = 500
BATCH = 8
CACHE_KEYS = 4096
ORDER = [[0, .75, 1.5, 3], [3, 1.5, .75, 0], [1.5, 0, 3, .75], [.75, 3, 0, 1.5]]


def seed(lab, geode, budget, origin):
    with lab.connect("primary") as c:
        c.execute("CREATE ROLE recovery_writer LOGIN")
        c.execute("CREATE TABLE items(id integer PRIMARY KEY,value text NOT NULL)")
        c.execute("INSERT INTO items SELECT i,'value-'||i FROM generate_series(1,1048576) i")
        c.execute("VACUUM (FREEZE, ANALYZE) items")
        c.execute("CREATE TABLE markers(n text)")
        c.execute("GRANT SELECT ON items TO recovery_writer")
        if not budget:
            c.execute("GRANT INSERT,UPDATE,DELETE ON items TO recovery_writer")
    lab.start_standby()
    with lab.connect("primary") as c:
        c.execute("INSERT INTO markers VALUES ('floor')")
        floor = flush_lsn(c)
        receipts = read_receipt_batch(c,range(1,CACHE_KEYS+1),origin=origin)
        if budget:
            for start in range(1,CACHE_KEYS+1,512):
                assert geode.put({str(k):receipts[str(k)] for k in range(start,start+512)})
        c.execute("UPDATE items SET value='surviving' WHERE id=4001")
        c.execute("INSERT INTO markers VALUES ('end')")
        lab.wait_replay(flush_lsn(c))
    return floor, receipts['1']['relation']


def execute(lab, cluster, reader, budget, block, epoch):
    origin = str(uuid4())
    floor, relation = seed(lab, cluster, budget, origin)
    if budget:
        with lab.connect("standby") as replica:
            _, stage, _ = stage_managed(replica, lab, origin, relation, floor)
    rng = random.Random(9210+block)
    keys = [1 if i%8==0 else 4001 if i%31==0 else rng.randint(2,CACHE_KEYS)
            for i in range(DURATION*RATE)]
    start = time.monotonic()
    def elapsed():
        return time.monotonic()-start
    lab.stop_primary()
    promotion = lab.promote()
    assert promotion['ancestor_end']==promotion['replay_end']==promotion['fork_lsn']
    with lab.connect("standby") as db, connect(lab,"duration-writer",writer=True) as writer:
        connection = lambda: nullcontext(db)
        allowed = writer.execute("SELECT has_table_privilege('items','UPDATE')").fetchone()[0]
        assert allowed == (not budget)
        if budget:
            instance = observe_winner(db,lab,promotion,relation)
            binding = dict(epoch=epoch,origin=origin,relation=relation,floor=floor,
                           replay_end=promotion["ancestor_end"],complete=False,changed={})
            proof, route, _ = managed_proof(reader,stage,instance,binding,promotion)
            assert proof["complete"]
            cluster.install(proof)
            fixed = Service(cluster,RecoveryReads(db,binding),"summary",proof)
            service = WriteHandoff(cluster,connection,epoch=epoch,fixed_service=fixed)
        else:
            route = "live-sql"
            service = WriteHandoff(cluster,connection,epoch=epoch)
        ready = elapsed()
        samples = []
        commit = None
        first = set()
        for i in range(0,len(keys),BATCH):
            due = (i+BATCH-1)/RATE
            time.sleep(max(0,due-elapsed()))
            if commit is None and elapsed() >= budget:
                if budget:
                    service.resume_writes()
                assert writer.execute("UPDATE items SET value='post-cut' WHERE id=1").rowcount==1
                commit = elapsed()
            group = [str(k) for k in keys[i:i+BATCH]]
            answers = service.resolve(list(dict.fromkeys(group)))
            end = elapsed()
            for j,k in enumerate(group):
                value, path = answers[k]
                expected = ('post-cut' if commit is not None and k=='1' else
                            'surviving' if k=='4001' else 'value-'+k)
                assert value==expected
                if commit is not None:
                    assert path=='live-sql'
                if path=='certified':
                    first.add(k)
                samples.append([i+j,k,end,path,value])
        assert commit is not None
        return dict(block=block,budget_s=budget,epoch=epoch,proof_route=route,cut=promotion,
                    ready_s=ready,first_write_commit_s=commit,offered=len(keys),first_certified=len(first),
                    timely=sum(r[2]<=r[0]/RATE+.075 for r in samples),samples=samples)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--smoke',action='store_true')
    args=p.parse_args()
    run=new_run("fence-duration-smoke" if args.smoke else "fence-duration")
    order=[[0,.75]] if args.smoke else ORDER
    write_json(run/'protocol.json',dict(order=order,rate=RATE,duration=DURATION,batch=BATCH,
               rows=1048576,receipts=CACHE_KEYS,deadline_ms=75))
    reader=build_reader(PG_BIN)
    with tempfile.TemporaryDirectory() as private:
        runtime=Path(private)
        with GeodeCluster(GEODE_HOME,runtime/'geode') as cluster:
            epoch=1
            for b,budgets in enumerate(order,1):
                for idx,budget in enumerate(budgets):
                    with tempfile.TemporaryDirectory(dir=private) as dbdir:
                        with PostgresLab(PG_BIN,Path(dbdir)/'pg') as lab:
                            result=execute(lab,cluster,reader,budget,b,epoch)
                        write_json(run/f'{b}-{idx}.json',result)
                        print(run.name,b,budget,result['timely'],result['first_certified'],result['first_write_commit_s'],flush=True)
                    epoch+=2


if __name__=="__main__":
    main()
