"""Check checkpoint-based tail control on a real old-timeline range."""
import argparse
from uuid import uuid4
from pg_lab import PostgresLab,flush_lsn,read_receipt_batch,scalar
from natural_recovery import exact_cut
from scale_wal import build_reader,read_promoted_tail
from study import PG_BIN,new_run,write_json
from controlled_span import prepare_span,MIB


def main():
    arg=argparse.ArgumentParser(description=__doc__)
    arg.add_argument("sizes",type=int,nargs="+")
    args=arg.parse_args()
    run=new_run("controlled-tail")
    reader=build_reader(PG_BIN)
    rows=[]
    for target in args.sizes:
        origin=str(uuid4())
        with PostgresLab(PG_BIN,run/str(target)/"runtime") as lab:
            with lab.connect("primary") as c:
                c.execute("CREATE TABLE items (id int PRIMARY KEY,value text)")
                c.execute("INSERT INTO items SELECT i,'sample' FROM generate_series(1,500) i")
                c.execute("CHECKPOINT")
            lab.start_standby()
            with lab.connect("primary") as c:
                floor=flush_lsn(c)
                receipts=read_receipt_batch(c,[1,2],origin=origin)
                c.execute("UPDATE items SET value='changed' WHERE id=2")
            _,stage,stats=prepare_span(lab,origin,receipts["1"]["relation"],floor,target)
            lab.stop_primary()
            promo=lab.promote()
            assert exact_cut(promo)
            with lab.connect("standby") as winner:
                identifier=int(scalar(winner,"SELECT system_identifier FROM pg_control_system()"))
            start=stage.summaries[-1].end
            cut=promo["ancestor_end"]
            native=read_promoted_tail(reader,lab.standby_dir,timeline=lab.origin_tli,
                start=start,end=cut,system_identifier=identifier)
            assert native['end']==cut and abs(cut-start-target*MIB)<MIB
            rows.append(dict(target_mib=target,start=start,cut=cut,actual_span=cut-start,
                             records=len(native['records']),setup_s=stats['setup_s']))
        write_json(run/"spans.json",rows)
    print(run)


if __name__=="__main__":
    main()
