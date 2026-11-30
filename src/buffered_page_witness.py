"""Compare a real replayed dirty buffer with the underlying synthetic heap block."""
import json
from pathlib import Path
import tempfile

from pg_lab import PostgresLab, flush_lsn, lsn_int, read_receipt
from scale_controls import _bounded_page_lsns
from study import PG_BIN, new_run, write_json


def inspect(session, block):
    memory=_bounded_page_lsns(session,[block])[block]
    disk, dirty, val = session.execute("""
      SELECT (page_header(pg_read_binary_file(pg_relation_filepath('items'), %s, 8192))).lsn,
             (SELECT isdirty FROM pg_buffercache WHERE reldatabase=
                 (SELECT oid FROM pg_database WHERE datname=current_database())
                AND relfilenode=pg_relation_filenode('items') AND relforknumber=0 AND relblocknumber=%s),
             (SELECT value FROM items WHERE id=1)""",(8192*block,block)).fetchone()
    return dict(buffer_lsn=memory,file_lsn=lsn_int(disk),dirty=dirty,sql_value=val)


def main():
    output=new_run("buffered-page-witness")
    with tempfile.TemporaryDirectory() as runtime, PostgresLab(PG_BIN,Path(runtime)/'pg') as lab:
        with lab.connect('primary') as primary:
            primary.execute('CREATE EXTENSION IF NOT EXISTS pageinspect')
            primary.execute('CREATE EXTENSION pg_buffercache')
            primary.execute('CREATE TABLE items(id integer PRIMARY KEY, value text NOT NULL)')
            primary.execute("INSERT INTO items VALUES(1,'before')")
            primary.execute('VACUUM (FREEZE,ANALYZE) items')
            primary.execute('CHECKPOINT')
        lab.start_standby()
        with lab.connect('primary') as primary, lab.connect('standby') as standby:
            receipt=read_receipt(primary,1)
            block=receipt['block']
            baseline=inspect(standby,block)
            primary.execute("UPDATE items SET value='after' WHERE id=1")
            target=flush_lsn(primary)
            lab.wait_replay(target)
            replayed=inspect(standby,block)
        assert replayed['dirty'] and replayed['sql_value']=='after'
        assert replayed['file_lsn']<=receipt['lo']<replayed['buffer_lsn']
        lab.stop_primary()
        promoted=lab.promote()
        with lab.connect('standby') as winner:
            with winner.transaction():
                winner.execute('LOCK TABLE items IN SHARE MODE')
                fenced=inspect(winner,block)
        assert fenced['buffer_lsn']>receipt['lo'] and fenced['sql_value']=='after'
        assert target<=promoted['fork_lsn']==promoted['replay_end']
        result=dict(block=block,L=receipt['lo'],U=receipt['hi'],xmax=receipt['xmax'],target=target,
                    cut=promoted['fork_lsn'],before=baseline,replayed=replayed,winner=fenced)
        write_json(output/'checks.json',result)
        print(output, json.dumps(result))


if __name__=='__main__':
    main()
