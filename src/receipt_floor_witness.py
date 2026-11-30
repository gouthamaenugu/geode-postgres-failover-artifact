"""Replay a rolling floor and external text values across a physical promotion."""
from hashlib import sha256
from uuid import uuid4

from psycopg import sql
from evidence import receipt_on_cut
from natural_recovery import exact_cut, make_physical_proof
from pg_lab import PostgresLab, flush_lsn, read_receipt_batch, scalar
from pilot import relation_identity
from receipt_floor import choose_floor
from scale_wal import build_reader
from study import PG_BIN, current_projection, new_run, write_json


def main():
    run = new_run("floor-toast")
    origin = str(uuid4())
    binary = build_reader(PG_BIN)
    with PostgresLab(PG_BIN, run / "runtime") as lab:
        with lab.connect("primary") as c:
            c.execute("CREATE TABLE items (id int PRIMARY KEY, value text NOT NULL, padding text NOT NULL)")
            c.execute("ALTER TABLE items ALTER COLUMN value SET STORAGE EXTERNAL")
            c.execute("ALTER TABLE items ALTER COLUMN padding SET STORAGE PLAIN")
            c.execute("INSERT INTO items SELECT i,repeat(md5(i::text),375),repeat('x',5000) FROM generate_series(1,5) i")
            c.execute("CREATE TABLE markers (payload text)")
            c.execute("ALTER TABLE markers ALTER COLUMN payload SET STORAGE PLAIN")
            c.execute("VACUUM (FREEZE, ANALYZE) items")
            c.execute("CHECKPOINT")
            toast_name = scalar(c, "SELECT reltoastrelid::regclass::text FROM pg_class WHERE oid='items'::regclass")
            toast_relation = sql.Identifier(*toast_name.split("."))
            chunks = scalar(c, sql.SQL("SELECT count(*) FROM {}").format(toast_relation))
            assert chunks > 0
        lab.start_standby()
        with lab.connect("primary") as c:
            c.execute("INSERT INTO markers VALUES ('first boundary')")
            first = flush_lsn(c)
            old = read_receipt_batch(c, range(1,6), origin=origin)
            c.execute("INSERT INTO markers SELECT repeat('z',7000) FROM generate_series(1,350)")
            second = flush_lsn(c)
            fresh = read_receipt_batch(c, [2,3,4,5], origin=origin)
            c.execute("UPDATE items SET value = repeat('n',16000) WHERE id=3")
            c.execute("DELETE FROM items WHERE id=4")
            c.execute("UPDATE items SET padding='new' WHERE id=5")
            lab.wait_replay(flush_lsn(c))
        lab.stop_primary()
        promo = lab.promote()
        assert exact_cut(promo)
        cut = promo["ancestor_end"]
        budget = 1024**2
        floor = choose_floor(first,cut,budget,[second])
        assert floor == second and cut-first > budget
        with lab.connect("standby") as winner, winner.transaction():
            winner.execute("LOCK TABLE items IN SHARE MODE NOWAIT")
            identifier = int(scalar(winner,"SELECT system_identifier FROM pg_control_system()"))
            relation = relation_identity(winner)
            binding = dict(epoch=1,origin=origin,relation=relation,floor=floor,replay_end=cut,complete=False,changed={})
            proof,route,_ = make_physical_proof(binary,lab,[],relation,floor,promo,binding,identifier)
            assert proof["complete"]
            receipts = old | fresh
            oracle = current_projection(winner,list(receipts))
            outcomes = {}
            for key,row in receipts.items():
                passed = receipt_on_cut(row,proof) and proof["changed"].get(str(row["block"]),0) <= row["lo"]
                assert passed == (key == "2")
                if passed:
                    assert row["value"] == oracle[key]
                outcomes[key] = dict(certified=passed,lower=row["lo"],raw_xmax=row["xmax"],
                    oracle_hash=sha256(oracle[key].encode()).hexdigest() if oracle[key] is not None else None)
            assert oracle["3"] == "n"*16000 and oracle["4"] is None and oracle["5"] == old["5"]["value"]
            write_json(run/"witness.json",dict(promotion=promo,floor_before=first,floor_after=floor,cut=cut,
                max_span_bytes=budget,old_span=cut-first,new_span=cut-floor,route=route,
                external_chunk_rows=chunks,receipt_value_bytes=len(old["2"]["value"]),outcomes=outcomes))
    print(run)


if __name__ == "__main__":
    main()
