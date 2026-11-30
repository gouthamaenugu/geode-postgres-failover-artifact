"""Exercise cross-page key changes, WAL continuation and exact SQL fallback."""

import subprocess
import time
from types import SimpleNamespace

from geode_lab import GeodeCluster
from natural_recovery import exact_cut, make_physical_proof
from pg_lab import PostgresLab, flush_lsn, read_receipt_batch, scalar
from pilot import relation_identity
from scale_controls import RecoveryReads
from scale_pilot import Service
from scale_wal import build_reader, read_promoted_tail
from study import GEODE_HOME, PG_BIN, current_projection, new_run, write_json


def source_state(lab, geode):
    with lab.connect("primary") as conn:
        conn.execute("CREATE TABLE items (id integer PRIMARY KEY, value text NOT NULL)")
        conn.execute("ALTER TABLE items ALTER COLUMN value SET STORAGE PLAIN")
        conn.execute("CREATE TABLE markers (note text)")
        conn.execute("INSERT INTO items SELECT i, repeat('w', 5000) FROM generate_series(1, 32) i")
        conn.execute("VACUUM (FREEZE, ANALYZE) items")
        conn.execute("CHECKPOINT")
    lab.start_standby()
    with lab.connect("primary") as conn:
        conn.execute("INSERT INTO markers VALUES ('start')")
        floor = flush_lsn(conn)
        receipts = read_receipt_batch(conn, [1, 17])
        if not geode.put(receipts):
            raise RuntimeError("Could not cache the original receipts")
        conn.execute("UPDATE items SET id = 117, value = repeat('z', 5000) WHERE id = 17")
        conn.execute("INSERT INTO markers VALUES ('after key move')")
        lab.wait_replay(flush_lsn(conn))
    return floor, receipts


def check_continuation(reader, lab, capture, source_id, block_size):
    records = capture["records"]
    for index, record in enumerate(records[:-1]):
        boundary = (record["start"] // block_size + 1) * block_size
        if record["end"] > boundary:
            break
    else:
        raise RuntimeError("The native capture has no record crossing a WAL page boundary")
    args = {
        "timeline": capture["timeline"], "end": capture["end"],
        "system_identifier": source_id,
    }
    resumed = read_promoted_tail(reader, lab.standby_dir, start=record["end"], **args)
    assert resumed["predecessor"] == {"start": record["start"], "end": record["end"]}
    assert resumed["records"] == records[index + 1:]
    try:
        read_promoted_tail(reader, lab.standby_dir, start=boundary, **args)
    except (subprocess.SubprocessError, ValueError) as error:
        detail = getattr(error, "stderr", "") or str(error)
    else:
        raise RuntimeError("The reader accepted a start within a native WAL continuation")
    return {
        "native_record": record, "wal_page_boundary": boundary,
        "accepted_start": record["end"], "accepted_suffix_records": len(resumed["records"]),
        "rejected_start": boundary, "diagnostic": detail.strip(),
    }


def main():
    run = new_run("native-admission")
    reader = build_reader(PG_BIN)
    with (
        GeodeCluster(GEODE_HOME, run / "runtime" / "geode") as geode,
        PostgresLab(PG_BIN, run / "runtime" / "postgres") as lab,
    ):
        floor, receipts = source_state(lab, geode)
        relation = receipts["17"]["relation"]
        lab.stop_primary()
        promotion = lab.promote()
        if not exact_cut(promotion):
            raise RuntimeError("No verified exact native old-lineage cut")
        with lab.connect("standby") as winner:
            identifier = int(scalar(winner, "SELECT system_identifier FROM pg_control_system()"))
            binding = {
                "epoch": 1, "origin": receipts["17"]["origin"], "relation": relation_identity(winner),
                "floor": floor, "replay_end": promotion["ancestor_end"], "complete": False, "changed": {},
            }
            if binding["relation"] != relation:
                raise RuntimeError("The relation changed during promotion")
            empty = run / "runtime" / "empty-reader-view"
            (empty / "pg_wal").mkdir(parents=True)
            reads = RecoveryReads(winner, binding)
            begin = time.perf_counter()
            missing, route, failures = make_physical_proof(
                reader, SimpleNamespace(standby_dir=empty), [], relation, floor, promotion,
                binding, identifier,
            )
            failed_s = time.perf_counter() - begin
            geode.install(missing)
            service = Service(geode, reads, "summary", missing)
            fallback = service.resolve(["1", "17", "117"])
            fallback_s = time.perf_counter() - begin
            oracle = current_projection(winner, ["1", "17", "117"])
            assert route == "demand-sql" and not missing["complete"] and failures[0]["error"]
            assert all(value == oracle[key] and path == "source" for key, (value, path) in fallback.items())
            assert reads.row_queries == 1
            assert oracle["1"] == receipts["1"]["value"] and oracle["17"] is None
            assert oracle["117"] == "z" * 5000

            proof, route, attempts = make_physical_proof(
                reader, lab, [], relation, floor, promotion, binding | {"epoch": 2}, identifier
            )
            assert route == "full-wal" and proof["complete"]
            capture = attempts[0]["capture"]
            page_size = int(scalar(winner, "SHOW wal_block_size"))
            continuation = check_continuation(reader, lab, capture, identifier, page_size)
            replacement_block = int(scalar(
                winner, "SELECT split_part(ltrim(ctid::text, '('), ',', 1)::integer FROM items WHERE id = 117"
            ))
            assert replacement_block != receipts["17"]["block"]
            page_refs = [
                b for b in capture["blocks"] if b["relation"] == relation and b["fork"] == 0
            ]
            by_start = {}
            for tag in page_refs:
                by_start.setdefault(tag["start"], set()).add(tag["block"])
            matching, = [
                record for record in capture["records"]
                if record["type"].startswith("UPDATE") and
                {receipts["17"]["block"], replacement_block} <= by_start.get(record["start"], set())
            ]
            geode.install(proof)
            decisions = geode.query(["1", "17"], 2)
            assert decisions["1"]["certified"] and decisions["17"]["reason"] == "changed-page"
            assert matching["end"] > receipts["17"]["lo"]

    write_json(run / "checks.json", {
        "promotion": promotion, "receipt": receipts["17"], "replacement_block": replacement_block,
        "update": matching, "update_main_blocks": sorted(by_start[matching["start"]]),
        "old_receipt_decision": decisions["17"], "unchanged_certified": decisions["1"]["certified"],
        "wal_continuation": continuation, "missing_view": "empty reader directory; intact promoted source",
        "missing_attempts": failures, "fallback_values": {k: v[0] for k, v in fallback.items()},
        "fallback_paths": {k: v[1] for k, v in fallback.items()}, "sql_batches": reads.row_queries,
        "failed_reader_s": failed_s, "failure_to_exact_values_s": fallback_s,
    })
    print(run / "checks.json", flush=True)


if __name__ == "__main__":
    main()
