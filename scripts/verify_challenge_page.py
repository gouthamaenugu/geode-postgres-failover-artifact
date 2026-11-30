#!/usr/bin/env python3
"""Exercise SQL-first guarded pages on a real PostgreSQL pair and two Geode owners."""
from concurrent.futures import Future
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from challenge_page import PageReads, PageService, archive_page, hold_fence, page_stage, page_winner, publish_page
from challenge_page_audit import audit_page
from matched_serving import RecordedCluster, independent_projection
from pg_lab import PostgresLab, flush_lsn, read_receipt_batch
from pilot import relation_identity
from study import GEODE_HOME, PG_BIN, write_json


def run(path):
    keys = [1, 16, 17, 18, 35, 50, 65, 85, 90, 99, 105, 110, 117]
    origin, epoch = "page-smoke-origin", 7
    with RecordedCluster(GEODE_HOME, path / "geode") as geode, PostgresLab(PG_BIN, path / "pair") as lab:
        with lab.connect("primary") as writer:
            writer.execute("CREATE TABLE items(id int PRIMARY KEY, value text NOT NULL, padding text)")
            writer.execute("ALTER TABLE items ALTER COLUMN padding SET STORAGE PLAIN")
            writer.execute("""INSERT INTO items SELECT i, 'original-' || i, repeat('x',512)
                              FROM generate_series(1,160) i""")
            writer.execute("CREATE TABLE write_probe(id int)")
            writer.execute("VACUUM (FREEZE, ANALYZE) items")
            writer.execute("CHECKPOINT")
        lab.start_standby()
        with lab.connect("primary") as writer:
            writer.execute("SELECT id FROM items WHERE id = 65 FOR UPDATE")
            floor = flush_lsn(writer)
            receipts = read_receipt_batch(writer, keys, origin=origin)
            if receipts["65"]["xmax"] == 0:
                raise ValueError("The fixture did not expose the locked row's raw xmax")
            del receipts["99"]
            receipts["50"]["origin"] = "other-origin"
            receipts["85"]["hi"] = floor - 1
            receipts["90"]["relation"] = "another-relation"
            receipts["105"]["block"] = 100000
            receipts["110"]["xmax"] = "0"
            relation = relation_identity(writer)
            writer.execute("UPDATE items SET value='updated' WHERE id=35")
            writer.execute("DELETE FROM items WHERE id=117")
            lab.wait_replay(flush_lsn(writer))
        with lab.connect("standby") as standby:
            staged = page_stage(standby, lab, origin, relation, floor)
        if not geode.put(receipts):
            raise ValueError("Fixture receipt fill failed")
        started = time.perf_counter()
        lab.stop_primary()
        promotion = lab.promote()
        binding = {"origin": origin, "epoch": epoch, "floor": floor, "relation": relation,
                   "replay_end": promotion["ancestor_end"], "complete": False, "changed": {}}
        with lab.connect("standby") as winner, hold_fence(lab) as guard:
            witness = page_winner(winner, lab, promotion, binding, staged, guard)
            if not witness["verified"] or page_winner(winner, lab, promotion, binding, staged, -1)["verified"]:
                raise ValueError(f"Winner fence or lineage mismatch: {witness}")
            different = {**staged, "origin": "other"}
            if page_winner(winner, lab, promotion, binding, different, guard)["verified"]:
                raise ValueError("Wrong receipt issuer passed winner admission")
            try:
                with winner.transaction():
                    winner.execute("LOCK TABLE items IN ROW EXCLUSIVE MODE NOWAIT")
            except psycopg.errors.LockNotAvailable:
                pass
            else:
                raise ValueError("A writer could acquire its target relation lock")
            winner.execute("INSERT INTO write_probe VALUES (1)")
            ack = time.perf_counter() - started
            reads = PageReads(winner, binding)
            future = Future()
            service = PageService(geode, reads, binding, future, started)
            oracle = independent_projection(winner, keys)
            geode.foreground = []
            observed = []
            def resolve(ids):
                result = service.resolve([str(key) for key in ids])
                if any(value != oracle[key] for key, (value, _) in result.items()):
                    raise ValueError("A guarded-page reply disagrees with the promoted SQL oracle")
                observed.append((time.perf_counter() - started, {k: v[1] for k, v in result.items()}))
                return [v[1] for v in result.values()]

            service_started = time.perf_counter() - started
            if resolve([1]) != ["source"]:
                raise ValueError("Page arm did not serve SQL before publication")
            publication = publish_page(geode, binding, witness, started)
            future.set_result(publication)
            if (geode.put({"16": {**receipts["16"], "value": "wrong"}}, expected_epoch=epoch-1)
                    or not all(geode.put({"16": receipts["16"]}, expected_epoch=epoch) for _ in range(2))):
                raise ValueError("Duplicate or stale Geode refill handling failed")
            if resolve([1, 16, 17, 35, 50, 65, 85, 90, 99, 105, 110, 117]) != [
                    "source", "certified", "certified", *(["source"] * 9)]:
                raise ValueError("Unexpected clean/dirty/refusal routes")
            probes_before = reads.page_queries
            if resolve([18, 65, 16]) != ["certified", "source", "certified"] or reads.page_queries != probes_before:
                raise ValueError("A previously checked page or key was re-probed")
            finished = time.perf_counter() - started
            metrics = {"arm": "page", "epoch": epoch, "promotion": promotion, "write_ack_s": ack,
                       "target_fence": True, "target_fence_pid": guard,
                       "activated_s": service.activated_s, "service_started_s": service_started,
                       "service_finished_s": finished, "resource_finished_s": finished,
                       "memo_hits": service.memo_hits, "geode_keys": service.geode_keys,
                       "geode_queries": service.region_queries, **reads.measure()}
            archive_page(path, staged, witness, publication, reads, receipts)
            write_json(path / "serving.json", {"batches": service.batches, "geode": geode.foreground,
                                              "sql": reads.queries})
            write_json(path / "background.json", {"binding": binding, "result": None, "summaries": []})
            geode.foreground = None
            counts = audit_page(path, metrics, observed, oracle)
            if counts["page_refusals"] != {"xmax": 1, "bracket": 1, "origin": 1, "relation": 1,
                                           "page-lsn": 3, "malformed": 1, "missing-entry": 1}:
                raise ValueError(f"Refusal counts differ: {counts}")
            return counts


if __name__ == "__main__":
    with TemporaryDirectory(prefix="guarded-page-smoke-") as directory:
        print(run(Path(directory)))
