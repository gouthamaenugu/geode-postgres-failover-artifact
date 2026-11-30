"""Measure what happens when more resident pages need post-fault evidence."""

import statistics
import time

from evidence import receipt_on_cut
from pg_lab import PostgresLab, flush_lsn, read_receipt_batch
from pilot import page_headers
from study import PG_BIN, capture_with_summaries, new_run, write_json


def placed_rows(lab: PostgresLab, count: int):
    with lab.connect("primary") as conn:
        conn.execute("CREATE TABLE items (id int PRIMARY KEY, value text NOT NULL, padding text NOT NULL)")
        conn.execute("ALTER TABLE items ALTER COLUMN padding SET STORAGE PLAIN")
        conn.execute("CREATE TABLE markers (note text NOT NULL)")
        conn.execute(
            "INSERT INTO items SELECT i, 'row-' || i, repeat('a', 5000) "
            "FROM generate_series(1, %s) AS i", (count,),
        )
        conn.execute("VACUUM (FREEZE, ANALYZE) items")
        conn.execute("CHECKPOINT")
    lab.start_standby()
    with lab.connect("primary") as conn:
        conn.execute("INSERT INTO markers VALUES ('opening fence')")
        floor = flush_lsn(conn)
        lab.wait_replay(floor)
        receipts = read_receipt_batch(conn, range(1, count + 1))
        conn.execute("INSERT INTO markers SELECT repeat('unrelated-wal-', 24) FROM generate_series(1, 200)")
        conn.execute("CHECKPOINT")
        conn.execute("INSERT INTO markers VALUES ('closing fence')")
        lab.wait_replay(flush_lsn(conn))
    return receipts, floor


def run_pair(run, count: int, order: list[str]) -> dict:
    run.mkdir()
    with PostgresLab(PG_BIN, run / "runtime") as lab:
        receipts, floor = placed_rows(lab, count)
        relation = next(iter(receipts.values()))["relation"]
        blocks = sorted({receipt["block"] for receipt in receipts.values()})
        if len(blocks) != count:
            raise RuntimeError("Expected one distinct heap page per cached row")
        cut = lab.isolate_standby()

        # Treat preparation as fault-time work. The original primary is
        # already stopped when either strategy starts.
        lab.stop_primary()
        times = {}
        with lab.connect("standby") as survivor:
            for arm in order:
                start = time.perf_counter()
                if arm == "summary":
                    source, evidence = capture_with_summaries(
                        survivor, origin="old", relation=relation,
                        timeline=lab.origin_tli, floor=floor, cut=cut,
                    )
                else:
                    page_map = page_headers(survivor, blocks)
                times[arm] = time.perf_counter() - start
        promotion = lab.promote()
        proof = source.proof_for(epoch=1, surviving_timeline=promotion["origin_tli"],
                                 replay_end=promotion["ancestor_end"],
                                 fork_lsn=promotion["fork_lsn"], relation=relation)
        if not proof["complete"] or not source.summary_count:
            raise RuntimeError("Expected real complete stock summary evidence")
        with lab.connect("standby") as winner:
            exact = {str(key): value for key, value in winner.execute("SELECT id, value FROM items")}
        certified = {}
        for arm, marks in (("summary", proof["changed"]), ("page", page_map)):
            accepted = [
                (key, item["value"]) for key, item in receipts.items()
                if receipt_on_cut(item, proof) and marks.get(str(item["block"]), 0) <= item["lo"]
            ]
            certified[arm] = len(accepted)
            if any(exact[key] != value for key, value in accepted):
                raise RuntimeError(f"{arm} admitted a stale value")
        write_json(run / "wal-evidence.json", evidence)
    metrics = {
        "resident_pages": count, "order": order, "preparation_s": times, "certified": certified,
        "stock_summaries": source.summary_count, "exact_tail_bytes": source.tail_bytes,
        "page_control_probes": len(page_map), "summary_data_page_probes": 0,
        "winning_cut": cut,
    }
    write_json(run / "metrics.json", metrics)
    print(run.name, times, certified, flush=True)
    return metrics


def main() -> None:
    run = new_run("preparation")
    print(f"Evidence directory: {run}", flush=True)
    sizes = [512, 8192]
    orders = [["summary", "page"], ["page", "summary"], ["summary", "page"], ["page", "summary"]]
    write_json(run / "protocol.json", {
        "purpose": "explain evidence collection cost after the primary is gone",
        "sizes": sizes, "orders": orders,
        "conditions": "same surviving cut, one cached key per physical block, unrelated logged writes",
        "scope": "diagnostic; the read availability gate is decided by the frozen Geode pilot",
    })
    pairs = [
        run_pair(run / f"{size}-{index}", size, order)
        for size in sizes for index, order in enumerate(orders, 1)
    ]
    medians = {
        str(size): {
            arm: statistics.median(pair["preparation_s"][arm] for pair in pairs if pair["resident_pages"] == size)
            for arm in ("summary", "page")
        } for size in sizes
    }
    write_json(run / "result.json", {"episodes": pairs, "median_preparation_s": medians})
    print(medians, flush=True)


if __name__ == "__main__":
    main()
