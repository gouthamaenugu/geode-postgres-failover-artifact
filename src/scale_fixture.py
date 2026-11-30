"""Build a streaming pair with an unplanned surviving cut and a fixed read corpus."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import random
from threading import Event
import time

import psycopg

from evidence import prepare_evidence, summary_prefix
from pg_lab import flush_lsn, lsn_int, read_receipt_batch, read_wal_summaries, scalar
from study import exact_tail, summaries_for


def seed_items(lab, resident_keys: int, origin: str):
    with lab.connect("primary") as conn:
        conn.execute("""
            CREATE TABLE items (
                id integer,
                value text NOT NULL,
                padding text NOT NULL,
                PRIMARY KEY (id) INCLUDE (value)
            )
        """)
        conn.execute("ALTER TABLE items ALTER COLUMN padding SET STORAGE PLAIN")
        conn.execute("CREATE TABLE markers (payload text NOT NULL)")
        conn.execute("CREATE TABLE write_probe (note text PRIMARY KEY)")
        conn.execute(
            """
            INSERT INTO items
            SELECT i, lpad(i::text, 8, '0') || ':original', repeat('p', 5000)
            FROM generate_series(1, %s) AS i
            """,
            (resident_keys,),
        )
        conn.execute("VACUUM (FREEZE, ANALYZE) items")
        conn.execute("CHECKPOINT")
    lab.start_standby()

    keys = list(range(1, resident_keys + 1))
    with lab.connect("primary") as conn:
        conn.execute("INSERT INTO markers VALUES ('receipt floor')")
        floor = flush_lsn(conn)
        start = time.perf_counter()
        conn.execute("SELECT id, value FROM items WHERE id = ANY(%s)", (keys,)).fetchall()
        plain_fill_s = time.perf_counter() - start
        start = time.perf_counter()
        receipts = read_receipt_batch(conn, keys, origin=origin)
        receipt_fill_s = time.perf_counter() - start
        conn.execute("UPDATE items SET value = value || ':prefix' WHERE mod(id, 67) = 0")
        conn.execute("CHECKPOINT")
        conn.execute("INSERT INTO markers VALUES ('staging anchor')")
        lab.wait_replay(flush_lsn(conn))
    relations = {row["relation"] for row in receipts.values()}
    pages = {row["block"] for row in receipts.values()}
    if len(receipts) != resident_keys or len(pages) != resident_keys or len(relations) != 1:
        raise RuntimeError("The fixed resident set did not have one row per original heap block")
    return receipts, floor, relations.pop(), {"plain_s": plain_fill_s, "bracketed_s": receipt_fill_s}


def stage_summaries(standby, *, arm: str, relation: str, timeline: int, floor: int):
    """Use only already closed files, with the same observation point for all arms."""
    started = time.perf_counter()
    anchor = lsn_int(scalar(standby, "SELECT pg_last_wal_replay_lsn()"))
    files = read_wal_summaries(standby, relation) if arm == "summary" else []
    prefix = summary_prefix(summaries_for(files, relation), timeline, floor, anchor)
    state = standby.execute(
        "SELECT summarized_tli, summarized_lsn, pending_lsn FROM pg_get_wal_summarizer_state()"
    ).fetchone()
    return anchor, files, prefix, {
        "seconds": time.perf_counter() - started,
        "summarizer_state": [state[0], str(state[1]), str(state[2])],
        "covered_lsn_bytes": (prefix[-1].end if prefix else floor) - floor,
        "selected": [[item.timeline, item.start, item.end] for item in prefix],
    }


def _stream_writes(lab, first_ack: Event, finish: Event) -> dict:
    """Keep committing on the old primary until it is killed."""
    commits = 0
    max_ack = 0
    disconnect_time = None
    with lab.connect("primary") as conn:
        try:
            while not finish.is_set():
                conn.execute("INSERT INTO markers VALUES (repeat('m', 400))")
                max_ack = flush_lsn(conn)
                commits += 1
                first_ack.set()
                finish.wait(0.003)
        except (psycopg.OperationalError, psycopg.errors.AdminShutdown):
            disconnect_time = time.perf_counter()
    return {"acknowledged": commits, "highest_sampled_flush": max_ack,
            "disconnect_time": disconnect_time}


def crash_streaming_primary(lab, seed: int, *, before_fault=None):
    """Choose fault time without choosing, freezing or isolating the survivor cut."""
    first_ack, finish = Event(), Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        writer = pool.submit(_stream_writes, lab, first_ack, finish)
        try:
            if not first_ack.wait(5):
                raise RuntimeError("The background writer did not commit")
            # The paired source values must match. Replay these target-table
            # changes while allowing unrelated committed WAL to keep moving.
            with lab.connect("primary") as conn:
                with conn.transaction():
                    conn.execute("UPDATE items SET value = value || ':tail' WHERE mod(id, 487) = 0")
                    conn.execute("DELETE FROM items WHERE id IN (5, 29, 47, 101)")
                required = flush_lsn(conn)
            lab.wait_replay(required)
            if before_fault is not None:
                before_fault()
            delay = random.Random(seed).uniform(0.027, 0.081)
            time.sleep(delay)
            with lab.connect("standby") as standby:
                row = standby.execute("""
                    SELECT status, flushed_lsn, pg_last_wal_replay_lsn()
                    FROM pg_stat_wal_receiver
                """).fetchone()
            if row is None or row[0] != "streaming" or writer.done():
                raise RuntimeError("No active streaming primary at the fault")
            started = time.perf_counter()
            lab.stop_primary()
            down_s = time.perf_counter() - started
            promotion = lab.promote()
            promoted_s = time.perf_counter() - started
            work = writer.result(timeout=3)
            disconnected = work.pop("disconnect_time")
            if disconnected is None or work["acknowledged"] < 1:
                raise RuntimeError("The crash did not cut a live writer off")
        finally:
            finish.set()

    return started, promotion, {
        "delay_s": delay,
        "pre_fault_receive": lsn_int(row[1]),
        "pre_fault_replay": lsn_int(row[2]),
        "required_items_cut": required,
        "primary_down_s": down_s,
        "promoted_s": promoted_s,
        "writer": {**work, "disconnect_s": disconnected - started},
    }


def assemble_winner_proof(*, reader: Path, survivor: Path, prefix, origin: str,
                          relation: str, floor: int, promotion, binding: dict, system_identifier: int):
    """Certify only through the ancestor boundary read from the promoted pair."""
    from scale_wal import read_promoted_tail

    cut = promotion["ancestor_end"]
    begin = prefix[-1].end if prefix else floor
    timeline = promotion["origin_tli"]
    capture = read_promoted_tail(reader, survivor, timeline=timeline, start=begin, end=cut,
                                 system_identifier=system_identifier)
    evidence = prepare_evidence(
        origin=origin, relation=relation, timeline=timeline,
        floor=floor, cut=cut, summaries=prefix, tail=exact_tail(capture, relation, timeline),
    )
    return evidence.proof_for(
        epoch=binding["epoch"], surviving_timeline=timeline, replay_end=cut,
        fork_lsn=promotion["fork_lsn"], relation=binding["relation"],
    ), capture
