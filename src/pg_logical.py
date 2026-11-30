"""Exact-key comparison using the stock pgoutput plugin on a physical standby."""

from __future__ import annotations

import argparse
import json
import struct
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from pg_lab import PostgresLab, flush_lsn, lsn_int, lsn_text, scalar


@dataclass(frozen=True)
class LogicalSource:
    slot: str
    publication: str
    table: str
    relation_oid: int
    initialized_lsn: int
    setup_ns: int


def _check_publication(
    conn: psycopg.Connection, publication: str, table: str
) -> int:
    rows = conn.execute(
        """
        SELECT t.schemaname::text, t.tablename::text, t.attnames::text[], t.rowfilter,
               p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
          FROM pg_publication p
          JOIN pg_publication_tables t USING (pubname)
         WHERE p.pubname = %s
        """,
        (publication,),
    ).fetchall()
    if rows != [("public", table, ["id"], None, True)]:
        raise RuntimeError(f"Unexpected exact-key publication definition: {rows}")
    relation = conn.execute(
        """
        SELECT c.oid, c.relkind, c.relpersistence, c.relreplident,
               EXISTS (
                   SELECT FROM pg_index i
                   JOIN pg_attribute a ON a.attrelid = i.indrelid AND i.indkey[0] = a.attnum
                   WHERE i.indrelid = c.oid AND i.indisprimary AND i.indisvalid
                     AND i.indnkeyatts = 1 AND a.attname = 'id'
                     AND a.atttypid = 'integer'::regtype
               )
          FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = 'public' AND c.relname = %s
        """,
        (table,),
    ).fetchone()
    if not relation or relation[1:] != ("r", "p", "d", True):
        raise RuntimeError(f"Exact-key control requires a logged heap with an integer id primary key: {relation}")
    return relation[0]


def setup_logical_source(
    lab: PostgresLab,
    table: str = "items",
    *,
    publication: str = "pilot_keys",
    slot: str = "pilot_keys",
) -> LogicalSource:
    """Create a key-only publication and a local-to-survivor slot before any receipts."""
    if lab.wal_level != "logical":
        raise ValueError("The exact-key control requires the common run to use wal_level=logical")
    started = time.perf_counter_ns()
    with lab.connect("primary") as primary:
        primary.execute(
            sql.SQL("CREATE PUBLICATION {} FOR TABLE public.{} (id)").format(
                sql.Identifier(publication), sql.Identifier(table)
            )
        )
        relation_oid = _check_publication(primary, publication, table)
        publication_end = flush_lsn(primary)
    lab.wait_replay(publication_end)
    with lab.connect("standby") as standby:
        standby.execute("ALTER SYSTEM SET hot_standby_feedback TO 'on'")
        standby.execute("SELECT pg_reload_conf()")

    def create_slot() -> int:
        with lab.connect("standby") as standby:
            standby.execute("SET statement_timeout = '12s'")
            return lsn_int(
                scalar(
                    standby,
                    "SELECT lsn FROM pg_create_logical_replication_slot(%s, 'pgoutput')",
                    (slot,),
                )
            )

    with ThreadPoolExecutor(max_workers=1) as executor:
        create = executor.submit(create_slot)
        with lab.connect("primary") as primary:
            for _ in range(35):
                if create.done():
                    break
                primary.execute("SELECT pg_log_standby_snapshot()")
                # The committed logical marker flushes the snapshot record without
                # touching any relation in the key-only publication.
                primary.execute(
                    "SELECT pg_logical_emit_message(true, 'pilot-snapshot', 'initialize')"
                )
                time.sleep(0.05)
        initialized = create.result(timeout=13)
    return LogicalSource(
        slot, publication, table, relation_oid, initialized, time.perf_counter_ns() - started
    )


def _slot_state(conn: psycopg.Connection, slot: str) -> tuple[int, int]:
    row = conn.execute(
        """
        SELECT confirmed_flush_lsn, restart_lsn, plugin, invalidation_reason, active
          FROM pg_replication_slots
         WHERE slot_name = %s AND slot_type = 'logical' AND database = current_database()
        """,
        (slot,),
    ).fetchone()
    if not row or row[0] is None or row[1] is None or row[2:] != ("pgoutput", None, False):
        raise RuntimeError(f"Exact-key slot is unavailable, invalidated, or in use: {row}")
    return lsn_int(row[0]), lsn_int(row[1])


def _cstring(packet: bytes, offset: int) -> tuple[bytes, int]:
    end = packet.index(0, offset)
    return packet[offset:end], end + 1


def _check_relation_message(packet: bytes, source: LogicalSource) -> None:
    oid = struct.unpack_from(">I", packet, 1)[0]
    namespace, cursor = _cstring(packet, 5)
    name, cursor = _cstring(packet, cursor)
    identity, count = struct.unpack_from(">cH", packet, cursor)
    flags = packet[cursor + 3]
    column, end = _cstring(packet, cursor + 4)
    type_oid, _ = struct.unpack_from(">Ii", packet, end)
    if not (
        oid == source.relation_oid and namespace == b"public" and name.decode() == source.table
        and identity == b"d" and count == 1 and flags == 1 and column == b"id"
        and type_oid == 23 and end + 8 == len(packet)
    ):
        raise RuntimeError("Logical output declared an unexpected relation or key shape")


def _read_key(packet: bytes, offset: int, markers: bytes) -> tuple[int, int]:
    if packet[offset] not in markers:
        raise RuntimeError("Unexpected key tuple marker in pgoutput")
    count, encoding, length = struct.unpack_from(">HcI", packet, offset + 1)
    end = offset + 8 + length
    if count != 1 or encoding != b"t" or end > len(packet):
        raise RuntimeError("Expected one nonnull text-encoded replication key")
    return int(packet[offset + 8:end].decode("ascii")), end


def _packet_keys(packet: bytes, source: LogicalSource) -> list[int]:
    oid = struct.unpack_from(">I", packet, 1)[0]
    if oid != source.relation_oid:
        raise RuntimeError("Logical change belongs to a different relation")
    operation = packet[:1]
    if operation == b"D":
        key, end = _read_key(packet, 5, b"K")
        keys = [key]
    elif operation == b"U" and packet[5:6] == b"K":
        old, after_old = _read_key(packet, 5, b"K")
        key, end = _read_key(packet, after_old, b"N")
        keys = [old, key]
    else:
        key, end = _read_key(packet, 5, b"N")
        keys = [key]
    if end != len(packet):
        raise RuntimeError("Unexpected bytes after a logical key tuple")
    return keys


def _decode_keys(
    packets: list[tuple],
    source: LogicalSource,
    floor: int,
    cut: int,
) -> tuple[dict[str, int], list[dict[str, Any]]]:
    last_touch: dict[str, int] = {}
    committed = []
    begun: tuple[int, int] | None = None
    relation_seen = False
    mutations: list[tuple[str, list[int]]] = []
    for _, xid, packet in packets:
        kind = packet[:1]
        if kind == b"B":
            begin_lsn, _, begin_xid = struct.unpack(">QqI", packet[1:])
            if begun is not None or begin_xid != int(xid):
                raise RuntimeError("Nested or inconsistent pgoutput transaction begin")
            begun = begin_lsn, begin_xid
        elif kind == b"R":
            if begun is None:
                raise RuntimeError("Relation metadata arrived outside a transaction")
            _check_relation_message(packet, source)
            relation_seen = True
        elif kind in {b"I", b"U", b"D"}:
            if begun is None or not relation_seen:
                raise RuntimeError("Logical change lacks a transaction or relation description")
            mutations.append((kind.decode("ascii"), _packet_keys(packet, source)))
        elif kind == b"C":
            flags, commit, end, _ = struct.unpack(">BQQq", packet[1:])
            if flags or begun != (commit, int(xid)) or not commit < end <= cut:
                raise RuntimeError("Inconsistent commit frame or an out-of-scope transaction")
            if end > floor:
                for _, keys in mutations:
                    for key in keys:
                        last_touch[str(key)] = max(last_touch.get(str(key), 0), end)
                committed.append({"xid": int(xid), "commit": commit, "end": end, "mutations": mutations})
            begun = None
            mutations = []
        else:
            # Truncation, protocol extensions, replication origins and streamed
            # transactions are outside the fixed-schema experiment.
            raise RuntimeError(f"Unexpected pgoutput frame {kind!r}")
    if begun is not None:
        raise RuntimeError("Logical stream ended with an incomplete committed transaction")
    return last_touch, committed


def read_exact_key_changes(
    standby: psycopg.Connection,
    source: LogicalSource,
    floor: int | str,
    cut: int | str,
) -> dict[str, Any]:
    """Consume this slot once through a verified replay end and fold committed key touches."""
    started = time.perf_counter_ns()
    floor, cut = lsn_int(floor), lsn_int(cut)
    if not scalar(standby, "SELECT pg_is_in_recovery()"):
        raise RuntimeError("Read logical changes on the isolated winning standby before promotion")
    if not source.initialized_lsn <= floor <= cut:
        raise ValueError("Logical slot does not cover the proposed floor and cut")
    replay = lsn_int(scalar(standby, "SELECT pg_last_wal_replay_lsn()"))
    if replay != cut:
        raise RuntimeError("Requested cut differs from completed standby replay")
    if _check_publication(standby, source.publication, source.table) != source.relation_oid:
        raise RuntimeError("Key publication identifies another relation at the recovery cut")
    before, restart = _slot_state(standby, source.slot)
    if not source.initialized_lsn <= before <= floor:
        raise RuntimeError("Slot cursor skipped needed logical changes")
    packets = standby.execute(
        """
        SELECT lsn, xid, data
          FROM pg_logical_slot_get_binary_changes(
              %s, %s::pg_lsn, NULL, 'proto_version', '1', 'publication_names', %s,
              'messages', 'false', 'streaming', 'off', 'binary', 'false'
          )
        """,
        (source.slot, lsn_text(cut), source.publication),
    ).fetchall()
    after, _ = _slot_state(standby, source.slot)
    if after != cut:
        raise RuntimeError(f"Slot consumed through {lsn_text(after)} instead of {lsn_text(cut)}")
    last_touch, committed = _decode_keys(packets, source, floor, cut)
    return {
        "complete": True,
        "floor": floor,
        "end": cut,
        "slot": asdict(source),
        "slot_start": before,
        "slot_restart": restart,
        "slot_confirmed_end": after,
        "wal_span_bytes": cut - restart,
        "packets": len(packets),
        "pgoutput_bytes": sum(len(data) for _, _, data in packets),
        "capture_ns": time.perf_counter_ns() - started,
        "last_touch": last_touch,
        "committed": committed,
    }


def demo(pg_bin: Path, output: Path) -> dict[str, Any]:
    output.mkdir(parents=True, exist_ok=False)
    with PostgresLab(pg_bin, output / "runtime", wal_level="logical") as lab:
        with lab.connect("primary") as primary:
            primary.execute("CREATE TABLE items (id integer PRIMARY KEY, value text NOT NULL)")
            primary.execute(
                "INSERT INTO items VALUES (1, 'initial'), (2, 'delete'), (3, 'abort'), (5, 'lose')"
            )
        lab.start_standby()
        source = setup_logical_source(lab)
        with lab.connect("primary") as primary:
            primary.execute("SELECT pg_logical_emit_message(true, 'pilot', 'floor')")
            floor = flush_lsn(primary)
            with lab.connect("primary", autocommit=False) as deleting:
                deleting.execute("DELETE FROM items WHERE id = 2")
                primary.execute("SELECT pg_logical_emit_message(true, 'pilot', 'heap edit still open')")
                seen = lab.wait_replay(flush_lsn(primary))
                with lab.connect("standby") as standby:
                    visible_before_commit = scalar(standby, "SELECT value FROM items WHERE id = 2")
                deleting.commit()
            primary.execute("UPDATE items SET value = 'payload-only' WHERE id = 1")
            primary.execute("INSERT INTO items VALUES (4, 'insert')")
            with lab.connect("primary", autocommit=False) as aborted:
                aborted.execute("UPDATE items SET value = 'abort-this' WHERE id = 3")
                aborted.rollback()
            primary.execute("SELECT pg_logical_emit_message(true, 'pilot', 'cut')")
            lab.wait_replay(flush_lsn(primary))
            cut = lab.isolate_standby()
            primary.execute("UPDATE items SET value = 'unreplicated' WHERE id = 5")
        lab.stop_primary()
        with lab.connect("standby") as standby:
            exact = read_exact_key_changes(standby, source, floor, cut)
        promotion = lab.promote()
        with lab.connect("standby") as promoted:
            rows = promoted.execute("SELECT * FROM items ORDER BY id").fetchall()

    expected = [(1, "payload-only"), (3, "abort"), (4, "insert"), (5, "lose")]
    if (
        rows != expected or visible_before_commit != "delete"
        or set(exact["last_touch"]) != {"1", "2", "4"} or promotion["ancestor_end"] != cut
    ):
        raise RuntimeError((exact, rows, promotion, visible_before_commit))
    result = {
        "logical": exact,
        "promotion": promotion,
        "observed_oracle": dict(rows),
        "open_delete_observation": {"seen_through": seen, "value": visible_before_commit},
    }
    (output / "logical-control.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Exercise native standby pgoutput and exact-key evidence")
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    evidence = demo(args.pg_bin, args.output)
    print(
        "Verified pgoutput keys "
        f"{sorted(evidence['logical']['last_touch'])} and a promoted SQL oracle "
        f"at {lsn_text(evidence['promotion']['ancestor_end'])}. "
        f"Evidence {args.output / 'logical-control.json'}."
    )


if __name__ == "__main__":
    main()
