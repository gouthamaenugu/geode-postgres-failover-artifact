"""Projected-value cache maintenance on a PostgreSQL 18 standby pgoutput slot."""

from __future__ import annotations

from dataclasses import asdict
import struct
import time
from typing import Any

import psycopg
from psycopg import sql

from pg_lab import PostgresLab, flush_lsn, lsn_int, lsn_text, scalar
from pg_logical import LogicalSource, _cstring, _slot_state, setup_logical_source


def _check_projection(conn: psycopg.Connection, source: LogicalSource) -> None:
    publication = conn.execute(
        """
        SELECT c.oid, c.relkind, c.relpersistence, c.relreplident,
               t.attnames::text[], t.rowfilter,
               p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate,
               EXISTS (
                   SELECT FROM pg_attribute a
                   WHERE a.attrelid = c.oid AND a.attname = 'value'
                     AND a.atttypid = 'text'::regtype AND a.attnotnull
                     AND NOT a.attisdropped AND a.attgenerated = ''
               )
          FROM pg_publication p JOIN pg_publication_tables t USING (pubname)
          JOIN pg_namespace n ON n.nspname = t.schemaname
          JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename
         WHERE p.pubname = %s AND n.nspname = 'public' AND c.relname = %s
        """,
        (source.publication, source.table),
    ).fetchall()
    if publication != [
        (source.relation_oid, "r", "p", "d", ["id", "value"], None, True, True)
    ]:
        raise RuntimeError(f"Unexpected projected pgoutput publication: {publication}")


def setup_projection(lab: PostgresLab) -> LogicalSource:
    """Initialize the standby slot and publish the cached projection before filling."""
    started = time.perf_counter_ns()
    source = setup_logical_source(lab)
    with lab.connect("primary") as primary:
        primary.execute(
            sql.SQL("ALTER PUBLICATION {} SET TABLE public.{} (id, value)").format(
                sql.Identifier(source.publication), sql.Identifier(source.table)
            )
        )
        _check_projection(primary, source)
        publication_end = flush_lsn(primary)
    lab.wait_replay(publication_end)
    return LogicalSource(
        slot=source.slot,
        publication=source.publication,
        table=source.table,
        relation_oid=source.relation_oid,
        initialized_lsn=source.initialized_lsn,
        setup_ns=time.perf_counter_ns() - started,
    )


def _check_relation(packet: bytes, source: LogicalSource) -> None:
    oid = struct.unpack_from(">I", packet, 1)[0]
    namespace, cursor = _cstring(packet, 5)
    name, cursor = _cstring(packet, cursor)
    identity, count = struct.unpack_from(">cH", packet, cursor)
    cursor += 3
    if (oid, namespace, name, identity, count) != (
        source.relation_oid, b"public", source.table.encode("utf-8"), b"d", 2
    ):
        raise RuntimeError("Unexpected projected pgoutput relation")
    for flags, column, type_oid in ((1, b"id", 23), (0, b"value", 25)):
        actual_flags = packet[cursor]
        actual_column, cursor = _cstring(packet, cursor + 1)
        actual_type, _ = struct.unpack_from(">Ii", packet, cursor)
        cursor += 8
        if (actual_flags, actual_column, actual_type) != (flags, column, type_oid):
            raise RuntimeError("Unexpected projected pgoutput column")
    if cursor != len(packet):
        raise RuntimeError("Extra bytes after projected pgoutput relation")


def _read_text(packet: bytes, cursor: int, *, nullable: bool = False) -> tuple[str | None, int]:
    kind = packet[cursor : cursor + 1]
    if kind == b"n" and nullable:
        return None, cursor + 1
    if kind != b"t":
        raise RuntimeError("Expected an inline text-encoded pgoutput column")
    length = struct.unpack_from(">I", packet, cursor + 1)[0]
    start = cursor + 5
    end = start + length
    if end > len(packet):
        raise RuntimeError("Truncated pgoutput column")
    return packet[start:end].decode("utf-8"), end


def _read_projection(packet: bytes, cursor: int, marker: bytes):
    if packet[cursor : cursor + 1] != marker or struct.unpack_from(">H", packet, cursor + 1)[0] != 2:
        raise RuntimeError("Unexpected projected pgoutput tuple shape")
    key, cursor = _read_text(packet, cursor + 3)
    if key is None or str(int(key)) != key:
        raise RuntimeError("Expected a canonical integer pgoutput key")
    value, cursor = _read_text(packet, cursor, nullable=marker == b"K")
    return key, value, cursor


def _read_mutation(packet: bytes, source: LogicalSource) -> dict[str, str | None]:
    if struct.unpack_from(">I", packet, 1)[0] != source.relation_oid:
        raise RuntimeError("Projected change belongs to a different relation")
    operation = packet[:1]
    cursor = 5
    old_key = None
    if operation == b"D":
        key, _, cursor = _read_projection(packet, cursor, b"K")
        value = None
    else:
        if operation == b"U" and packet[cursor : cursor + 1] == b"K":
            old_key, _, cursor = _read_projection(packet, cursor, b"K")
        key, value, cursor = _read_projection(packet, cursor, b"N")
    if cursor != len(packet):
        raise RuntimeError("Extra bytes after projected pgoutput tuple")
    return {"op": operation.decode("ascii"), "key": key, "old_key": old_key, "value": value}


def _decode_projection(packets, source: LogicalSource, start: int, end: int):
    committed = []
    last_values: dict[str, str | None] = {}
    begun = None
    relation_seen = False
    mutations = []
    last_end = start
    for _, xid, packet in packets:
        kind = packet[:1]
        if kind == b"B":
            commit, _, begin_xid = struct.unpack(">QqI", packet[1:])
            if begun is not None or begin_xid != int(xid):
                raise RuntimeError("Unexpected projected pgoutput transaction begin")
            begun = commit, begin_xid
        elif kind == b"R":
            if begun is None:
                raise RuntimeError("Projected relation metadata is outside a transaction")
            _check_relation(packet, source)
            relation_seen = True
        elif kind in {b"I", b"U", b"D"}:
            if begun is None or not relation_seen:
                raise RuntimeError("Projected pgoutput change has no transaction or relation")
            mutations.append(_read_mutation(packet, source))
        elif kind == b"C":
            flags, commit, commit_end, _ = struct.unpack(">BQQq", packet[1:])
            if flags or begun != (commit, int(xid)) or not commit < commit_end <= end:
                raise RuntimeError("Inconsistent or out-of-range projected pgoutput commit")
            if commit_end > start:
                if commit_end <= last_end:
                    raise RuntimeError("Projected pgoutput commits are out of order")
                last_end = commit_end
                for mutation in mutations:
                    if mutation["old_key"] is not None and mutation["old_key"] != mutation["key"]:
                        last_values[mutation["old_key"]] = None
                    last_values[mutation["key"]] = mutation["value"]
                committed.append({"xid": int(xid), "commit": commit, "end": commit_end,
                                  "mutations": mutations})
            begun = None
            mutations = []
        else:
            raise RuntimeError(f"Unsupported projected pgoutput frame {kind!r}")
    if begun is not None:
        raise RuntimeError("Projected pgoutput stream ended inside a transaction")
    return last_values, committed


def _verify_endpoint(conn: psycopg.Connection, *, promoted: bool, end: int) -> None:
    in_recovery, replay = conn.execute(
        "SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn()"
    ).fetchone()
    if in_recovery == promoted or replay is None or lsn_int(replay) != end:
        raise RuntimeError("Projected pgoutput endpoint disagrees with the standby replay cut")


def read_projection_changes(
    conn: psycopg.Connection,
    source: LogicalSource,
    start: int | str,
    end: int | str,
    *,
    promoted: bool = False,
) -> dict[str, Any]:
    """Consume projected transactions through an exact managed replay endpoint.

    The caller binds the connection to the admitted standby and verifies old-lineage
    fork and replay equality before promoted catch-up. The staged read may start
    from an earlier cursor than the quiescent bootstrap receipt floor. Catch-up
    requires the precise cursor of the retained staged read.
    """
    began = time.perf_counter_ns()
    start, end = lsn_int(start), lsn_int(end)
    if not source.initialized_lsn <= start <= end:
        raise ValueError("Projected pgoutput bounds are outside the retained history")
    _verify_endpoint(conn, promoted=promoted, end=end)
    _check_projection(conn, source)
    before, restart = _slot_state(conn, source.slot)
    if not source.initialized_lsn <= before <= start or (promoted and before != start):
        raise RuntimeError("Projected pgoutput slot cursor disagrees with the retained checkpoint")
    packets = conn.execute(
        """
        SELECT lsn, xid, data
          FROM pg_logical_slot_get_binary_changes(
              %s, %s::pg_lsn, NULL, 'proto_version', '1', 'publication_names', %s,
              'messages', 'false', 'streaming', 'off', 'binary', 'false'
          )
        """,
        (source.slot, lsn_text(end), source.publication),
    ).fetchall()
    after, _ = _slot_state(conn, source.slot)
    _verify_endpoint(conn, promoted=promoted, end=end)
    if after != end:
        raise RuntimeError(f"Projected slot consumed through {lsn_text(after)} instead of {lsn_text(end)}")
    try:
        last_values, committed = _decode_projection(packets, source, start, end)
    except (IndexError, ValueError, struct.error) as error:
        raise RuntimeError("Malformed projected pgoutput frame") from error
    return {
        "complete": True,
        "start": start,
        "floor": start,
        "end": end,
        "slot": asdict(source),
        "slot_start": before,
        "slot_restart": restart,
        "slot_confirmed_end": after,
        "wal_span_bytes": end - restart,
        "packets": len(packets),
        "pgoutput_bytes": sum(len(packet) for _, _, packet in packets),
        "capture_ns": time.perf_counter_ns() - began,
        "last_values": last_values,
        "committed": committed,
        "frames": [
            {"lsn": lsn_int(lsn), "xid": int(xid), "data_hex": packet.hex()}
            for lsn, xid, packet in packets
        ],
    }
