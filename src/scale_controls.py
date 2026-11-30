"""Demand-driven source controls for one fenced promoted snapshot."""

from collections.abc import Mapping, Sequence

from psycopg.pq import TransactionStatus

from evidence import receipt_on_cut
from pg_lab import lsn_int
from study import current_projection


def source_snapshot(conn) -> dict[str, int]:
    """Flush this backend and read the cumulative counters for `items`.

    The caller keeps other sessions off the relation between snapshots. These
    counters track relation buffer requests, including shared-buffer hits.
    """
    if not conn.autocommit or conn.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("Source counters require a fresh autocommit statement")
    conn.execute("SELECT pg_stat_force_next_flush()")
    row = conn.execute("""
        WITH backend_rel AS (
            SELECT sum(reads)::bigint AS reads, sum(hits)::bigint AS hits,
                   sum(read_bytes)::bigint AS read_bytes
              FROM pg_stat_get_backend_io(pg_backend_pid()) WHERE object = 'relation'
        )
        SELECT heap_blks_read, heap_blks_hit, idx_blks_read, idx_blks_hit,
               toast_blks_read, toast_blks_hit, tidx_blks_read, tidx_blks_hit,
               backend_rel.reads, backend_rel.hits, backend_rel.read_bytes
          FROM pg_statio_user_tables CROSS JOIN backend_rel
         WHERE relid = 'items'::regclass
    """).fetchone()
    if row is None:
        raise RuntimeError("Missing relation counters for items")
    names = (
        "heap_blks_read", "heap_blks_hit", "idx_blks_read", "idx_blks_hit",
        "toast_blks_read", "toast_blks_hit", "tidx_blks_read", "tidx_blks_hit",
        "backend_relation_reads", "backend_relation_hits", "backend_relation_read_bytes",
    )
    return {name: value or 0 for name, value in zip(names, row, strict=True)}


def _bounded_page_lsns(conn, blocks: list[int]) -> dict[int, int | None]:
    rows = conn.execute("""
        WITH size AS MATERIALIZED (
            SELECT pg_relation_size('items', 'main') /
                   current_setting('block_size')::bigint AS blocks
        )
        SELECT request.block,
               CASE WHEN request.block >= 0 AND request.block < size.blocks
                    THEN (page_header(get_raw_page('items', request.block))).lsn END
          FROM unnest(%s::bigint[]) AS request(block) CROSS JOIN size
    """, (blocks,)).fetchall()
    return {block: lsn_int(lsn) if lsn is not None else None for block, lsn in rows}


class RecoveryReads:
    """Memoized checks for one immutable `items` relation on the winner.

    The caller verifies the lineage, relation identity and epoch, keeps items
    writers fenced throughout, and discards the instance when the fence ends.
    A page control uses the supplied winning cut even if WAL proof preparation
    for that cut is unavailable.
    """

    def __init__(self, conn, proof: dict, *, baseline_snapshot: dict[str, int] | None = None):
        self.conn = conn
        self.proof = proof
        self.initial = source_snapshot(conn) if baseline_snapshot is None else baseline_snapshot
        self.page_lsns: dict[int, int | None] = {}
        self.row_values: dict[str, str | None] = {}
        self.page_queries = 0
        self.row_queries = 0

    def read_pages(self, receipts: Mapping[str, dict]) -> dict[str, str]:
        eligible = {
            key: receipt for key, receipt in receipts.items()
            if receipt_on_cut(receipt, self.proof)
        }
        pending = list(dict.fromkeys(
            receipt["block"] for receipt in eligible.values()
            if receipt["block"] not in self.page_lsns
        ))
        if pending:
            self.page_lsns.update(_bounded_page_lsns(self.conn, pending))
            self.page_queries += 1
        values = {}
        for key, receipt in eligible.items():
            page_lsn = self.page_lsns[receipt["block"]]
            if page_lsn is not None and 0 < page_lsn <= receipt["lo"]:
                values[key] = receipt["value"]
        return values

    def read_rows(self, keys: Sequence[str]) -> dict[str, str | None]:
        pending = list(dict.fromkeys(key for key in keys if key not in self.row_values))
        if pending:
            self.row_values.update(current_projection(self.conn, pending))
            self.row_queries += 1
        return {key: self.row_values[key] for key in keys}

    def measure(self) -> dict:
        """Capture work before the independent SQL oracle reads the relation."""
        final = source_snapshot(self.conn)
        delta = {name: value - self.initial[name] for name, value in final.items()}
        if min(delta.values()) < 0:
            raise RuntimeError("Relation statistics reset during measurement")
        heap_requests = delta["heap_blks_read"] + delta["heap_blks_hit"]
        index_requests = delta["idx_blks_read"] + delta["idx_blks_hit"]
        return {
            **delta,
            "source_counters_before": self.initial,
            "source_counters_after": final,
            "heap_block_requests": heap_requests,
            "heap_index_block_requests": heap_requests + index_requests,
            "relation_block_requests": sum(value for name, value in delta.items()
                                           if not name.startswith("backend_")),
            "source_page_queries": self.page_queries,
            "source_page_blocks": sum(lsn is not None for lsn in self.page_lsns.values()),
            "source_page_blocks_requested": len(self.page_lsns),
            "source_revalidation_queries": self.row_queries,
            "source_revalidation_keys": len(self.row_values),
        }
