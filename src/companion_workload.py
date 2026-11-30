"""Closed-loop reads of an independent cold relation on the promoted winner."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import time


WORKERS = 4
LANE_SIZE = 65_536
BATCH_SIZE = 16
OPEN_S = 0.65
CLOSE_S = 1.85

COMPANION_SQL = """
    SELECT count(*), sum(id), sum(octet_length(payload))
    FROM companion_items WHERE id = ANY(%s::integer[])
"""


def request_keys(block, worker, request):
    # An odd stride permutes the worker's power-of-two lane before repeating.
    offset = 40503 * BATCH_SIZE * request + 1009 * block + 8191 * worker
    base = 1 + worker * LANE_SIZE
    return [base + (offset + 40503 * j) % LANE_SIZE for j in range(BATCH_SIZE)]


class Companion:
    def __init__(self, block):
        self.block = block

    @staticmethod
    def setup(conn):
        conn.execute("ALTER TABLE items SET (autovacuum_enabled=false)")
        conn.execute("CREATE TABLE companion_items (id integer PRIMARY KEY, payload text NOT NULL) WITH (autovacuum_enabled=false)")
        conn.execute("ALTER TABLE companion_items ALTER COLUMN payload SET STORAGE PLAIN")
        conn.execute("""
            INSERT INTO companion_items
            SELECT i, repeat(md5(i::text), 16) FROM generate_series(1, %s) AS i
        """, (WORKERS * LANE_SIZE,))
        conn.execute("VACUUM (FREEZE, ANALYZE) companion_items")

    @staticmethod
    def evict(conn):
        return {
            relation: conn.execute(
                "SELECT * FROM pg_buffercache_evict_relation(%s::regclass)", (relation,),
            ).fetchone()
            for relation in ("companion_items", "companion_items_pkey")
        }

    def prepare(self, lab, winner, resources):
        self.post_promotion_eviction = self.evict(winner)
        for relation in ("items", "items_pkey"):
            self.post_promotion_eviction[relation] = winner.execute(
                "SELECT * FROM pg_buffercache_evict_relation(%s::regclass)", (relation,),
            ).fetchone()
        self.residency = dict(winner.execute("""
            SELECT target.label, count(b.bufferid)
            FROM (VALUES ('heap', 'companion_items'::regclass),
                         ('index', 'companion_items_pkey'::regclass)) AS target(label, oid)
            LEFT JOIN pg_buffercache b
              ON b.relfilenode = pg_relation_filenode(target.oid)
             AND b.reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())
             AND b.relforknumber = 0
            GROUP BY target.label
        """).fetchall())
        if self.residency != {"heap": 0, "index": 0}:
            raise RuntimeError(f"Companion shared-buffer residency before service: {self.residency}")

        self.connections = [resources.enter_context(lab.connect("standby")) for _ in range(WORKERS)]
        self.backend_pids = [conn.info.backend_pid for conn in self.connections]
        self.pool = resources.enter_context(ThreadPoolExecutor(max_workers=WORKERS))
        # Materialize pool threads before measurement. No worker has touched its relation.
        ready = Barrier(WORKERS)
        waiting = [self.pool.submit(ready.wait, 5) for _ in self.connections]
        for future in waiting:
            future.result()

    def start(self, started):
        self.futures = [
            self.pool.submit(self._read, conn, worker, started)
            for worker, conn in enumerate(self.connections)
        ]

    def _read(self, conn, worker, started):
        opens = started + OPEN_S
        closes = started + CLOSE_S
        requests = []
        remaining = opens - time.perf_counter()
        while remaining > 0:
            time.sleep(remaining)
            remaining = opens - time.perf_counter()
        while True:
            request = len(requests)
            keys = request_keys(self.block, worker, request)
            issued = time.perf_counter()
            if issued >= closes:
                break
            count, id_sum, payload_bytes = conn.execute(COMPANION_SQL, (keys,)).fetchone()
            ended = time.perf_counter()
            requests.append({
                "request": request, "keys": keys, "start_s": issued - started,
                "end_s": ended - started, "count": count, "id_sum": id_sum,
                "payload_bytes": payload_bytes,
            })
        return {"worker": worker, "backend_pid": self.backend_pids[worker], "requests": requests}

    def finish(self):
        return {"block": self.block, "residency": self.residency,
                "post_promotion_eviction": self.post_promotion_eviction, "backend_pids": self.backend_pids,
                "workers": [future.result() for future in self.futures]}
