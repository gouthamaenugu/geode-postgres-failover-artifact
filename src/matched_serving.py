"""A local matched Geode-serving comparison with a measured storage control."""

import argparse
from collections import Counter
import csv
import gzip
from dataclasses import asdict
from hashlib import sha256
import json
import math
from pathlib import Path
import plistlib
import random
import shutil
from statistics import mean, median
import subprocess
import sys
import time
from uuid import uuid4

from evidence import receipt_on_cut
from natural_recovery import LAYOUTS, exact_cut, expected_value, fill_source, make_physical_proof
from pg_lab import PostgresLab, flush_lsn, read_receipt_batch, scalar
from pilot import Offer, relation_identity
from pressure_trace import offered
from recovery_resource import MeasuredGeodeCluster, delta, snapshot
from scale_challenge import BULK_SQL
from scale_controls import RecoveryReads
from scale_fixture import crash_streaming_primary, stage_summaries
from scale_pilot import Protocol, Service, _record_observations, serve
from scale_wal import build_reader
from study import GEODE_HOME, PG_BIN, PROJECT, new_run, write_json


ARMS = ("wal", "geode-rebuild", "direct-rebuild", "direct-demand")
ORDERS = tuple(tuple(ARMS[(i + block) % 4] for i in (0, 1, 3, 2)) for block in range(4))
BLOCK_START = 501
ROWS = 1_048_576
DELETED_KEYS = (5, 29, 47, 101)
REBUILD_SQL = "SELECT id, value FROM items WHERE id = ANY(%s) ORDER BY id"
MIN_READ_BYTES = 16 * 1024 ** 2
MIN_GAIN_PP = 5.0
DOC = PROJECT / "MATCHED_SERVING_PROTOCOL.md"


class ScaleLab(PostgresLab):
    """Use stock direct data I/O only on the disposable scaled pair."""

    def _configure_primary(self):
        super()._configure_primary()
        with (self.primary_dir / "postgresql.conf").open("a") as config:
            config.write("\nshared_buffers = '256MB'\ntrack_io_timing = on\n"
                         "debug_io_direct = 'data'\n")


class RecordedCluster(MeasuredGeodeCluster):
    """Retain the owner replies already returned over the shared gateway."""

    foreground = None

    def query(self, keys, epoch, mode="certify", **options):
        result = super().query(keys, epoch, mode, **options)
        if self.foreground is not None:
            self.foreground.append({"keys": keys, "epoch": epoch, "mode": mode, "result": result})
        return result


class ObservedService(Service):
    """Count first-lookups and memo hits without changing the scheduler."""

    def __init__(self, *args):
        super().__init__(*args)
        self.requested_unique_in_batches = 0
        self.memo_hits = 0
        self.geode_keys = 0

    def resolve(self, keys):
        new_keys = sum(key not in self.memo for key in keys)
        before = self.region_queries
        result = super().resolve(keys)
        self.requested_unique_in_batches += len(keys)
        self.memo_hits += len(keys) - new_keys
        if self.region_queries != before:
            self.geode_keys += new_keys
        return result


def put_batches(geode, entries):
    keys = list(entries)
    counts = []
    for offset in range(0, len(keys), 1024):
        batch = {key: entries[key] for key in keys[offset:offset + 1024]}
        if not geode.put(batch):
            raise RuntimeError("Geode did not acknowledge a staged batch")
        counts.append(len(batch))
    return counts


def sql_rebuild_entries(values, proof):
    binding = {key: proof[key] for key in ("kind", "epoch", "origin", "relation", "replay_end")}
    return {key: {**binding, "value": value} for key, value in values.items()}


def probe_gateway(geode):
    binding = {"kind": "sql-rebuild", "epoch": 1, "origin": "smoke", "relation": "1/2/3",
               "replay_end": 100, "complete": True}
    entries = sql_rebuild_entries({"1": "row", "2": None, "3": "obsolete", "4": "wrong-cut"}, binding)
    entries["3"]["epoch"] = 0
    entries["4"]["replay_end"] = 99
    put_batches(geode, entries)
    geode.install(binding)
    result = geode.query(list(entries) + ["5"], 1, "rebuilt")
    report = {"rebuild": result, "old_epoch": geode.query(["1"], 0, "rebuilt")["1"],
              "receipt": geode.query(["1"], 1)["1"], "raw": geode.query(["1"], 1, "raw")["1"]}
    verify_gateway(report)
    return report


def verify_gateway(report):
    rows = report["rebuild"]
    if (not rows["1"]["certified"] or rows["1"]["value"] != "row"
            or not rows["2"]["certified"] or rows["2"]["value"] is not None
            or [rows[str(key)]["reason"] for key in (3, 4, 5)]
            != ["rebuild-mismatch", "rebuild-mismatch", "missing-entry"]
            or report["old_epoch"]["reason"] != "stale-epoch"
            or report["receipt"]["reason"] != "rebuild-mismatch"
            or report["raw"]["reason"] != "rebuild-mismatch"):
        raise ValueError("Rebuilt-entry gateway checks failed")


def keys_for(mode, size):
    if mode == "smoke":
        return list(range(1, size + 1))
    sample = random.Random(105881).sample(range(1024, ROWS + 1), size - len(DELETED_KEYS))
    # Preserve a seeded assignment of actual keys to the trace's virtual keys.
    return random.Random(59273).sample([*DELETED_KEYS, *sample], size)


def scale_fixture(lab, keys, origin, *, setup_companion=None):
    with lab.connect("primary") as conn:
        conn.execute("CREATE EXTENSION pg_buffercache")
        conn.execute("""
            CREATE TABLE items (id integer PRIMARY KEY, value text NOT NULL, padding text NOT NULL)
        """)
        conn.execute("ALTER TABLE items ALTER COLUMN padding SET STORAGE PLAIN")
        conn.execute("CREATE TABLE markers (payload text NOT NULL)")
        conn.execute("CREATE TABLE write_probe (note text PRIMARY KEY)")
        conn.execute("""
            INSERT INTO items
            SELECT i, lpad(i::text, 8, '0') || ':original', repeat('p', 512)
            FROM generate_series(1, %s) AS i
        """, (ROWS,))
        conn.execute("VACUUM (FREEZE, ANALYZE) items")
        conn.execute("CHECKPOINT")
    lab.start_standby()
    with lab.connect("primary") as conn:
        if setup_companion is not None:
            # Populate through standby WAL replay after base backup.
            setup_companion(conn)
            conn.execute("CHECKPOINT")
            lab.wait_replay(flush_lsn(conn))
        pages = scalar(conn, "SELECT pg_relation_size('items') / current_setting('block_size')::int")
        conn.execute("INSERT INTO markers VALUES ('receipt floor')")
        floor = flush_lsn(conn)
        # Prime the requested set before comparing these two fill queries.
        conn.execute(REBUILD_SQL, (keys,)).fetchall()
        clock = time.perf_counter()
        conn.execute(REBUILD_SQL, (keys,)).fetchall()
        plain_s = time.perf_counter() - clock
        clock = time.perf_counter()
        receipts = read_receipt_batch(conn, keys, origin=origin)
        receipt_s = time.perf_counter() - clock
        conn.execute("UPDATE items SET value = value || ':prefix' WHERE mod(id, 67) = 0")
        conn.execute("CHECKPOINT")
        conn.execute("INSERT INTO markers VALUES ('staging anchor')")
        lab.wait_replay(flush_lsn(conn))
    if set(receipts) != set(map(str, keys)) or len({r["relation"] for r in receipts.values()}) != 1:
        raise RuntimeError("The declared resident set did not yield exact receipts")
    return receipts, floor, next(iter(receipts.values()))["relation"], receipt_s, pages, plain_s


def residency(conn):
    return dict(conn.execute("""
        SELECT label, count(bufferid)
        FROM (VALUES ('heap', 'items'::regclass), ('index', 'items_pkey'::regclass)) AS target(label, oid)
        LEFT JOIN pg_buffercache b
          ON b.relfilenode = pg_relation_filenode(target.oid)
         AND b.reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())
         AND b.relforknumber = 0
        GROUP BY label
    """).fetchall())


def device_counters():
    if sys.platform == "linux":
        devices = {}
        for device in Path("/sys/block").iterdir():
            if (device / "device").exists():
                stats = list(map(int, (device / "stat").read_text().split()))
                devices[device.name] = {"read": stats[2] * 512, "write": stats[6] * 512}
        if not devices:
            raise RuntimeError("No Linux physical block devices found")
        return devices
    records = plistlib.loads(subprocess.check_output([
        "/usr/sbin/ioreg", "-r", "-c", "IOBlockStorageDriver", "-a",
    ], timeout=5))
    devices = {
        str(record["IORegistryEntryID"]): record["Statistics"]
        for record in records if "Statistics" in record and "IORegistryEntryID" in record
    }
    if not devices:
        raise RuntimeError("No host block storage counters were found")
    return {ident: {"read": stats["Bytes (Read)"], "write": stats["Bytes (Write)"]}
            for ident, stats in devices.items()}


def device_delta(before, after):
    if not before or before.keys() != after.keys():
        return None
    changes = [after[ident]["read"] - counters["read"] for ident, counters in before.items()]
    return sum(changes) if min(changes) >= 0 else None


def backend_read_time(conn):
    conn.execute("SELECT pg_stat_force_next_flush()")
    return float(scalar(conn, """
        SELECT coalesce(sum(read_time), 0) FROM pg_stat_get_backend_io(pg_backend_pid())
        WHERE object = 'relation'
    """))


def independent_projection(conn, keys):
    rows = conn.execute("""
        SELECT requested.id, found.value
        FROM unnest(%s::int[]) AS requested(id)
        LEFT JOIN LATERAL (
            SELECT value FROM items WHERE items.id = requested.id OFFSET 0
        ) AS found ON true
    """, (keys,)).fetchall()
    return {str(key): value for key, value in rows}


def trial(path, geode, reader, protocol, mode, arm, block, epoch, keys):
    path.mkdir()
    origin = str(uuid4())
    offers = [Offer(str(keys[int(offer.key) - 1]), offer.offset_s)
              for offer in offered(protocol, "stable", block)]
    large = mode != "smoke"
    lab_cls = ScaleLab if large else PostgresLab
    attempts, staged_counts = [], []
    rebuild = post_probe = None
    with lab_cls(PG_BIN, path / "runtime") as lab:
        if large:
            receipts, floor, relation, fill_s, pages, plain_s = scale_fixture(lab, keys, origin)
        else:
            receipts, floor, relation, fill_s, pages = fill_source(
                lab, LAYOUTS[0], keys, keys, origin,
            )
            plain_s = None
        before_fill = time.perf_counter()
        # Give both Geode arms identical existing resident entries before the fault.
        put_batches(geode, receipts)
        geode_fill_s = time.perf_counter() - before_fill
        with lab.connect("standby") as standby:
            _, summaries, prefix, staging = stage_summaries(
                standby, arm="summary" if arm == "wal" else arm,
                relation=relation, timeline=lab.origin_tli, floor=floor,
            )
        conditioning = {}

        def prepare_standby():
            with lab.connect("standby") as standby:
                if mode == "cold":
                    conditioning["evictions"] = {
                        relation: standby.execute(
                            "SELECT * FROM pg_buffercache_evict_relation(%s::regclass)", (relation,),
                        ).fetchone()
                        for relation in ("items", "items_pkey")
                    }
                else:
                    standby.execute(REBUILD_SQL, (keys,)).fetchall()
                conditioning["residency"] = residency(standby)

        started, promotion, fault = crash_streaming_primary(
            lab, 504_000 + block, before_fault=prepare_standby if large else None,
        )
        cut = promotion["ancestor_end"]
        with lab.connect("standby") as winner:
            winner_relation = relation_identity(winner)
            if not exact_cut(promotion) or winner_relation != relation or cut < fault["required_items_cut"]:
                raise RuntimeError("Trial lacks a verified cut or the required target edits")
            source_id = int(scalar(winner, "SELECT system_identifier FROM pg_control_system()"))
            binding = {"epoch": epoch, "origin": origin, "relation": relation, "floor": floor,
                       "replay_end": cut, "complete": False, "changed": {}}
            reads = RecoveryReads(winner, binding)
            wanted_query = REBUILD_SQL if large else BULK_SQL
            query_args = (keys,) if large else ()
            winner_residency = residency(winner) if large else None
            if large and scalar(winner, "SHOW debug_io_direct") != "data":
                raise RuntimeError("The pinned winner did not enable direct data I/O")
            io_start = backend_read_time(winner)
            sampler_start = time.perf_counter()
            disk_start = device_counters()
            device_before_s = time.perf_counter() - sampler_start
            snapshots = {"before": snapshot(geode, lab, winner)}

            prep = time.perf_counter()
            proof, route = binding, arm
            if arm == "wal":
                proof, route, attempts = make_physical_proof(
                    reader, lab, prefix, relation, floor, promotion, binding, source_id,
                )
            elif arm in ("geode-rebuild", "direct-rebuild"):
                rebuild = dict.fromkeys(map(str, keys))
                rebuild.update((str(key), value) for key, value in winner.execute(
                    wanted_query, query_args,
                ).fetchall())
                if arm == "direct-rebuild":
                    reads.row_values.update(rebuild)
                else:
                    proof = {**binding, "kind": "sql-rebuild", "complete": True}
                    entries = sql_rebuild_entries(rebuild, proof)
            prep_s = time.perf_counter() - prep
            snapshots["prepared"] = snapshot(geode, lab, winner)

            publication = time.perf_counter()
            if arm == "geode-rebuild":
                staged_counts = put_batches(geode, entries)
                geode.install(proof)
            elif arm == "wal" and proof["complete"]:
                geode.install(proof)
            publish_s = time.perf_counter() - publication
            ready_s = time.perf_counter() - started
            snapshots["published"] = snapshot(geode, lab, winner)
            winner.execute("SET synchronous_commit = on")
            winner.execute("INSERT INTO write_probe VALUES ('recovery request')")
            write_ack_s = time.perf_counter() - started

            service_arm = "summary" if arm == "wal" else arm
            service = ObservedService(geode, reads, service_arm, proof)
            foreground = []
            geode.foreground = foreground
            service_started_s = time.perf_counter() - started
            try:
                observations = serve(offers, service, protocol, started)
            finally:
                geode.foreground = None
            service_finished_s = time.perf_counter() - started
            snapshots["served"] = snapshot(geode, lab, winner)
            disk_end = device_counters()
            io_end = backend_read_time(winner)
            read_ms = io_end - io_start
            work = reads.measure()
            oracle = independent_projection(winner, keys)
            if oracle != {str(key): expected_value(key) for key in keys}:
                raise RuntimeError("Winner SQL disagrees with the deterministic fixture")
            if rebuild is not None and rebuild != oracle:
                raise RuntimeError("A rebuilt projection disagrees with the independent winner read")
            if arm == "geode-rebuild":
                probe_keys = [next(key for key, value in oracle.items() if value is not None), "5"]
                post_probe = geode.query(probe_keys, epoch, "rebuilt")
                verify_publication(post_probe, oracle, epoch)
            plan = winner.execute("EXPLAIN (FORMAT JSON) " + wanted_query, query_args).fetchone()[0]
            write_ok = scalar(winner, "SELECT count(*) = 1 FROM write_probe")
            data_dirs = list(lab.data_dirs.values())

    resources = delta(snapshots["before"], snapshots["served"])
    winner_device = next((p["disk_read_bytes"] for p in resources["processes"]
                          if p["role"] == "winner:backend"), None)
    device_read = device_delta(disk_start, disk_end)
    metrics = {
        "mode": mode, "arm": arm, "route": route, "block": block, "epoch": epoch,
        "promotion": promotion, "fault": fault, "write_ok": write_ok,
        "proof_complete": proof["complete"], "staged_counts": staged_counts,
        "fixture_rows": ROWS if large else len(keys), "fixture_heap_pages": pages,
        "cached_pages": len({receipt["block"] for receipt in receipts.values()}),
        "receipt_fill_s": fill_s, "plain_fill_s": plain_s, "geode_fill_s": geode_fill_s,
        "conditioning": conditioning, "winner_residency": winner_residency,
        "prep_s": prep_s, "publish_s": publish_s, "ready_s": ready_s, "write_ack_s": write_ack_s,
        "service_started_s": service_started_s, "service_finished_s": service_finished_s,
        "device_sampling_before_s": device_before_s,
        "geode_queries": service.region_queries, "geode_keys": service.geode_keys,
        "geode_query_s": service.geode_s, "memo_hits": service.memo_hits,
        "requested_unique_in_batches": service.requested_unique_in_batches,
        "source_s": service.source_s, "refusals": service.refusals,
        "winner_disk_read_bytes": winner_device, "host_device_read_bytes": device_read,
        "source_backend_read_ms": read_ms,
        "cpu_ns": resources["cpu_total_ns"], "offered": len(offers),
        "rebuilt": sum(row[4] == "rebuilt" for row in observations),
        **work,
    }
    metrics.update(_record_observations(path / "offers.csv", observations, oracle, protocol.deadline_s))
    write_json(path / "oracle.json", oracle)
    write_json(path / "resource-snapshots.json", {
        **snapshots, "devices_before": disk_start, "devices_end": disk_end,
        "postgres_read_ms": {"before": io_start, "after": io_end},
    })
    write_json(path / "sample-source-plan.json", plan)
    write_json(path / "wal.json", {"proof": proof, "staging": staging, "summaries": summaries,
                                  "attempts": attempts})
    if rebuild is not None:
        write_json(path / "rebuilt-projection.json", rebuild)
    if arm == "wal":
        with gzip.open(path / "receipts.json.gz", "wt", encoding="utf-8") as stream:
            json.dump(receipts, stream)
    write_json(path / "gateway-replies.json", {"foreground": foreground, "publication_probe": post_probe})
    write_json(path / "metrics.json", metrics)
    # Data files belong to this disposable episode and are no longer in use.
    # Keep protocol, process logs, result traces, and decoded evidence.
    for directory in data_dirs:
        shutil.rmtree(directory)
    print(f"{path.name}: {metrics['on_time']}/{len(offers)} on time, "
          f"{metrics['wrong']} wrong, {winner_device} winner disk bytes, "
          f"{ready_s * 1000:.1f} ms ready", flush=True)
    return metrics


def load(path):
    return json.loads(path.read_text())


def verify_episode(path, protocol, mode, block, arm, keys):
    metrics = load(path / "metrics.json")
    oracle = load(path / "oracle.json")
    schedule = [Offer(str(keys[int(offer.key) - 1]), offer.offset_s)
                for offer in offered(protocol, "stable", block)]
    expected = {str(key): expected_value(key) for key in keys}
    if oracle != expected or (metrics["mode"], metrics["block"], metrics["arm"]) != (mode, block, arm):
        raise ValueError(f"Incorrect episode binding or oracle at {path}")
    if not exact_cut(metrics["promotion"]) or not metrics["write_ok"] or (
        metrics["promotion"]["ancestor_end"] < metrics["fault"]["required_items_cut"]
    ):
        raise ValueError(f"Incomplete fault interval at {path}")
    with (path / "offers.csv").open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    if len(rows) != len(schedule) or len(rows) != metrics["offered"]:
        raise ValueError(f"Offer count mismatch at {path}")
    counts = Counter()
    completed_paths = {}
    clocks = [metrics[name] for name in ("ready_s", "write_ack_s", "service_started_s", "service_finished_s")]
    if not all(math.isfinite(value) for value in clocks) or clocks != sorted(clocks) or clocks[0] < 0:
        raise ValueError(f"Out-of-order recovery clocks at {path}")
    for row, offer in zip(rows, schedule, strict=True):
        if row["key"] != offer.key or float(row["arrived_s"]) != offer.offset_s:
            raise ValueError(f"Offer schedule mismatch at {path}")
        if not row["finished_s"]:
            if row["path"] != "expired" or row["value_json"]:
                raise ValueError(f"Unaccounted expiry at {path}")
            counts["expired"] += 1
            continue
        finished = float(row["finished_s"])
        if not max(clocks[2], offer.offset_s) <= finished <= clocks[3] or row["path"] not in {
            "wal": {"source", "certified"}, "geode-rebuild": {"rebuilt"},
            "direct-rebuild": {"source"}, "direct-demand": {"source"},
        }[arm]:
            raise ValueError(f"Unexpected route or completion time at {path}")
        if completed_paths.setdefault(offer.key, row["path"]) != row["path"]:
            raise ValueError(f"A memoized key changed serving route at {path}")
        counts["completed"] += 1
        counts["wrong"] += json.loads(row["value_json"]) != oracle[offer.key]
        counts["certified"] += row["path"] == "certified"
        counts["rebuilt"] += row["path"] == "rebuilt"
        counts["on_time"] += (json.loads(row["value_json"]) == oracle[offer.key]
                              and float(row["finished_s"]) <= offer.offset_s + protocol.deadline_s)
    for metric in ("completed", "expired", "wrong", "on_time", "certified", "rebuilt"):
        if metrics[metric] != counts[metric]:
            raise ValueError(f"Trace mismatch for {metric} at {path}")
    if arm in ("geode-rebuild", "direct-rebuild") and load(path / "rebuilt-projection.json") != oracle:
        raise ValueError(f"Archived rebuild disagrees with oracle at {path}")
    if arm == "geode-rebuild" and (
        sum(metrics["staged_counts"]) != len(keys) or metrics["source_revalidation_queries"]
    ):
        raise ValueError(f"Incomplete Geode publication or bypass at {path}")
    verify_foreground(path, metrics, completed_paths, oracle)
    for field in ("heap_blks_read", "heap_blks_hit", "idx_blks_read", "idx_blks_hit",
                  "backend_relation_read_bytes"):
        if (metrics[field] != metrics["source_counters_after"][field] - metrics["source_counters_before"][field]
                or metrics[field] < 0):
            raise ValueError(f"Unmatched PostgreSQL counters at {path}")
    expected_requests = sum(metrics[field] for field in ("heap_blks_read", "heap_blks_hit",
                                                          "idx_blks_read", "idx_blks_hit"))
    if metrics["heap_index_block_requests"] != expected_requests:
        raise ValueError(f"Target buffer total differs at {path}")
    resources = load(path / "resource-snapshots.json")
    read_ms = resources["postgres_read_ms"]
    if (metrics["host_device_read_bytes"] != device_delta(resources["devices_before"], resources["devices_end"])
            or metrics["source_backend_read_ms"] != read_ms["after"] - read_ms["before"]):
        raise ValueError(f"Read timing or host device census mismatch at {path}")
    total = delta(resources["before"], resources["served"])
    disk_read = next((p["disk_read_bytes"] for p in total["processes"]
                      if p["role"] == "winner:backend"), None)
    if metrics["winner_disk_read_bytes"] != disk_read or metrics["cpu_ns"] != total["cpu_total_ns"]:
        raise ValueError(f"Resource census mismatch at {path}")
    metrics["phase_cpu_ns"] = {
        name: delta(resources[start], resources[end])["cpu_total_ns"]
        for name, start, end in (
            ("prepare", "before", "prepared"), ("publish", "prepared", "published"),
            ("admit_and_serve", "published", "served"),
        )
    }
    return metrics


def verify_publication(probe, oracle, epoch):
    if (len(probe) != 2 or "5" not in probe or oracle["5"] is not None
            or not any(oracle[key] is not None for key in probe)
            or any(row["epoch"] != epoch or not row["certified"] or row["value"] != oracle[key]
                   for key, row in probe.items())):
        raise ValueError("Installed rebuild did not serve both a value and a deleted key")


def verify_foreground(path, metrics, completed_paths, oracle):
    arm = metrics["arm"]
    proof = load(path / "wal.json")["proof"]
    gateway = load(path / "gateway-replies.json")
    batches = gateway["foreground"]
    if (proof["epoch"] != metrics["epoch"] or proof["replay_end"] != metrics["promotion"]["ancestor_end"]
            or proof["complete"] != metrics["proof_complete"]
            or (arm == "geode-rebuild") != (proof.get("kind") == "sql-rebuild")):
        raise ValueError(f"Wrong serving binding at {path}")
    expected = {}
    if arm == "geode-rebuild":
        verify_publication(gateway["publication_probe"], oracle, proof["epoch"])
        expected = dict.fromkeys(completed_paths, True)
    elif arm == "wal" and proof["complete"]:
        with gzip.open(path / "receipts.json.gz", "rt", encoding="utf-8") as stream:
            originals = json.load(stream)
        for key in completed_paths:
            receipt = originals.get(key)
            expected[key] = bool(receipt and receipt_on_cut(receipt, proof)
                                 and proof["changed"].get(str(receipt["block"]), 0) <= receipt["lo"])
    seen = set()
    for batch in batches:
        keys = set(batch["keys"])
        if (len(keys) != len(batch["keys"]) or keys & seen or keys != set(batch["result"])
                or batch["epoch"] != proof["epoch"]
                or batch["mode"] != ("rebuilt" if arm == "geode-rebuild" else "certify")):
            raise ValueError(f"Unmatched Geode batch at {path}")
        seen.update(keys)
        for key, row in batch["result"].items():
            accepted = expected[key]
            served_route = "rebuilt" if arm == "geode-rebuild" else "certified"
            if (row["epoch"] != proof["epoch"] or not row["member"]
                    or row["certified"] != accepted or (row["reason"] == "served") != accepted
                    or completed_paths[key] != (served_route if accepted else "source")
                    or (accepted and row["value"] != oracle[key])):
                raise ValueError(f"Owner response does not match expected route at {path}, key {key}")
    if (seen != set(expected) or len(batches) != metrics["geode_queries"]
            or len(seen) != metrics["geode_keys"]):
        raise ValueError(f"Geode bypass or incomplete route evidence at {path}")


def aggregate(rows):
    fields = ("on_time", "ready_s", "prep_s", "publish_s", "geode_keys", "receipt_fill_s",
              "plain_fill_s", "winner_disk_read_bytes", "host_device_read_bytes",
              "source_backend_read_ms", "heap_index_block_requests", "cpu_ns")
    result = {}
    for field in fields:
        values = [row[field] for row in rows if row[field] is not None]
        result[field] = median(values) if values else None
    result["phase_cpu_ns"] = {}
    for phase in ("prepare", "publish", "admit_and_serve"):
        values = [row["phase_cpu_ns"][phase] for row in rows if row["phase_cpu_ns"][phase] is not None]
        result["phase_cpu_ns"][phase] = {"samples": len(values), "median": median(values) if values else None}
    result["wrong"] = sum(row["wrong"] for row in rows)
    result["completed"] = sum(row["completed"] for row in rows)
    result["offered"] = sum(row["offered"] for row in rows)
    return result


def analyze(run):
    design = load(run / "protocol.json")
    protocol = Protocol(**design["parameters"])
    modes = tuple(design["modes"])
    orders = tuple(map(tuple, design["orders"]))
    if (protocol != Protocol() or modes not in (("smoke",), ("cold", "warm"))
            or (design["uncounted"] and orders != ORDERS[:1])
            or (not design["uncounted"] and (modes != ("cold", "warm") or orders != ORDERS))):
        raise ValueError("The archived schedule does not match the study protocol")
    verify_gateway(load(run / "gateway-check.json"))
    for relative, digest in design["file_sha256"].items():
        source = run / "frozen-source" / relative
        if sha256(source.read_bytes()).hexdigest() != digest:
            raise ValueError(f"Frozen source mismatch: {relative}")
    groups = {}
    for mode in design["modes"]:
        keys = design["keys"][mode]
        if keys != keys_for(mode, protocol.resident_keys):
            raise ValueError("Frozen keys do not match the deterministic selection")
        groups[mode] = {
            arm: [verify_episode(run / f"{mode}-{block}-{arm}", protocol, mode, block, arm, keys)
                  for block in range(BLOCK_START, BLOCK_START + len(design["orders"]))]
            for arm in ARMS
        }
    result = {}
    for mode, arms in groups.items():
        comparisons = {}
        for arm in ARMS[1:]:
            effects = [(w["on_time"] - c["on_time"]) * 100 / w["offered"]
                       for w, c in zip(arms["wal"], arms[arm], strict=True)]
            comparisons[arm] = {"gain_pp": effects, "mean_gain_pp": mean(effects),
                                "winning_blocks": sum(value > 0 for value in effects)}
        result[mode] = {"arms": {arm: aggregate(rows) for arm, rows in arms.items()},
                        "wal_minus_controls": comparisons}
    episodes = [row for arms in groups.values() for rows in arms.values() for row in rows]
    valid = all(row["wrong"] == 0
                and (row["arm"] != "wal" or row["proof_complete"])
                and (row["arm"] != "geode-rebuild" or row["proof_complete"])
                and (row["arm"] not in {"direct-rebuild", "direct-demand"} or not row["geode_queries"])
                for row in episodes)
    storage_verified = False
    signal = False
    if {"cold", "warm"}.issubset(groups):
        storage_verified = all(
            cold["winner_disk_read_bytes"] is not None and warm["winner_disk_read_bytes"] is not None
            and cold["winner_disk_read_bytes"] >= MIN_READ_BYTES
            and cold["winner_disk_read_bytes"] >= 2 * warm["winner_disk_read_bytes"]
            and cold["source_backend_read_ms"] > warm["source_backend_read_ms"]
            and cold["host_device_read_bytes"] is not None and cold["host_device_read_bytes"] >= MIN_READ_BYTES
            for cold, warm in zip(groups["cold"]["direct-rebuild"],
                                  groups["warm"]["direct-rebuild"], strict=True)
        )
        signal = valid and storage_verified and all(
            row["mean_gain_pp"] >= MIN_GAIN_PP and row["winning_blocks"] >= 3
            for row in result["cold"]["wal_minus_controls"].values()
        )
    return {"regimes": result, "valid": valid, "storage_verified": storage_verified,
            "pass_local_signal": signal and not design["uncounted"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_mutually_exclusive_group(required=True)
    commands.add_argument("--smoke", action="store_true")
    commands.add_argument("--storage-smoke", action="store_true")
    commands.add_argument("--counted", action="store_true")
    commands.add_argument("--audit", type=Path)
    args = parser.parse_args()
    if args.audit:
        print(json.dumps(analyze(args.audit), sort_keys=True, indent=2))
        return
    modes = ("smoke",) if args.smoke else ("cold", "warm")
    orders = ORDERS if args.counted else ORDERS[:1]
    protocol = Protocol()
    run = new_run("matched-serving" if args.counted else "matched-serving-smoke")
    reader = build_reader(PG_BIN)
    keys = {mode: keys_for(mode, protocol.resident_keys) for mode in modes}
    sources = [*sorted((PROJECT / "src").glob("*.py")), PROJECT / "geode/GeodePilot.java",
               PROJECT / "wal_reader/read_tail.c", DOC]
    for source in sources:
        frozen = run / "frozen-source" / source.relative_to(PROJECT)
        frozen.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, frozen)
    design = {"modes": modes, "orders": orders, "parameters": asdict(protocol),
              "keys": keys, "uncounted": not args.counted,
              "file_sha256": {str(path.relative_to(PROJECT)): sha256(path.read_bytes()).hexdigest()
                              for path in sources}}
    write_json(run / "protocol.json", design)
    shutil.copyfile(DOC, run / DOC.name)
    print(f"Evidence directory: {run}", flush=True)
    summaries = []
    with RecordedCluster(GEODE_HOME, run / "runtime") as geode:
        write_json(run / "gateway-check.json", probe_gateway(geode))
        for index, order in enumerate(orders):
            block = BLOCK_START + index
            for mode in modes if index % 2 == 0 else modes[::-1]:
                for arm in order:
                    row = trial(run / f"{mode}-{block}-{arm}", geode, reader, protocol,
                                mode, arm, block, len(summaries) + 2, keys[mode])
                    summaries.append(row)
                    write_json(run / "episodes.json", summaries)
    result = analyze(run)
    write_json(run / "decision.json", result)
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
