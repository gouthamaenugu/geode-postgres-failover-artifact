"""SQL-first recovery with guarded on-demand page reads at a fenced promotion."""
from contextlib import contextmanager
from dataclasses import asdict
import gzip
from hashlib import sha256
import json
import time

import psycopg

from hybrid_recovery import AuditedReads
from managed_history import observe, observe_winner
from matched_serving import ObservedService
from natural_recovery import exact_cut
from pg_lab import _write_tli
from pilot import relation_identity
from study import write_json
from three_way_recovery import PageMemo


@contextmanager
def hold_fence(lab):
    """Hold a separate winner transaction across the complete fixed-cut service."""
    with lab.connect("standby") as guard, guard.transaction():
        guard.execute("LOCK TABLE public.items IN SHARE MODE NOWAIT")
        yield guard.info.backend_pid


def _identity(instance):
    # Local path and inode values bind both observations, but are not released.
    digest = sha256(json.dumps(asdict(instance), sort_keys=True).encode()).hexdigest()
    return {"digest": digest, "system_identifier": instance.system_identifier,
            "postmaster_pid": instance.postmaster_pid}


def page_stage(standby, lab, origin, relation, floor):
    """Bind the receipt issuer and streaming standby without reading WAL or summaries."""
    try:
        with lab.connect("primary") as writer:
            source = {"timeline": _write_tli(writer), "relation": relation_identity(writer),
                      "system_identifier": int(writer.execute(
                          "SELECT system_identifier FROM pg_control_system()").fetchone()[0])}
        receiver = standby.execute("""
            SELECT sender_host, sender_port, received_tli FROM pg_stat_wal_receiver
            WHERE status = 'streaming' AND pg_is_in_recovery()
        """).fetchone()
        expected = (getattr(lab, "primary_ip", "127.0.0.1"), lab.ports["primary"], lab.origin_tli)
        instance = _identity(observe(standby, lab.standby_dir))
        return {"origin": origin, "relation": relation, "floor": floor,
                "assigned_sender": list(expected), "receiver": list(receiver) if receiver else None,
                "source": source, "instance": instance, "standby_relation": relation_identity(standby)}
    except (OSError, ValueError, IndexError, psycopg.Error) as exc:
        return {"error": type(exc).__name__}


def page_winner(winner, lab, promotion, binding, staged, fence_pid):
    try:
        instance = _identity(observe_winner(winner, lab, promotion, binding["relation"]))
        lock = winner.execute("""
            SELECT pid, mode, granted FROM pg_locks
            WHERE pid = %s AND locktype = 'relation' AND relation = 'public.items'::regclass
              AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
              AND mode = 'ShareLock' AND granted
        """, (fence_pid,)).fetchone()
        verified = (
            "error" not in staged and lock is not None and "primary" not in lab.started
            and staged["receiver"] == staged["assigned_sender"]
            and staged["receiver"][-1] == promotion["origin_tli"] == staged["source"]["timeline"]
            and staged["source"]["system_identifier"] == instance["system_identifier"]
            and staged["instance"] == instance
            and staged["standby_relation"] == staged["source"]["relation"] == binding["relation"]
            and all(staged[field] == binding[field] for field in ("origin", "relation", "floor"))
            and exact_cut(promotion) and promotion["ancestor_end"] == binding["replay_end"]
        )
        return {"verified": verified, "instance": instance, "lock": list(lock) if lock else None,
                "old_primary_stopped": "primary" not in lab.started}
    except (OSError, ValueError, IndexError, psycopg.Error) as exc:
        return {"verified": False, "error": type(exc).__name__}


def publish_page(geode, binding, page_witness, started):
    """Publish only the routing epoch. A raw owner response alone never certifies a key."""
    result = {"started_s": time.perf_counter() - started, "published_s": None, "error": None}
    if page_witness["verified"]:
        try:
            geode.install(binding)
        except TimeoutError as exc:
            geode.put({}, expected_epoch=binding["epoch"])
            result["error"] = type(exc).__name__
        except RuntimeError as exc:
            result["error"] = type(exc).__name__
        else:
            result["published_s"] = time.perf_counter() - started
    return result


class PageReads(AuditedReads):
    def __init__(self, winner, binding):
        super().__init__(winner, binding)
        self.page_lsns = PageMemo()

    def read_pages(self, receipts):
        # The raw owner route returns the stored entry before receipt validation.
        well_formed = {
            key: row for key, row in receipts.items()
            if isinstance(row, dict)
            and all(type(row.get(name)) is int and 0 <= row[name] < 2**63
                    for name in ("block", "lo", "hi", "xmax"))
            and all(isinstance(row.get(name), str) for name in ("value", "origin", "relation"))
        }
        return super().read_pages(well_formed)


class PageService(ObservedService):
    def __init__(self, geode, reads, binding, future, started):
        super().__init__(geode, reads, "row", binding)
        self.future = future
        self.started = started
        self.activated_s = None
        self.batches = []

    def resolve(self, keys):
        if self.future is not None and self.future.done():
            publication = self.future.result()
            self.future = None
            if publication["published_s"] is not None:
                self.arm = "page"
                self.activated_s = time.perf_counter() - self.started
        starts = time.perf_counter() - self.started
        first = [key for key in keys if key not in self.memo]
        result = super().resolve(keys)
        self.batches.append({"started_s": starts, "keys": keys, "first": first,
                             "uses_proof": False, "uses_page": self.arm == "page"})
        return result


def archive_page(path, staged, page_witness, publication, reads, receipts):
    write_json(path / "page.json", {"staged": staged, "winner": page_witness,
                                    "publication": publication, "page_lsns": reads.page_lsns,
                                    "page_batches": reads.page_lsns.batches})
    with gzip.open(path / "receipts.json.gz", "wt", encoding="utf-8") as stream:
        json.dump(receipts, stream)
