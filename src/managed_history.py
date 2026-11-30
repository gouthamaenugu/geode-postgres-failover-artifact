"""Bind a live standby's staged pages and retained WAL to one managed promotion.

The controller owns the SQL endpoints, data directories, worker pipe, and
Geode publisher. These observations detect accidental source substitution
inside that boundary. They are not attestations from untrusted storage.
"""
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
import time

from natural_recovery import make_physical_proof
from pg_lab import _write_tli, lsn_int
from pilot import relation_identity
from scale_fixture import stage_summaries


@dataclass(frozen=True)
class Instance:
    data_dir: str
    data_file: tuple[int, int]
    wal_file: tuple[int, int]
    postmaster_pid: int
    started_second: int
    system_identifier: int

    def verify_local(self):
        directory = Path(self.data_dir)
        lines = (directory / "postmaster.pid").read_text().splitlines()
        if (not self.data_file == file_identity(directory)
                or not self.wal_file == file_identity(directory / "pg_wal")
                or int(lines[0]) != self.postmaster_pid or int(lines[2]) != self.started_second
                or Path(lines[1]).resolve() != directory):
            raise ValueError("Managed PostgreSQL process or directory changed")


def file_identity(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino


def observe(conn, managed_dir):
    path, postmaster, identifier = conn.execute("""
        SELECT current_setting('data_directory'),
               pg_read_file('postmaster.pid'),
               system_identifier FROM pg_control_system()
    """).fetchone()
    directory = Path(path).resolve()
    if directory != Path(managed_dir).resolve():
        raise ValueError("SQL connection belongs to a different PostgreSQL data directory")
    lines = postmaster.splitlines()
    pid, started = int(lines[0]), int(lines[2])
    instance = Instance(str(directory), file_identity(directory), file_identity(directory / "pg_wal"),
                        pid, started, int(identifier))
    instance.verify_local()
    return instance


@dataclass(frozen=True)
class Staged:
    origin: str
    relation: str
    timeline: int
    floor: int
    instance: Instance
    summaries: tuple


def stage_managed(conn, lab, origin, relation, floor, *, include_summaries=True):
    instance = observe(conn, lab.standby_dir)
    receiver = conn.execute("""
        SELECT sender_host, sender_port, received_tli FROM pg_stat_wal_receiver
        WHERE status = 'streaming' AND pg_is_in_recovery()
    """).fetchone()
    expected = (getattr(lab, "primary_ip", "127.0.0.1"), lab.ports["primary"], lab.origin_tli)
    if receiver != expected or relation_identity(conn) != relation:
        raise ValueError("Staging standby is not receiving from the assigned writer")
    _, rows, prefix, stats = stage_summaries(
        conn, arm="summary" if include_summaries else "demand", relation=relation, floor=floor, timeline=lab.origin_tli)
    instance.verify_local()
    return rows, Staged(origin, relation, lab.origin_tli, floor, instance, tuple(prefix)), stats


def observe_winner(conn, lab, promotion, relation):
    if conn.execute("SELECT pg_is_in_recovery()").fetchone()[0] or relation_identity(conn) != relation:
        raise ValueError("Winner role or relation differs")
    if (_write_tli(conn) != promotion["target_tli"]
            or lsn_int(conn.execute("SELECT pg_last_wal_replay_lsn()").fetchone()[0])
            != promotion["replay_end"]):
        raise ValueError("Promotion coordinates and winner differ")
    return observe(conn, lab.standby_dir)


def _verify_worker_instance(instance, timings, key):
    if timings is None:
        instance.verify_local()
        return
    start = time.perf_counter_ns()
    try:
        instance.verify_local()
    finally:
        timings[key] = time.perf_counter_ns() - start


def managed_proof(reader, staged, winner, binding, promotion, *, guard_timing=None):
    """Called in the publisher's worker, before any complete proof can reach Geode."""
    rejected = dict(binding, complete=False, changed={})
    start = time.perf_counter_ns() if guard_timing is not None else None
    matches = (isinstance(staged, Staged) and staged.instance == winner
               and staged.origin == binding["origin"] and staged.relation == binding["relation"]
               and staged.floor == binding["floor"] and staged.timeline == promotion["origin_tli"]
               and binding["replay_end"] == promotion["ancestor_end"])
    if guard_timing is not None:
        guard_timing["checked_binding_ns"] = time.perf_counter_ns() - start
    if not matches:
        return rejected, "demand-sql", [{"error": "Managed evidence source or coordinates differ"}]
    try:
        _verify_worker_instance(winner, guard_timing, "verified_winner_before_ns")
        result = make_physical_proof(
            reader, SimpleNamespace(standby_dir=Path(winner.data_dir)), staged.summaries,
            staged.relation, staged.floor, promotion, rejected, winner.system_identifier)
        _verify_worker_instance(winner, guard_timing, "verified_winner_after_ns")
    except (OSError, ValueError, IndexError) as exc:
        return rejected, "demand-sql", [{"error": str(exc)}]
    return result
