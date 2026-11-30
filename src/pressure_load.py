"""Deterministic open-loop companion reads against a disjoint PostgreSQL table."""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
import csv
import ctypes
from dataclasses import asdict, dataclass
from functools import lru_cache
import math
import os
from pathlib import Path
import statistics
import sys
from threading import Condition, Event, Lock
import time

import psycopg


_MODULUS = 4093
_MULTIPLIER = 131
_PHASES = 17
_PHASE_STRIDE = 2039
_QUERY = """
    SELECT sum((metric + %s) %% 4093)
      FROM pressure_facts
     WHERE id BETWEEN %s AND %s
"""


def seed_pressure_relation(conn, max_work_units: int) -> int:
    """Create the disjoint immutable fact table on the original primary."""
    if not conn.autocommit or not (1 <= max_work_units <= 200_000):
        raise ValueError("Fact setup requires an autocommit primary and valid work units")
    rows = max_work_units + (_PHASES - 1) * _PHASE_STRIDE
    conn.execute("CREATE TABLE pressure_facts (id integer PRIMARY KEY, metric integer NOT NULL)")
    conn.execute("""
        INSERT INTO pressure_facts
        SELECT id, ((id * 131) %% 4093)
          FROM generate_series(1, %s) AS rows(id)
    """, (rows,))
    conn.execute("VACUUM (FREEZE, ANALYZE) pressure_facts")
    return rows


class _DarwinUsage(ctypes.Structure):
    # Stable Darwin rusage_info_v0 ABI, with CPU time in Mach absolute ticks.
    _fields_ = [
        ("uuid", ctypes.c_uint8 * 16),
        ("user", ctypes.c_uint64),
        ("system", ctypes.c_uint64),
        ("other", ctypes.c_uint64 * 8),
    ]


class _MachTimeBase(ctypes.Structure):
    _fields_ = [("numer", ctypes.c_uint32), ("denom", ctypes.c_uint32)]


@lru_cache(maxsize=1)
def _darwin_cpu_reader():
    try:
        function = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True).proc_pid_rusage
        clock = ctypes.CDLL(None).mach_timebase_info
    except (AttributeError, OSError):
        return None
    function.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.POINTER(_DarwinUsage)]
    function.restype = ctypes.c_int
    clock.argtypes = [ctypes.POINTER(_MachTimeBase)]
    clock.restype = ctypes.c_int
    ratio = _MachTimeBase()
    if clock(ctypes.byref(ratio)) != 0 or not ratio.numer or not ratio.denom:
        return None
    return function, ratio.numer, ratio.denom


def read_backend_cpu_ns(pid: int) -> tuple[int, int] | None:
    """Read a same-user backend's cumulative user and system CPU time."""
    if sys.platform == "darwin":
        reader = _darwin_cpu_reader()
        if reader is not None:
            function, numer, denom = reader
            usage = _DarwinUsage()
            if function(pid, 0, ctypes.byref(usage)) == 0:
                return usage.user * numer // denom, usage.system * numer // denom
    if sys.platform.startswith("linux"):
        try:
            stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            hz = os.sysconf("SC_CLK_TCK")
            return tuple(int(stat[index]) * 10**9 // hz for index in (11, 12))
        except (IndexError, OSError, ValueError):
            pass
    return None


@dataclass(frozen=True)
class PressureSpec:
    """All offered times and statement work are fixed before the episode."""

    offers_per_second: int
    duration_s: float
    deadline_s: float
    workers: int
    work_units: int
    start_offset_s: float = 0.0
    burst_high_s: float = 0.0
    burst_low_s: float = 0.0
    low_offers_per_second: int = 0

    def __post_init__(self):
        if not (1 <= self.workers <= 30 and 1 <= self.work_units <= 200_000):
            raise ValueError("Use 1–30 sessions, with 1–200,000 units per statement")
        if (self.offers_per_second <= 0 or self.duration_s <= 0 or self.deadline_s <= 0
                or self.start_offset_s < 0 or round(self.offers_per_second * self.duration_s) < 1):
            raise ValueError("The companion trace requires a positive rate, duration and deadline")

        if any((self.burst_high_s, self.burst_low_s, self.low_offers_per_second)) and not (
            self.burst_high_s > 0 and self.burst_low_s > 0
            and 0 < self.low_offers_per_second < self.offers_per_second
        ):
            raise ValueError("Burst traces require positive high and low intervals and a lower second rate")


def scheduled_offsets(spec: PressureSpec) -> tuple[float, ...]:
    """Generate the entire offer schedule before establishing any connections."""
    if not spec.low_offers_per_second:
        return tuple(spec.start_offset_s + i / spec.offers_per_second
                     for i in range(round(spec.offers_per_second * spec.duration_s)))
    offsets = []
    cycle = spec.burst_high_s + spec.burst_low_s
    for period in range(math.ceil(spec.duration_s / cycle)):
        start = period * cycle
        for within, length, rate in (
            (0.0, spec.burst_high_s, spec.offers_per_second),
            (spec.burst_high_s, spec.burst_low_s, spec.low_offers_per_second),
        ):
            begin = start + within
            segment = min(length, max(0.0, spec.duration_s - begin))
            offsets.extend(spec.start_offset_s + begin + i / rate
                           for i in range(round(segment * rate)))
    return tuple(offsets)


@dataclass(frozen=True)
class PressureObservation:
    sequence: int
    worker: int
    phase: int
    arrived_s: float
    submitted_s: float | None
    finished_s: float | None
    expected: int
    answer: int | None
    outcome: str


def expected_answers(work_units: int) -> tuple[int, ...]:
    """Use integer periodicity for an oracle independent of database results."""
    periods, remainder = divmod(work_units, _MODULUS)
    # Multiplication by 131 permutes the residues modulo 4093.
    cycle_total = periods * _MODULUS * (_MODULUS - 1) // 2
    return tuple(
        cycle_total + sum((_MULTIPLIER * (n + phase * _PHASE_STRIDE) + phase) % _MODULUS
                          for n in range(1, remainder + 1))
        for phase in range(_PHASES)
    )


class CompanionLoad:
    """Run read statements on independent promoted backends.

    The caller may prepare sessions before releasing the common clock.
    Workers share the next unclaimed offer, so faster workers can serve
    backlog. Every offer is retained. Statements are read-only, single
    backend, and never access the recovery experiment's target relation.
    """

    def __init__(self, connect: Callable[[], psycopg.Connection], spec: PressureSpec,
                 started: float | None = None):
        self.connect = connect
        self.spec = spec
        self.started = started
        self.offsets = scheduled_offsets(spec)
        self.count = len(self.offsets)
        self._answers = expected_answers(spec.work_units)
        self._next_offer = 0
        self._offer_lock = Lock()
        self._cancel = Event()
        self._go = Event()
        self._session_change = Condition()
        self._sessions_ready = 0
        self._session_error = None
        self._executor: ThreadPoolExecutor | None = None
        self._futures = []
        self._result = None

    def prepare(self, timeout_s: float = 15.0):
        if self._executor is not None:
            raise RuntimeError("Companion workload already prepared")
        self._executor = ThreadPoolExecutor(max_workers=self.spec.workers)
        self._futures = [self._executor.submit(self._run_worker, worker)
                         for worker in range(self.spec.workers)]
        with self._session_change:
            self._session_change.wait_for(
                lambda: self._sessions_ready == self.spec.workers or self._session_error is not None,
                timeout=timeout_s,
            )
        if self._session_error is not None or self._sessions_ready != self.spec.workers:
            self.cancel()
            if self._session_error is not None:
                raise RuntimeError("A companion session could not start") from self._session_error
            raise TimeoutError("Companion sessions did not become ready")
        return self

    def release(self, started: float | None = None):
        if self._executor is None or self._go.is_set():
            raise RuntimeError("Prepare and release a companion workload once")
        if started is not None:
            self.started = started
        if self.started is None:
            self.started = time.perf_counter()
        self._go.set()
        return self

    def start(self):
        return self.prepare().release()

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, _exc, _tb):
        if exc_type is None:
            self.finish()
        else:
            self.cancel()

    def cancel(self):
        self._cancel.set()
        self._go.set()
        if self._executor is not None:
            self._executor.shutdown(wait=True, cancel_futures=True)

    def _run_worker(self, worker):
        try:
            return self._worker(worker)
        except Exception as error:
            with self._session_change:
                if self._session_error is None:
                    self._session_error = error
                self._session_change.notify_all()
            raise

    def _worker(self, worker: int):
        observations = []
        with self.connect() as conn:
            if not conn.autocommit:
                raise ValueError("The pressure connection must use autocommit")
            conn.execute("SET max_parallel_workers_per_gather = 0")
            conn.execute("SET jit = off")
            conn.execute("SET work_mem = '16MB'")
            conn.execute("SET default_transaction_read_only = on")
            conn.execute("SET statement_timeout = '10s'")
            pid = conn.info.backend_pid
            ready = time.perf_counter()
            with self._session_change:
                self._sessions_ready += 1
                self._session_change.notify_all()
            self._go.wait()
            if self._cancel.is_set():
                return observations, {}

            cpu_before = read_backend_cpu_ns(pid)
            while not self._cancel.is_set():
                with self._offer_lock:
                    sequence = self._next_offer
                    if sequence >= self.count:
                        break
                    self._next_offer += 1
                phase = sequence % _PHASES
                arrived = self.offsets[sequence]
                expected = self._answers[phase]
                now = time.perf_counter() - self.started
                if now < arrived and self._cancel.wait(arrived - now):
                    break
                submitted = time.perf_counter() - self.started
                if submitted > arrived + self.spec.deadline_s:
                    observations.append(PressureObservation(
                        sequence, worker, phase, arrived, None, None, expected, None, "expired",
                    ))
                    continue
                low = 1 + phase * _PHASE_STRIDE
                high = low + self.spec.work_units - 1
                try:
                    answer = conn.execute(_QUERY, (phase, low, high), prepare=True).fetchone()[0]
                except psycopg.errors.QueryCanceled:
                    observations.append(PressureObservation(
                        sequence, worker, phase, arrived, submitted,
                        time.perf_counter() - self.started, expected, None, "timeout",
                    ))
                    continue
                observations.append(PressureObservation(
                    sequence, worker, phase, arrived, submitted,
                    time.perf_counter() - self.started, expected, answer, "returned",
                ))
            cpu_after = read_backend_cpu_ns(pid)
        return observations, {
            "worker": worker, "pid": pid, "ready_s": ready - self.started,
            "cpu_before_ns": cpu_before, "cpu_after_ns": cpu_after,
        }

    def finish(self) -> tuple[list[PressureObservation], dict]:
        if self._result is not None:
            return self._result
        if self._executor is None or not self._go.is_set():
            raise RuntimeError("Release the companion workload before finishing it")
        rows = []
        sessions = []
        try:
            for read in self._futures:
                observations, session = read.result()
                rows.extend(observations)
                sessions.append(session)
        finally:
            self._executor.shutdown(wait=True, cancel_futures=True)
        rows.sort(key=lambda row: row.sequence)
        if len(rows) != self.count or any(row.sequence != i for i, row in enumerate(rows)):
            raise RuntimeError("Companion workload did not record every offered request")

        returned = [row for row in rows if row.outcome == "returned"]
        correct = [row for row in returned if row.answer == row.expected]
        on_time = [row for row in correct if row.finished_s <= row.arrived_s + self.spec.deadline_s]
        cpu_samples = [sum(session["cpu_after_ns"]) - sum(session["cpu_before_ns"])
                       for session in sessions
                       if session["cpu_before_ns"] is not None and session["cpu_after_ns"] is not None]
        self._result = rows, {
            "offered": len(rows),
            "submitted": sum(row.submitted_s is not None for row in rows),
            "completed": len(returned),
            "wrong": len(returned) - len(correct),
            "on_time": len(on_time),
            "expired": sum(row.outcome == "expired" for row in rows),
            "timeouts": sum(row.outcome == "timeout" for row in rows),
            "late_correct": len(correct) - len(on_time),
            "median_returned_latency_s": (
                statistics.median(row.finished_s - row.arrived_s for row in returned)
                if returned else None
            ),
            "measured_cpu_sessions": len(cpu_samples),
            "sampled_cpu_ns": sum(cpu_samples),
            "sessions": sessions,
        }
        return self._result


def write_pressure_csv(path: Path, observations: list[PressureObservation]):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(PressureObservation.__dataclass_fields__))
        writer.writeheader()
        writer.writerows(asdict(row) for row in observations)
