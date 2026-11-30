"""Attribute local recovery costs to the processes and connections actually sampled.

Darwin process counters use libproc and the Mach timebase. Linux counters
use procfs start ticks, CPU ticks and storage-accounted I/O. The reusable Geode cluster stays live during each
measurement window. A vanished or replaced process makes its group incomparable.
The PostgreSQL census covers the active postmaster(s) and their direct children,
including the benchmark connection. It cannot recover work in processes that
both started and exited between snapshots. We include CPU from reaped controller
children (the native WAL reader and other helpers reaped in the window). The
disk-byte tally covers paired sampled live processes, without reaped-reader bytes.
SQL TCP and Geode JSON-line IPC are two explicit channels, not all networking.
"""

from __future__ import annotations

import ctypes
from functools import lru_cache
import os
from pathlib import Path
import resource
import socket
import sys
import time

from geode_lab import GeodeCluster

CPU_COUNTERS = ("user_ns", "system_ns")
DISK_COUNTERS = ("disk_read_bytes", "disk_write_bytes")
PROCESS_COUNTERS = CPU_COUNTERS + DISK_COUNTERS
COMPONENTS = ("postgres", "geode", "controller")
TRANSPORT_COUNTERS = ("tx_bytes", "rx_bytes")


class _RUsageV2(ctypes.Structure):
    """Darwin SDK sys/resource.h, RUSAGE_INFO_V2."""
    _fields_ = [("ri_uuid", ctypes.c_uint8 * 16)] + [
        (f"ri_{name}", ctypes.c_uint64)
        for name in (
            "user_time", "system_time", "pkg_idle_wkups", "interrupt_wkups", "pageins",
            "wired_size", "resident_size", "phys_footprint", "proc_start_abstime",
            "proc_exit_abstime", "child_user_time", "child_system_time", "child_pkg_idle_wkups",
            "child_interrupt_wkups", "child_pageins", "child_elapsed_abstime",
            "diskio_bytesread", "diskio_byteswritten",
        )
    ]


class _Timebase(ctypes.Structure):
    _fields_ = [("numer", ctypes.c_uint32), ("denom", ctypes.c_uint32)]


class _TCPConnectionInfo(ctypes.Structure):
    """Darwin SDK netinet/tcp.h through the per-connection byte counters."""
    _fields_ = [
        ("state_and_scales", ctypes.c_uint32),
        ("options", ctypes.c_uint32),
        ("flags", ctypes.c_uint32),
        ("rto", ctypes.c_uint32),
        ("maxseg", ctypes.c_uint32),
        ("snd_ssthresh", ctypes.c_uint32),
        ("snd_cwnd", ctypes.c_uint32),
        ("snd_wnd", ctypes.c_uint32),
        ("snd_sbbytes", ctypes.c_uint32),
        ("rcv_wnd", ctypes.c_uint32),
        ("rttcur", ctypes.c_uint32),
        ("srtt", ctypes.c_uint32),
        ("rttvar", ctypes.c_uint32),
        ("fastopen_flags", ctypes.c_uint32),
        ("tx_packets", ctypes.c_uint64),
        ("tx_bytes", ctypes.c_uint64),
        ("tx_retransmit_bytes", ctypes.c_uint64),
        ("rx_packets", ctypes.c_uint64),
        ("rx_bytes", ctypes.c_uint64),
        ("rx_out_of_order_bytes", ctypes.c_uint64),
        ("tx_retransmit_packets", ctypes.c_uint64),
    ]


@lru_cache(maxsize=1)
def _darwin():
    if sys.platform != "darwin":
        raise RuntimeError("Resource collection for this benchmark requires Darwin")
    native = ctypes.CDLL(None, use_errno=True)
    native.proc_pid_rusage.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_void_p)
    native.proc_pid_rusage.restype = ctypes.c_int
    native.proc_listchildpids.argtypes = (ctypes.c_int, ctypes.c_void_p, ctypes.c_int)
    native.proc_listchildpids.restype = ctypes.c_int
    native.mach_timebase_info.argtypes = (ctypes.POINTER(_Timebase),)
    native.mach_timebase_info.restype = ctypes.c_int
    timebase = _Timebase()
    if native.mach_timebase_info(ctypes.byref(timebase)) or not (timebase.numer and timebase.denom):
        raise RuntimeError("Cannot read the Darwin Mach CPU timebase")
    return native, timebase.numer, timebase.denom


def _process(pid):
    if sys.platform == "linux":
        proc = Path("/proc") / str(pid)
        # The command in parentheses can contain spaces and right parentheses.
        fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
        ticks = os.sysconf("SC_CLK_TCK")
        io = dict(line.split(": ") for line in (proc / "io").read_text().splitlines())
        return {"cgroup": (proc / "cgroup").read_text().strip(),
                "start_abstime": int(fields[19]), "user_ns": int(fields[11]) * 10**9 // ticks,
                "system_ns": int(fields[12]) * 10**9 // ticks,
                "disk_read_bytes": int(io["read_bytes"]), "disk_write_bytes": int(io["write_bytes"])}
    native, numer, denom = _darwin()
    sample = _RUsageV2()
    ctypes.set_errno(0)
    if native.proc_pid_rusage(pid, 2, ctypes.byref(sample)):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    return {
        "start_abstime": sample.ri_proc_start_abstime,
        "user_ns": sample.ri_user_time * numer // denom,
        "system_ns": sample.ri_system_time * numer // denom,
        "disk_read_bytes": sample.ri_diskio_bytesread,
        "disk_write_bytes": sample.ri_diskio_byteswritten,
    }


def _children(pid):
    if sys.platform == "linux":
        return set(map(int, Path(f"/proc/{pid}/task/{pid}/children").read_text().split()))
    native, _, _ = _darwin()
    for size in (64, 256, 1024, 4096):
        pids = (ctypes.c_int * size)()
        ctypes.set_errno(0)
        count = native.proc_listchildpids(pid, pids, ctypes.sizeof(pids))
        if count < 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
        if count < size:
            return {child for child in pids[:count] if child > 0}
    raise RuntimeError("PostgreSQL child census exceeded the fixed safety bound")


def _json_line_bytes(text):
    return len(text) if text.isascii() else len(text.encode("utf-8"))


class _CountedOutput:
    def __init__(self, stream, count):
        self._stream = stream
        self._count = count

    def write(self, text):
        written = self._stream.write(text)
        self._count["tx_bytes"] += _json_line_bytes(text if written == len(text) else text[:written])
        return written

    def flush(self):
        return self._stream.flush()

    def close(self):
        return self._stream.close()


class _CountedInput:
    def __init__(self, stream, count):
        self._stream = stream
        self._count = count

    def __iter__(self):
        return self

    def __next__(self):
        text = next(self._stream)
        self._count["rx_bytes"] += _json_line_bytes(text)
        return text

    def close(self):
        return self._stream.close()


class MeasuredGeodeCluster(GeodeCluster):
    """Existing Geode cluster with the controller/Java pipe payload accounted."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._ipc_bytes = {"tx_bytes": 0, "rx_bytes": 0}

    def _start(self, name, *arguments, rpc=False):
        process, ready = super()._start(name, *arguments, rpc=rpc)
        if rpc:
            if process.stdin is None or process.stdout is None:
                raise RuntimeError("The measured Java RPC gateway requires two pipes")
            process.stdin = _CountedOutput(process.stdin, self._ipc_bytes)
            process.stdout = _CountedInput(process.stdout, self._ipc_bytes)
        return process, ready


def _sql_tcp(winner):
    if winner is None or sys.platform == "linux":
        return None
    with socket.fromfd(winner.fileno(), socket.AF_INET, socket.SOCK_STREAM) as connection:
        info = _TCPConnectionInfo.from_buffer_copy(
            connection.getsockopt(
                socket.IPPROTO_TCP, socket.TCP_CONNECTION_INFO, ctypes.sizeof(_TCPConnectionInfo)
            )
        )
        return {
            "identity": [winner.info.backend_pid, connection.getsockname()[1], connection.getpeername()[1]],
            "tx_bytes": info.tx_bytes, "rx_bytes": info.rx_bytes,
        }


def snapshot(geode, lab, winner=None):
    """Sample after setup I/O and before the oracle, with no in-flight requests."""
    started_ns = time.perf_counter_ns()
    expected = {"controller": {os.getpid(): "python"}, "geode": {}, "postgres": {}}
    errors = []
    geode_roles = {process.pid: name for name, process in geode._members.items()}
    client = geode._client
    if client is not None:
        geode_roles[client.pid] = "gateway"
    expected["geode"].update({
        process.pid: geode_roles.get(process.pid, "locator") for process in geode._processes
    })
    backend_pid = winner.info.backend_pid if winner is not None else None
    for name in sorted(lab.started):
        try:
            with (lab.data_dirs[name] / "postmaster.pid").open() as identity:
                pid = int(identity.readline())
            expected["postgres"][pid] = f"{name}:postmaster"
            expected["postgres"].update({
                child: f"{name}:child" for child in _children(pid)
            })
        except (OSError, ValueError, RuntimeError) as error:
            errors.append({"scope": "postgres", "role": f"{name}:census", "error": str(error)})
    if backend_pid is not None:
        if backend_pid not in expected["postgres"]:
            errors.append({"scope": "postgres", "role": "winner:backend", "error": "backend outside postmaster census"})
        expected["postgres"][backend_pid] = "winner:backend"

    processes = []
    for component, pids in expected.items():
        for pid, role in sorted(pids.items()):
            try:
                row = _process(pid)
            except OSError as error:
                errors.append({"scope": component, "role": role, "pid": pid, "error": str(error)})
                continue
            processes.append({"component": component, "role": role, "pid": pid, **row})
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    children = {
        "user_ns": round(usage.ru_utime * 1_000_000_000),
        "system_ns": round(usage.ru_stime * 1_000_000_000),
        "input_ops": usage.ru_inblock,
        "output_ops": usage.ru_oublock,
    }
    try:
        tcp = _sql_tcp(winner)
    except (OSError, ValueError, AttributeError) as error:
        tcp = None
        errors.append({"scope": "sql_tcp", "error": str(error)})
    ipc = {"identity": [client.pid], **geode._ipc_bytes} if hasattr(geode, "_ipc_bytes") and client else None
    ended_ns = time.perf_counter_ns()
    return {
        "snapshot_ns": (started_ns + ended_ns) // 2,
        "sampling_ns": ended_ns - started_ns,
        "processes": processes,
        "reaped_controller_children": children,
        "transport": {"sql_tcp": tcp, "geode_stdio": ipc},
        "errors": errors,
    }


def _identity(row):
    return (row["component"], row["role"], row["pid"], row["start_abstime"])


def _difference(before, after, counters):
    result = {name: after[name] - before[name] for name in counters}
    return None if any(value < 0 for value in result.values()) else result


def delta(before, after):
    """Return conservative scope totals and per-process deltas for two snapshots."""
    left = {_identity(item): item for item in before["processes"]}
    right = {_identity(item): item for item in after["processes"]}
    changes = []
    comparability_errors = []
    for key in sorted(left.keys() & right.keys()):
        change = _difference(left[key], right[key], PROCESS_COUNTERS)
        if change is None:
            comparability_errors.append(key[0])
            continue
        changes.append({**dict(zip(("component", "role", "pid", "start_abstime"), key, strict=True)),
                        **change, "cpu_ns": change["user_ns"] + change["system_ns"]})
    groups = {}
    for component in COMPONENTS:
        same_members = not any(
            identity[0] == component for identity in left.keys() ^ right.keys()
        )
        sample_good = component not in comparability_errors and not any(
            item["scope"] == component for item in before["errors"] + after["errors"]
        )
        members = [row for row in changes if row["component"] == component]
        complete = bool(members and same_members and sample_good)
        groups[component] = {
            "complete": complete,
            "matched_processes": len(members),
            **{
                counter: sum(row[counter] for row in members) if complete else None
                for counter in ("cpu_ns", *DISK_COUNTERS)
            },
        }
    children = _difference(
        before["reaped_controller_children"], after["reaped_controller_children"],
        (*CPU_COUNTERS, "input_ops", "output_ops"),
    )
    groups["reaped_controller_children"] = {
        "complete": children is not None,
        "cpu_ns": children["user_ns"] + children["system_ns"] if children is not None else None,
        "disk_read_bytes": None, "disk_write_bytes": None,
        "usage": children,
    }
    transport = {}
    for name, first in before["transport"].items():
        last = after["transport"][name]
        transport[name] = (
            _difference(first, last, TRANSPORT_COUNTERS)
            if first is not None and last is not None and first["identity"] == last["identity"]
            else None
        )
    complete_live = all(groups[name]["complete"] for name in COMPONENTS)
    phase_ns = after["snapshot_ns"] - before["snapshot_ns"]
    if phase_ns < 0:
        raise ValueError("Resource snapshots are out of order")
    return {
        "elapsed_ns": phase_ns,
        "cpu_total_ns": sum(group["cpu_ns"] for group in groups.values())
        if complete_live and children is not None else None,
        "disk_read_total_bytes": sum(groups[name]["disk_read_bytes"] for name in COMPONENTS)
        if complete_live else None,
        "disk_write_total_bytes": sum(groups[name]["disk_write_bytes"] for name in COMPONENTS)
        if complete_live else None,
        "groups": groups,
        "processes": changes,
        "transport": transport,
        "only_before": [left[key] for key in sorted(left.keys() - right.keys())],
        "only_after": [right[key] for key in sorted(right.keys() - left.keys())],
        "sampling_errors": before["errors"] + after["errors"],
    }
