"""Named old-timeline WAL cache conditioning for the disposable two-host trial."""
import ctypes
from dataclasses import dataclass
import json
import mmap
import os
from pathlib import Path
import stat
import sys
import time

from scale_wal import DEFAULT_WAL_SEGMENT_SIZE


@dataclass(frozen=True)
class ChallengeReader(os.PathLike):
    """Use the historical decoder/parser with the challenge's cold-read time budget."""
    path: Path
    timeout_s: int = 120

    def __fspath__(self):
        return os.fspath(self.path)


def segment_ranges(timeline, floor, cut, size=DEFAULT_WAL_SEGMENT_SIZE):
    if not (0 < timeline < 2**32 and 0 < floor < cut < 2**64 and
            2**20 <= size <= 2**30 and size & (size - 1) == 0):
        raise ValueError("Invalid old-timeline WAL bounds or segment size")
    for number in range(floor // size, (cut - 1) // size + 1):
        log, seg = divmod(number, 2**32 // size)
        yield (f"{timeline:08X}{log:08X}{seg:08X}", max(floor - number * size, 0),
               min(cut - number * size, size))


def resident_pages(fd, offset, length, page_size):
    """Observe Linux file cache through a PROT_NONE shared map without faulting data."""
    if sys.platform != "linux" or ctypes.sizeof(ctypes.c_long) != 8:
        raise OSError("The challenge mincore probe requires 64-bit Linux")
    libc = ctypes.CDLL(None, use_errno=True)
    libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int,
                          ctypes.c_int, ctypes.c_int, ctypes.c_long]
    libc.mmap.restype = ctypes.c_void_p
    libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.POINTER(ctypes.c_ubyte)]
    libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    base = libc.mmap(None, length, 0, mmap.MAP_SHARED, fd, offset)
    if base == ctypes.c_void_p(-1).value:
        raise OSError(ctypes.get_errno(), "mmap of retained WAL failed")
    try:
        vector = (ctypes.c_ubyte * (length // page_size))()
        if libc.mincore(base, length, vector):
            raise OSError(ctypes.get_errno(), "mincore of retained WAL failed")
        return sum(page & 1 for page in vector)
    finally:
        if libc.munmap(base, length):
            raise OSError(ctypes.get_errno(), "munmap of retained WAL failed")


def condition_segment(wal_fd, name, low, high, size, page_size):
    start = low // page_size * page_size
    stop = (high + page_size - 1) // page_size * page_size
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=wal_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size != size:
            raise ValueError(f"Unexpected retained WAL type or size for {name}")
        began = time.perf_counter_ns()
        before = resident_pages(fd, start, stop - start, page_size)
        os.fsync(fd)
        os.posix_fadvise(fd, start, stop - start, os.POSIX_FADV_DONTNEED)
        after = resident_pages(fd, start, stop - start, page_size)
        rebound = os.stat(name, dir_fd=wal_fd, follow_symlinks=False)
        if not os.path.samestat(st, rebound) or rebound.st_size != size:
            raise ValueError(f"Retained WAL name changed during cache conditioning: {name}")
        return {"name": name, "device": st.st_dev, "inode": st.st_ino, "size": size,
                "low": low, "high": high, "advice_low": start, "advice_high": stop,
                "pages": (stop-start) // page_size, "before": before, "after": after,
                "start_ns": began, "end_ns": time.perf_counter_ns()}
    finally:
        os.close(fd)


def cold_condition(lab, floor, promotion, path):
    """Advise precisely the named retained source WAL on the promoted disposable winner.

    Both the per-file mincore checks and file-scoped fsync/DONTNEED are inside
    the measured fault clock. The existing instrumented decoder observes actual
    residency again immediately before its own first record search.
    """
    begin = time.perf_counter_ns()
    timeline = promotion["origin_tli"]
    cut = promotion["ancestor_end"]
    size = DEFAULT_WAL_SEGMENT_SIZE  # also required by the stock study decoder
    page_size = os.sysconf("SC_PAGE_SIZE")
    evidence = {"start_ns": begin, "timeline": timeline, "target_tli": promotion["target_tli"],
                "floor": floor, "cut": cut, "segment_size": size, "page_size": page_size,
                "segments": [], "error": None}
    try:
        if ("primary" in lab.started or lab.origin_tli != timeline
                or promotion["target_tli"] <= timeline
                or not cut == promotion["replay_end"] == promotion["fork_lsn"]
                or not lab.topology["crash"]["confirmed_dead"]
                or lab.topology["primary_machine_sha256"] == lab.topology["winner_machine_sha256"]):
            raise ValueError("Conditioning requires a fenced disposable source and verified promotion")
        wal_fd = os.open(lab.standby_dir / "pg_wal", os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            for name, low, high in segment_ranges(timeline, floor, cut, size):
                evidence["segments"].append(condition_segment(wal_fd, name, low, high, size, page_size))
        finally:
            os.close(wal_fd)
    except BaseException as exc:
        evidence["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        evidence["end_ns"] = time.perf_counter_ns()
        (path / "wal-conditioning.json").write_text(json.dumps(evidence, indent=2) + "\n")
    return evidence


def native_sample(worker_pid, reader, group):
    """Sample only direct native children of the trial's one proof worker.

    Each native subprocess comes from subprocess.run in that worker's main
    thread. The stat birth tick disambiguates PID reuse; the monotonic brackets
    enclose the read of /proc/PID/io. Short-lived processes can escape a poll.
    Their native scan sidecars still supply the total charge.
    """
    begin = time.perf_counter_ns()
    observations = []
    unavailable = []
    if worker_pid is not None:
        children_file = Path(f"/proc/{worker_pid}/task/{worker_pid}/children")
        try:
            children = children_file.read_text().split()
        except FileNotFoundError:
            children = []
        for child in children:
            proc = Path("/proc") / child
            try:
                if not os.path.samefile(proc / "exe", reader):
                    continue
                birth = int((proc / "stat").read_text().rsplit(")", 1)[1].split()[19])
                cgroup = next(line[3:] for line in (proc / "cgroup").read_text().splitlines()
                              if line.startswith("0::"))
                if Path("/sys/fs/cgroup") / cgroup.lstrip("/") != Path(group):
                    raise ValueError("Native WAL reader escaped the trial cgroup")
                argv = (proc / "cmdline").read_bytes().rstrip(b"\0").split(b"\0")
                if len(argv) != 7:
                    # A newly exited Linux process may briefly yield an empty cmdline.
                    if argv == [b""]:
                        continue
                    raise ValueError("Unexpected native WAL scan command")
                timeline, floor, cut, _, identifier = map(int, argv[2:])
                lo = time.perf_counter_ns()
                io_value = (proc / "io").read_text()
                hi = time.perf_counter_ns()
                read_bytes = int(next(line.split()[1] for line in io_value.splitlines()
                                      if line.startswith("read_bytes:")))
                if birth != int((proc / "stat").read_text().rsplit(")", 1)[1].split()[19]):
                    continue
                observations.append({"pid": int(child), "start_ticks": birth,
                                     "before_ns": lo, "after_ns": hi, "read_bytes": read_bytes,
                                     "timeline": timeline, "floor": floor, "cut": cut,
                                     "system_identifier": identifier, "cgroup": cgroup})
            except (FileNotFoundError, ProcessLookupError):
                continue
            except (OSError, ValueError, IndexError, StopIteration) as exc:
                unavailable.append({"pid": int(child), "error": repr(exc)})
    return {"begin_ns": begin, "end_ns": time.perf_counter_ns(),
            "readers": observations, "unavailable": unavailable}


def window_read_bounds(scan, samples, start_ns, end_ns=None):
    """Bound one native scan's charged bytes in a clock window from monotone counters.

    An open end denotes complete drainage of this scan. No interpolation is
    used. With insufficient samples a bound can span the entire scan charge.
    """
    if start_ns < 0 or end_ns is not None and end_ns < start_ns:
        raise ValueError("Invalid accounting window")
    total = scan["proc_read_after"] - scan["proc_read_before"]
    if not 0 <= total or not 0 < scan["start_ns"] <= scan["end_ns"]:
        raise ValueError("Unobserved or invalid scan endpoint counters")
    # The native CLOCK_MONOTONIC sample precedes the /proc read, hence no
    # scan-attributed charge has accrued *by* this start timestamp.
    anchors = [(scan["start_ns"], scan["start_ns"], 0)]
    pids = set()
    match = ("pid", "timeline", "floor", "cut", "system_identifier")
    for sample in samples:
        found = False
        for row in sample["readers"]:
            if any(row[key] != scan[key] for key in match):
                continue
            found = True
            pids.add(row["start_ticks"])
            if not sample["begin_ns"] <= row["before_ns"] <= row["after_ns"] <= sample["end_ns"]:
                raise ValueError("Sampler counter lies outside its observation")
            count = min(total, max(0, row["read_bytes"] - scan["proc_read_before"]))
            anchors.append((row["before_ns"], row["after_ns"], count))
        # If the worker's child has exited after the native end timestamp,
        # the end counter has been read. Errors are retained as unknown.
        if not found and not sample["unavailable"] and sample["begin_ns"] >= scan["end_ns"]:
            anchors.append((sample["end_ns"], sample["end_ns"], total))
    if len(pids) > 1:
        raise ValueError("Multiple process births match the same native scan")
    anchors.sort()
    if any(b[2] < a[2] and a[1] < b[0] for a, b in zip(anchors, anchors[1:])):
        raise ValueError("Native read counter moved backwards")
    def counter_bounds(at):
        lower = max((n for _, hi, n in anchors if hi <= at), default=0)
        upper = min((n for lo, _, n in anchors if lo >= at), default=total)
        if lower > upper:
            raise ValueError("Inconsistent native read bounds")
        return lower, upper

    first_low, first_high = counter_bounds(start_ns)
    last_low, last_high = (total, total) if end_ns is None else counter_bounds(end_ns)
    return {"lower_B": max(0, last_low-first_high), "upper_B": last_high-first_low}
