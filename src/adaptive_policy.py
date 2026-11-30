"""Pre-decode admission for a single managed promotion. Costs never certify data."""
from dataclasses import asdict, dataclass
import math
import os
from pathlib import Path
import stat
import subprocess
import sys
import time

from challenge_cold import resident_pages, segment_ranges
from evidence import summary_prefix
from linux_budget import controller_path, read_map
from scale_wal import DEFAULT_WAL_SEGMENT_SIZE


MIB = 1024**2


@dataclass(frozen=True)
class Limits:
    # Independent deployment inputs. Unknown throughput estimates disable WAL.
    sql_capacity_qps: float | None = None
    decode_Bps: float | None = None
    scanner_Bps: int = MIB
    max_span_B: int = 512 * MIB
    max_cold_B: int = MIB
    max_scan_s: float = 2.0
    startup_s: float = .15
    reserve_B: int = 256 * 1024


def disk_device(path):
    dev = os.stat(path).st_dev
    node = Path(f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}").resolve(strict=True)
    if (node / "partition").exists():
        node = node.parent
    # No inferred accounting mapping across dm, RAID, network, or stacked devices.
    if any((node / "slaves").iterdir()):
        raise ValueError("Stacked WAL device has no verified throttle mapping")
    return (node / "dev").read_text().strip()


@dataclass(frozen=True)
class ScannerCap:
    group: Path
    device: str
    rate: int

    def verify(self, wal):
        if sys.platform != "linux" or self.rate <= 0 or disk_device(wal) != self.device:
            raise ValueError("Scanner cap and WAL device differ")
        if self.group.name != "decoder" or self.group.resolve(strict=True) != self.group:
            raise ValueError("Invalid scanner group")
        hierarchy = self.group.relative_to("/sys/fs/cgroup")
        if len(hierarchy.parts) < 2 or "io" not in (self.group.parent / "cgroup.subtree_control").read_text().split():
            raise ValueError("Scanner I/O controller unavailable")
        def rate(group):
            row = read_map(group / "io.max").get(self.device, "")
            term = next((t[5:] for t in row.split() if t.startswith("rbps=")), "")
            if not term.isdecimal() or int(term) < 1:
                raise ValueError("Missing finite read-bandwidth limit")
            return int(term)
        if rate(self.group) != self.rate or rate(self.group.parent) <= self.rate:
            raise ValueError("Scanner or aggregate budget differs")


def provision(budget, scanner_Bps):
    """Run once before spawning SQL, Geode or workers in a delegated systemd unit."""
    parent = budget.group
    if parent != controller_path() or not parent.name.startswith("geode-distributed-"):
        raise ValueError("Expected a dedicated benchmark service")
    foreground, decoder = parent / "foreground", parent / "decoder"
    foreground.mkdir()
    decoder.mkdir()
    (foreground / "cgroup.procs").write_text(str(os.getpid()))
    (parent / "cgroup.subtree_control").write_text("+io")
    cmd = ["tee", str(decoder / "io.max")]
    if os.geteuid():
        cmd = ["sudo", "-n", *cmd]
    subprocess.run(cmd, input=f"{budget.device} rbps={scanner_Bps}\n", text=True,
                   capture_output=True, check=True)
    return ScannerCap(decoder, budget.device, scanner_Bps)


def survey(wal, timeline, start, cut, expected_dir, max_span):
    if not 0 < start <= cut < 2**64 or cut - start > max_span:
        raise ValueError("Uncovered interval outside scan claim")
    if sys.platform != "linux":
        raise ValueError("Exact WAL residency requires Linux")
    size = DEFAULT_WAL_SEGMENT_SIZE
    page = os.sysconf("SC_PAGE_SIZE")
    records = []
    directory = os.open(wal, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        st = os.fstat(directory)
        if (st.st_dev, st.st_ino) != expected_dir:
            raise ValueError("WAL directory differs from winner identity")
        for name, low, high in segment_ranges(timeline, start, cut, size) if start < cut else ():
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=directory)
            try:
                info = os.fstat(fd)
                if (not stat.S_ISREG(info.st_mode) or info.st_size != size or info.st_dev != st.st_dev
                        or info.st_uid != os.geteuid()):
                    raise ValueError("WAL file type, size, device, or mincore ownership unknown")
                base = low // page * page
                length = (high - base + page - 1) // page * page
                hot = resident_pages(fd, base, length, page)
                now = os.stat(name, dir_fd=directory, follow_symlinks=False)
                if not os.path.samestat(info, now) or now.st_size != size or info.st_mtime_ns != now.st_mtime_ns:
                    raise ValueError("Retained WAL changed during survey")
                records.append(dict(name=name, low=low, high=high, pages=length//page, resident=hot,
                                    dev=info.st_dev, ino=info.st_ino, mtime_ns=info.st_mtime_ns))
            finally:
                os.close(fd)
    finally:
        os.close(directory)
    cold = sum((r["pages"]-r["resident"])*page for r in records)
    return dict(timeline=timeline, start=start, cut=cut, span_B=cut-start, cold_B=cold,
                segments=records, page_B=page)


def decide(limits, offered_qps, remaining_s, page_verified, inspect):
    """Select before starting a decoder. A missing measurement always selects exact SQL."""
    result = dict(route="sql", limits=asdict(limits), offered_qps=offered_qps,
                  remaining_s=remaining_s, observed_ns=time.monotonic_ns())
    try:
        settings = (limits.sql_capacity_qps, limits.decode_Bps, limits.scanner_Bps,
                    limits.max_span_B, limits.max_scan_s, remaining_s, offered_qps)
        if not all(type(v) in (int, float) and math.isfinite(v) and v > 0 for v in settings):
            raise ValueError("Missing positive workload or throughput bound")
        if (type(limits.scanner_Bps) is not int or type(limits.max_span_B) is not int
                or type(limits.max_cold_B) is not int or limits.max_cold_B < 0
                or type(limits.reserve_B) is not int or limits.reserve_B < 0
                or not math.isfinite(limits.startup_s) or limits.startup_s < 0):
            raise ValueError("Invalid scanner limits")
        if page_verified is not True:
            raise ValueError("Winner or page binding unverified")
        if offered_qps <= limits.sql_capacity_qps:
            result["reason"] = "forecast within SQL capacity"
            return result
        observation = inspect()
        result["survey"] = observation
        if observation["span_B"] > limits.max_span_B:
            result.update(route="page", reason="uncovered span exceeds claim")
            return result
        predicted = (limits.startup_s + observation["span_B"] / limits.decode_Bps
                     + (observation["cold_B"] + limits.reserve_B) / limits.scanner_Bps)
        result["predicted_scan_s"] = predicted
        elapsed = (time.monotonic_ns() - result["observed_ns"]) / 1e9
        available = min(limits.max_scan_s, remaining_s - elapsed)
        if observation["cold_B"] > limits.max_cold_B or predicted >= available:
            result.update(route="page", reason="scan exceeds cold-byte or time budget")
        else:
            result.update(route="wal", reason="bounded scan fits", timeout_s=available)
    except (OSError, ValueError, TypeError, KeyError, IndexError, OverflowError) as exc:
        result["reason"] = str(exc)
    return result


def inspect_span(staged, winner, binding, promotion, cap, limits):
    from managed_history import Staged
    from natural_recovery import exact_cut
    if (not isinstance(staged, Staged) or staged.instance != winner or not exact_cut(promotion)
            or staged.origin != binding["origin"] or staged.relation != binding["relation"]
            or staged.timeline != promotion["origin_tli"] or staged.floor != binding["floor"]
            or binding["replay_end"] != promotion["ancestor_end"] or cap is None
            or cap.rate != limits.scanner_Bps):
        raise ValueError("Missing managed promotion or kernel scan budget")
    winner.verify_local()
    wal = Path(winner.data_dir) / "pg_wal"
    cap.verify(wal)
    cut = binding["replay_end"]
    prefix = summary_prefix(staged.summaries, staged.timeline, staged.floor, cut)
    if tuple(prefix) != staged.summaries or any(s.relation_limit for s in prefix):
        raise ValueError("Staged coverage refused")
    start = prefix[-1].end if prefix else staged.floor
    if cut - start > limits.max_span_B:
        return dict(timeline=staged.timeline, start=start, cut=cut, span_B=cut-start)
    return survey(wal, staged.timeline, start, cut, winner.wal_file, limits.max_span_B)


@dataclass(frozen=True)
class AdmittedReader(os.PathLike):
    path: Path
    cap: ScannerCap
    observation: dict
    expires_ns: int
    identifier: int
    directory_identity: tuple

    def __fspath__(self):
        return os.fspath(self.path)

    def enter(self, wal):
        self.cap.verify(wal)
        (self.cap.group / "cgroup.procs").write_text(str(os.getpid()))
        self.check(wal)

    def check(self, wal):
        self.cap.verify(wal)
        if controller_path() != self.cap.group:
            raise ValueError("Proof worker outside scanner cap")
        directory = wal.stat()
        if (directory.st_dev, directory.st_ino) != self.directory_identity:
            raise ValueError("Surveyed WAL directory changed")
        for row in self.observation["segments"]:
            file = (wal / row["name"]).lstat()
            if ((file.st_dev, file.st_ino, file.st_mtime_ns) != (row["dev"], row["ino"], row["mtime_ns"])
                    or not stat.S_ISREG(file.st_mode) or file.st_size != DEFAULT_WAL_SEGMENT_SIZE):
                raise ValueError("Surveyed WAL file changed")
        timeout = (self.expires_ns - time.monotonic_ns()) / 1e9
        if timeout <= 0:
            raise ValueError("Admitted scan expired")
        return timeout

    def native_timeout(self, wal, timeline, start, end, segment_size, identifier):
        obs = self.observation
        if (timeline, start, end, segment_size, identifier) != (
                obs["timeline"], obs["start"], obs["cut"], DEFAULT_WAL_SEGMENT_SIZE, self.identifier):
            raise ValueError("Native attempt exceeds the admitted WAL coordinates")
        return self.check(wal)


def probe_cap(cap, file):
    """Exercise direct device reads by an actual child before the timed cohort."""
    cap.verify(file.parent)
    size = 4 * cap.rate
    if size % 65536:
        raise ValueError("Calibration expects an integral number of direct 64 KiB reads")
    with file.open("wb") as output:
        output.write(b"c" * size)
        output.flush()
        os.fsync(output.fileno())
    def read_bytes():
        fields = dict(line.partition(" ")[::2] for line in (cap.group / "io.stat").read_text().splitlines()).get(cap.device, "")
        return int(dict(t.split("=") for t in fields.split()).get("rbytes", 0))
    before = read_bytes()
    program = ("import os, sys; from pathlib import Path; "
               "Path(sys.argv[1],'cgroup.procs').write_text(str(os.getpid())); "
               "os.execvp('dd',sys.argv[2:])")
    started = time.monotonic()
    child = subprocess.Popen([sys.executable,"-c",program,str(cap.group),"dd",f"if={file}",
                              "of=/dev/null","iflag=direct","bs=64K",f"count={size//65536}","status=none"])
    try:
        while child.poll() is None and time.monotonic()-started < 1:
            if controller_path(child.pid) == cap.group:
                break
            time.sleep(.01)
        if controller_path(child.pid) != cap.group:
            raise ValueError("Direct-read probe did not enter scanner group")
        if child.wait(timeout=12):
            raise ValueError("Scanner direct-read probe failed")
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    elapsed = time.monotonic()-started
    charged = read_bytes()-before
    if charged < size or not 3.0 <= elapsed <= 9.0:
        raise ValueError(f"Scanner cap direct-read charge or duration differs: {charged}, {elapsed}")
    return dict(requested_B=size, charged_B=charged, elapsed_s=elapsed, rate_Bps=cap.rate,
                cap_readback=read_map(cap.group/"io.max")[cap.device],
                aggregate_readback=read_map(cap.group.parent/"io.max")[cap.device])
