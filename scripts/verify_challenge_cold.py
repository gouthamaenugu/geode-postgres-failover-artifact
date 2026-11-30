"""Exercise the Linux challenge probes on a disposable synthetic WAL-named file."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from challenge_cold import (ChallengeReader, cold_condition, native_sample, segment_ranges,
                            window_read_bounds)


# A paced byte reader allows several kernel counter samples on a local Linux
# filesystem. It does not decode WAL. Instrumentation is the study's C wrapper.
FRONTEND = """
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
extern uint64_t XLogFindNextRecord(void *, uint64_t);
extern void XLogReaderFree(void *);
int main(int argc, char **argv) {
    char name[4096], buffer[65536];
    snprintf(name, sizeof name, "%s/000000010000000000000000", argv[1]);
    FILE *f = fopen(name, "rb");
    if (!f) return 1;
    XLogFindNextRecord(NULL, 0);
    while (fread(buffer, 1, sizeof buffer, f) > 0) usleep(2500);
    if (ferror(f)) return 2;
    fclose(f);
    XLogReaderFree(NULL);
    return 0;
}
"""
STUB = """
#include <stdint.h>
uint64_t XLogFindNextRecord(void *s, uint64_t p) { return 0; }
void XLogReaderFree(void *s) {}
"""


def run(tmp):
    if sys.platform != "linux":
        raise RuntimeError("The mincore and /proc probes require Linux")
    assert list(segment_ranges(3, 2**32-1, 2**32+1)) == [
        ("0000000300000000000000FF", 2**24-1, 2**24),
        ("000000030000000100000000", 0, 1)]
    wal = tmp / "pg_wal"
    wal.mkdir()
    file = wal / "000000010000000000000000"
    content = os.urandom(2**24)
    expected_hash = hashlib.sha256(content).hexdigest()
    file.write_bytes(content)
    os.environ["GEODE_SCAN_LOGDIR"] = str(tmp)
    # Only process bytes are an endpoint in this local test. Pick any block
    # device that exposes the standard read-sectors field for the C wrapper.
    os.environ["GEODE_SCAN_DISK_STAT"] = str(next(Path("/sys/block").glob("*/stat")))
    (tmp/"reader.c").write_text(FRONTEND)
    (tmp/"stub.c").write_text(STUB)
    reader = ChallengeReader(tmp/"native")
    subprocess.run(["cc", tmp/"reader.c", tmp/"stub.c", ROOT/"wal_reader/linux_scan_io.c",
                    "-Wl,--wrap=main,--wrap=XLogFindNextRecord,--wrap=XLogReaderFree",
                    "-o", reader], check=True)
    lab = SimpleNamespace(standby_dir=tmp, started={"standby"}, origin_tli=1,
                          topology={"crash":{"confirmed_dead":True},
                                    "primary_machine_sha256":"test-a","winner_machine_sha256":"test-b"})
    floor, cut = 9, 2**24-3
    promo = {"origin_tli":1,"target_tli":2,"ancestor_end":cut,"replay_end":cut,"fork_lsn":cut}
    unsafe = promo | {"target_tli": 1}
    try:
        cold_condition(lab, floor, unsafe, tmp)
    except ValueError:
        assert json.loads((tmp/"wal-conditioning.json").read_text())["segments"] == []
    else:
        raise ValueError("Conditioning accepted an unfenced timeline")
    condition = cold_condition(lab, floor, promo, tmp)
    row, = condition["segments"]
    assert row["before"] == row["pages"] and row["after"] == 0
    assert row["advice_low"] == 0 and row["advice_high"] == len(content)
    controller = next(v[3:] for v in Path("/proc/self/cgroup").read_text().splitlines() if v.startswith("0::"))
    samples = []
    for mode in ("cold", "warm"):
        proc = subprocess.Popen([reader, wal, "1", str(floor), str(cut), str(2**24), "11"])
        while proc.poll() is None:
            samples.append(native_sample(os.getpid(), reader, Path("/sys/fs/cgroup") / controller.lstrip("/")))
            time.sleep(.02)
        assert proc.returncode == 0
        samples.append(native_sample(os.getpid(), reader, Path("/sys/fs/cgroup") / controller.lstrip("/")))
        scan = json.loads((tmp/f"wal-io-{proc.pid}.json").read_text())
        assert not scan["range_unavailable"] and scan["completed_scan"]
        assert not any(sample["unavailable"] for sample in samples)
        total = scan["proc_read_after"]-scan["proc_read_before"]
        all_bytes = window_read_bounds(scan, samples, scan["start_ns"])
        assert all_bytes["lower_B"] == all_bytes["upper_B"] == total
        if mode == "cold":
            assert scan["range_resident"] == 0 and total >= len(content)
            points = [row for s in samples for row in s["readers"] if row["pid"] == proc.pid]
            assert len(points) >= 4
            inner = window_read_bounds(scan, samples, points[1]["before_ns"], points[-2]["after_ns"])
            assert 0 < inner["lower_B"] <= inner["upper_B"] <= total
            print(f"PASS cold: {total} native charged bytes, {len(points)} process samples, inner window {inner}")
        else:
            assert scan["range_resident"] == scan["range_pages"] and total == 0
            print(f"PASS warm: {scan['range_pages']} resident pages and 0 native charged bytes")
    assert hashlib.sha256(file.read_bytes()).hexdigest() == expected_hash
    print("PASS unchanged contents, old-timeline guard, rollover, and partial-page accounting")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run this verifier with assertions enabled")
    with tempfile.TemporaryDirectory(dir=Path.home()) as tmp:
        run(Path(tmp))
