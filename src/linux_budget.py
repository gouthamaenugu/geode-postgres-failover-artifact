"""Calibrate a real read-bandwidth cap inside a scoped Linux systemd service."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time


MIB = 1024**2
CPU_LIMIT = "200000 100000"


def controller_path(pid="self"):
    entries = Path(f"/proc/{pid}/cgroup").read_text().splitlines()
    return Path("/sys/fs/cgroup") / next(v[3:].lstrip("/") for v in entries if v.startswith("0::"))


def read_map(path):
    return dict(line.split(None, 1) for line in path.read_text().splitlines())


class Budget:
    def __init__(self, run):
        self.group = controller_path()
        if not self.group.name.startswith("geode-distributed-") or not self.group.name.endswith(".service"):
            raise RuntimeError(f"Start the runner with scripts/run_distributed.sh (got {self.group})")
        if (self.group / "cpu.max").read_text().strip() != CPU_LIMIT:
            raise RuntimeError("Expected a two-CPU service budget")
        mount = os.stat(run).st_dev
        block = Path(f"/sys/dev/block/{os.major(mount)}:{os.minor(mount)}").resolve(strict=True)
        if (block / "partition").exists():
            block = block.parent
        self.device = (block / "dev").read_text().strip()
        self.name = block.name
        self.rate = None
        self.enabled = False

    def _set(self, value):
        cmd = ["sudo", "-n", "tee", self.group / "io.max"]
        subprocess.run(cmd, input=f"{self.device} rbps={value}\n", text=True,
                       capture_output=True, check=True)
        if f"rbps={value}" not in self.settings()["io_max"].split():
            # Kernels may omit fully unrestricted devices.
            if value != "max" or self.settings()["io_max"]:
                raise RuntimeError(f"Kernel did not apply requested rbps={value}")

    def enable(self):
        if self.rate is None:
            raise RuntimeError("Storage calibration missing")
        self._set(self.rate)
        self.enabled = True

    def disable(self):
        if self.enabled:
            self._set("max")
            self.enabled = False

    def settings(self):
        limits = read_map(self.group / "io.max")
        return {"group": str(self.group), "device": self.device, "name": self.name,
                "io_max": limits.get(self.device, ""), "cpu_max": (self.group / "cpu.max").read_text().strip()}

    def sample(self):
        t0 = time.perf_counter()
        io = read_map(self.group / "io.stat").get(self.device, "")
        numbers = {key: int(value) for key, value in (term.split("=") for term in io.split())}
        cpu = {key: int(value) for key, value in read_map(self.group / "cpu.stat").items()}
        stall = read_map(self.group / "io.pressure")["some"].split()[-1]
        return {"time_s": (t0 + time.perf_counter()) / 2, "cpu": cpu, "io": numbers,
                "io_some_stall_us": int(stall.split("=")[1])}

    def calibrate(self, run):
        with tempfile.TemporaryDirectory(dir=run) as folder:
            file = Path(folder) / "benchmark"
            common = ["/usr/bin/fio", f"--filename={file}", "--direct=1", "--size=128m",
                      "--ioengine=libaio", "--output-format=json", "--group_reporting=1"]
            subprocess.run([*common, "--name=prepare", "--rw=write", "--bs=1m", "--iodepth=8",
                            "--end_fsync=1"], stdout=subprocess.DEVNULL, check=True)

            def fio(label):
                cmd = [*common, "--name=read-cap", "--rw=randread", "--bs=8k", "--iodepth=32",
                       "--randseed=20261130", "--time_based", "--ramp_time=1", "--runtime=6"]
                start = self.sample()
                completed = subprocess.run(cmd, capture_output=True, text=True, check=True)
                end = self.sample()
                raw = json.loads(completed.stdout)
                (run / f"fio-{label}.json").write_text(json.dumps(raw, indent=2) + "\n")
                job = raw["jobs"][0]
                if job["error"] or job["read"]["io_bytes"] < MIB:
                    raise RuntimeError("Random-read calibration did not complete")
                return {"before": start, "after": end, "settings": self.settings(),
                        "achieved_Bps": job["read"]["bw_bytes"]}

            baseline = fio("uncapped")
            self.rate = max(MIB, min(4*MIB, int(0.15*baseline["achieved_Bps"] / (MIB/4)) * (MIB//4)))
            try:
                self.enable()
                capped = fio("capped")
            finally:
                self.disable()
        bounds = (baseline["achieved_Bps"] >= 2*self.rate
                  and .80*self.rate <= capped["achieved_Bps"] <= 1.20*self.rate
                  and capped["after"]["io"].get("rbytes", 0) > capped["before"]["io"].get("rbytes", 0))
        return {"cap_Bps": self.rate, "uncapped": baseline, "capped": capped, "valid": bounds}
