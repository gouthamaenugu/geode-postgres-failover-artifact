"""Serve the existing Geode Java protocol through one host-key-checked SSH session.

The receiver runs all four original JVMs on one Linux cache host. The driver
retains the existing ordered mutation stream, concurrent request IDs, and
delivery-time epoch fence. The receiver only intercepts a census request.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile
import threading
import time

from geode_lab import GeodeCluster
from recovery_resource import _CountedInput, _CountedOutput, _process, snapshot


def linux_identity():
    return sha256(Path("/etc/machine-id").read_text().strip().encode()).hexdigest()


def host_witness(cluster):
    roles = {p.pid: role for role, p in cluster._members.items()}
    roles[cluster._client.pid] = "gateway"
    rows = []
    for process in cluster._processes:
        if process.poll() is not None:
            raise RuntimeError("Cache JVM exited during the census")
        role = roles.get(process.pid, "locator")
        rows.append({"role":role, "component":"geode", "pid":process.pid, **_process(process.pid)})
    if {r["role"] for r in rows} != {"locator","gateway","member-a","member-b"} or len(rows) != 4:
        raise RuntimeError("The cache host must own the locator, gateway and both members")
    return {"machine_sha256":linux_identity(),"processes":rows}


class ForwardingCluster(GeodeCluster):
    """Return asynchronous Java replies unchanged while the main thread accepts work."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.output_lock = threading.Lock()

    def emit(self, line):
        with self.output_lock:
            sys.stdout.write(line)
            sys.stdout.flush()

    def _read_responses(self):
        try:
            for line in self._client.stdout:
                self.emit(line)
        except BrokenPipeError:
            pass


def serve(geode_home, runtime_root, java, javac, timeout):
    runtime_root.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(prefix="geode-",dir=runtime_root) as directory:
        with ForwardingCluster(geode_home, Path(directory), java=java, javac=javac,
                               timeout=timeout) as cluster:
            cluster.emit(json.dumps({"ready":host_witness(cluster)})+"\n")
            for line in sys.stdin:
                request = json.loads(line)
                if request["op"] == "remote-census":
                    cluster.emit(json.dumps({"id":request["id"],"result":host_witness(cluster)})+"\n")
                else:
                    cluster._client.stdin.write(line)
                    cluster._client.stdin.flush()


class RemoteGeodeCluster(GeodeCluster):
    """Driver-side GeodeCluster interface, including recorded foreground owner replies."""

    foreground = None

    def __init__(self, host, project, run_dir, *, ssh_config=None, java="java", javac="javac", timeout=90):
        super().__init__(Path("."),run_dir,timeout=timeout)
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.@-]*",host) or not Path(project).is_absolute():
            raise ValueError("Use an SSH alias and an absolute study checkout path on the cache host")
        self.command = ["ssh","-T","-o","BatchMode=yes","-o","StrictHostKeyChecking=yes",
                        "-o","ConnectTimeout=12","-o","ServerAliveInterval=10","-o","ServerAliveCountMax=3"]
        if ssh_config:
            self.command.extend(["-F",str(ssh_config)])
        command = ["python3","-u","src/third_host_geode.py","--serve",
                   "--java",java,"--javac",javac,"--timeout",str(timeout)]
        self.command.extend([host,f"cd {shlex.quote(str(project))} && exec {shlex.join(command)}"])
        self._ipc_bytes = {"tx_bytes":0,"rx_bytes":0}
        self.endpoint = None

    def __enter__(self):
        self.run_dir.mkdir(exist_ok=True,parents=True)
        try:
            with (self.run_dir/"cache-transport.log").open("w") as log:
                self._client = subprocess.Popen(self.command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                                                stderr=log,text=True,encoding="utf-8")
            # Startup can span compilation and four separate JVM readiness checks.
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(self._client.stdout.readline)
                try:
                    line = future.result(timeout=5*self.timeout+15)
                except TimeoutError:
                    self._client.kill()
                    raise
            if not line:
                raise RuntimeError(f"Cache host exited before readiness. See {self.run_dir/'cache-transport.log'}")
            self.endpoint = json.loads(line)["ready"]
            self._client.stdin = _CountedOutput(self._client.stdin,self._ipc_bytes)
            self._client.stdout = _CountedInput(self._client.stdout,self._ipc_bytes)
            self._reader = threading.Thread(target=self._read_responses,daemon=True)
            self._reader.start()
            if self.remote_census()["machine_sha256"] != self.endpoint["machine_sha256"]:
                raise RuntimeError("Inconsistent cache host at startup")
            (self.run_dir/"cache-host.json").write_text(json.dumps(self.endpoint,indent=2)+"\n")
            return self
        except BaseException:
            self.close()
            raise

    def close(self):
        if self._client is None:
            return
        if self._client.stdin:
            try:
                self._client.stdin.close()
            except OSError:
                pass
        try:
            self._client.wait(timeout=40)
        except subprocess.TimeoutExpired:
            self._stop(self._client)
        if self._reader:
            self._reader.join(timeout=2)
        self._client.stdout.close()
        self._client=None

    def query(self, keys, epoch, mode="certify", **options):
        result=super().query(keys,epoch,mode,**options)
        if self.foreground is not None:
            self.foreground.append({"keys":keys,"epoch":epoch,"mode":mode,"result":result})
        return result

    def remote_census(self):
        sample=self._request("remote-census")
        def identities(s):
            return sorted((p["role"],p["pid"],p["start_abstime"]) for p in s["processes"])
        if sample["machine_sha256"] != self.endpoint["machine_sha256"] or identities(sample) != identities(self.endpoint):
            raise RuntimeError("Cache host or member identity changed during service")
        return sample

    def verify_placement(self, topology):
        cache_id=self.endpoint["machine_sha256"]
        if len({cache_id,topology["winner_machine_sha256"],topology["primary_machine_sha256"]}) != 3:
            raise ValueError("Third-host service requires three distinct machine identities")
        return cache_id


def trial_snapshot(geode,lab,winner):
    if not isinstance(geode,RemoteGeodeCluster):
        return snapshot(geode,lab,winner)
    geode.verify_placement(lab.topology)
    # The SSH child belongs to the driver. Remote PIDs are never sampled locally.
    before=time.perf_counter_ns()
    local=snapshot(geode,lab,winner)
    remote=geode.remote_census()
    local["processes"].extend({**p,"machine_sha256":remote["machine_sha256"]} for p in remote["processes"])
    pid=geode._client.pid
    local["processes"].append({"component":"controller","role":"cache-ssh","pid":pid,**_process(pid)})
    after=time.perf_counter_ns()
    local.update(snapshot_ns=(before+after)//2,sampling_ns=after-before,
                 cache_machine_sha256=remote["machine_sha256"])
    return local


def split_counters(usage,worker_cpu,geode,topology):
    """Report measured live components separately from the winner's cgroup counters."""
    if not isinstance(geode,RemoteGeodeCluster):
        return {}
    groups=usage["groups"]
    total=usage["cpu_total_ns"]
    cache=groups["geode"]["cpu_ns"]
    return {"cache_machine_sha256":geode.verify_placement(topology),
            "winner_machine_sha256":topology["winner_machine_sha256"],
            "primary_machine_sha256":topology["primary_machine_sha256"],
            "cache_jvm_cpu_ns":cache,"winner_postgres_cpu_ns":groups["postgres"]["cpu_ns"],
            "winner_measured_cpu_ns":total+worker_cpu-cache
                    if None not in (total,worker_cpu,cache) else None,
            "remote_ssh_daemon_and_proxy_cpu_included":False}


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve",action="store_true",required=True)
    parser.add_argument("--java",default="java")
    parser.add_argument("--javac",default="javac")
    parser.add_argument("--timeout",type=float,default=90)
    args=parser.parse_args()
    serve(Path(".tools/apache-geode-2.0.3"),Path(".third-host-runtime"),args.java,args.javac,args.timeout)
