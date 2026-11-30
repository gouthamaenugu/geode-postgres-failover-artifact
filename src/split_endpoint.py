"""Owned PostgreSQL fixtures over a bounded stdio protocol.

Run the endpoint over an authenticated command such as SSH. SQL uses
explicit loopback forwarding by default. An optional direct route requires
a private IPv4 address, an exact client address and a per-episode password.
"""

from __future__ import annotations

import argparse
import base64
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from hashlib import sha256
import io
import ipaddress
import json
import os
from pathlib import Path
import platform
import secrets
import select
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
from typing import Any

import psycopg
from psycopg import sql

from pg_lab import PostgresLab
from pressure_load import CompanionLoad, PressureSpec, read_backend_cpu_ns, write_pressure_csv
from scale_wal import DEFAULT_WAL_SEGMENT_SIZE, build_reader, read_promoted_tail
from study import PG_BIN


_PRIVATE = tuple(ipaddress.IPv4Network(value) for value in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))
_ROLES = ("primary", "standby")
_DIRECT_PORTS = {"primary": 15432, "standby": 15433}
_MAX_RESPONSE_BYTES = 64 * 1024 * 1024


class EndpointError(RuntimeError):
    """Failed operation in the source process or its transport."""


def private_ipv4(value: str) -> str:
    address = ipaddress.IPv4Address(value)
    if not any(address in network for network in _PRIVATE):
        raise ValueError("Direct SQL requires a private IPv4 address")
    return str(address)


class _PrivateLab(PostgresLab):
    def __init__(self, pg_bin: Path, runtime_dir: Path, listen: str, client: str, password: str):
        super().__init__(pg_bin, runtime_dir)
        self.ports = dict(_DIRECT_PORTS)
        self.listen = listen
        self.client = client
        self.password = password

    def _configure_primary(self) -> None:
        super()._configure_primary()
        with (self.primary_dir / "postgresql.conf").open("a") as config:
            config.write(f"\nlisten_addresses = '127.0.0.1,{self.listen}'\n")
        with (self.primary_dir / "pg_hba.conf").open("a") as config:
            config.write(f"\nhost postgres study {self.client}/32 scram-sha-256\n")

    def _check_port(self, role: str) -> None:
        port = self.ports[role]
        for address in ("127.0.0.1", self.listen):
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                    probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    probe.bind((address, port))
                    probe.listen()
            except OSError as error:
                raise EndpointError(f"Private SQL {role} cannot bind {address}:{port}: {error}") from error

    def _start(self, role: str) -> None:
        self._check_port(role)
        super()._start(role)
        port = self.ports[role]
        log = (self.runtime_dir / f"{role}.log").read_text()
        if f'listening on IPv4 address "{self.listen}", port {port}' not in log:
            raise EndpointError(f"Owned {role} did not bind its private study listener")

    def __enter__(self) -> PostgresLab:
        for role in _ROLES:
            self._check_port(role)
        super().__enter__()
        try:
            with self.connect("primary") as conn:
                conn.execute("SET password_encryption = 'scram-sha-256'")
                conn.execute(sql.SQL("ALTER ROLE study PASSWORD {}").format(sql.Literal(self.password)))
        except BaseException:
            self.close()
            raise
        return self


def _wal_paths(lab: PostgresLab, capture: dict[str, Any]) -> list[Path]:
    if not capture or not capture["records"]:
        return []
    start = capture["predecessor"]["start"]
    stop = capture["end"]
    seg_size = DEFAULT_WAL_SEGMENT_SIZE
    per_log = (1 << 32) // seg_size
    paths = []
    for segment in range(start // seg_size, (stop - 1) // seg_size + 1):
        log, seg = divmod(segment, per_log)
        name = f"{capture['timeline']:08X}{log:08X}{seg:08X}"
        path = lab.standby_dir / "pg_wal" / name
        if path.stat().st_size != seg_size:
            raise EndpointError(f"Unexpected WAL segment size for {name}")
        paths.append(path)
    return paths


class _Source:
    def __init__(self, root: Path, pg_bin: Path, listen: str | None, client: str | None):
        self.root = root
        self.pg_bin = pg_bin
        self.listen = listen
        self.client = client
        self.container: Path | None = None
        self.lab: PostgresLab | None = None
        self.companion: CompanionLoad | None = None
        self.promotion: dict | None = None
        self.capture: dict | None = None
        self.reader: Path | None = None
        self.archive_digest: str | None = None

    def open(self) -> dict:
        if self.lab is not None:
            raise ValueError("One fixture per endpoint")
        self.reader = build_reader(self.pg_bin)
        self.root.mkdir(parents=True, exist_ok=True)
        self.container = Path(tempfile.mkdtemp(prefix="split-pg-", dir=self.root))
        runtime = self.container / "runtime"
        password = None
        if self.listen:
            password = secrets.token_urlsafe(32)
            self.lab = _PrivateLab(self.pg_bin, runtime, self.listen, self.client, password)
        else:
            self.lab = PostgresLab(self.pg_bin, runtime)
        self.lab.__enter__()
        return {
            "origin_tli": self.lab.origin_tli,
            "ports": self.lab.ports,
            "direct_address": self.listen,
            "password": password,
            "source": {
                "hostname": platform.node(),
                "platform": platform.platform(),
                "cpus": os.cpu_count(),
                "cpu_affinity": sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
                "reader_sha256": sha256(self.reader.read_bytes()).hexdigest(),
            },
        }

    def stop(self) -> None:
        try:
            if self.companion is not None:
                self.companion.cancel()
        finally:
            if self.lab is not None:
                self.lab.close()

    def archive(self, sample_wal: bool) -> dict:
        if self.lab.started:
            raise ValueError("Stop the fixture before exporting native evidence")
        runtime = self.lab.runtime_dir
        paths = list(runtime.glob("*.log"))
        paths.extend(runtime.glob("companion.csv"))
        wal = self.lab.standby_dir / "pg_wal"
        paths.extend(wal.glob("*.history"))
        paths.extend((wal / "summaries").glob("*.summary"))
        if sample_wal:
            failure = None
            sampled = []
            try:
                sampled = _wal_paths(self.lab, self.capture)
                if not sampled:
                    failure = "No complete surviving WAL tail was captured"
            except (OSError, EndpointError) as error:
                failure = f"{type(error).__name__}: {error}"
            paths.extend(sampled)
            sample_record = runtime / "native-sample.json"
            sample_record.write_text(json.dumps({
                "complete": not failure,
                "files": [str(path.relative_to(runtime)) for path in sampled],
                "failure": failure,
            }) + "\n")
            paths.append(sample_record)
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w:gz", compresslevel=6) as archive:
            for path in sorted(set(paths)):
                if not path.is_file() or path.resolve() != path:
                    raise ValueError(f"Not an owned regular file: {path}")
                archive.add(path, arcname=path.relative_to(runtime), recursive=False)
        content = stream.getvalue()
        self.archive_digest = sha256(content).hexdigest()
        return {"sha256": self.archive_digest, "tar_gz": base64.b64encode(content).decode("ascii")}

    def request(self, operation: str, args: dict) -> Any:
        if operation == "open" and not args:
            return self.open()
        if self.lab is None:
            raise ValueError("Open an owned fixture before making source requests")
        if operation == "start_standby" and not args:
            self.lab.start_standby()
        elif operation == "wait_replay" and set(args) == {"lsn", "replay_timeout_s"}:
            return self.lab.wait_replay(args["lsn"], args["replay_timeout_s"])
        elif operation == "stop_primary" and not args:
            self.lab.stop_primary()
        elif operation == "promote" and not args:
            self.promotion = self.lab.promote()
            return self.promotion
        elif operation == "read_tail" and set(args) == {"timeline", "start", "end", "system_identifier"}:
            if not self.promotion or (args["timeline"], args["end"]) != (
                self.promotion["origin_tli"], self.promotion["ancestor_end"]
            ):
                raise ValueError("The tail must end at the actual promoted ancestor cut")
            self.capture = read_promoted_tail(self.reader, self.lab.standby_dir, **args)
            return self.capture
        elif operation == "source_cpu" and set(args) == {"pid"}:
            return self.source_cpu(args["pid"])
        elif operation == "prepare_companion" and set(args) == {"spec"} and self.companion is None:
            self.companion = CompanionLoad(lambda: self.lab.connect("standby"), PressureSpec(**args["spec"]))
            self.companion.prepare()
        elif operation == "start_companion" and not args and self.promotion:
            started = time.perf_counter()
            self.companion.release(started)
            return {"source_monotonic_s": started}
        elif operation == "finish_companion" and not args:
            observations, metrics = self.companion.finish()
            write_pressure_csv(self.lab.runtime_dir / "companion.csv", observations)
            return metrics
        elif operation == "stop" and not args:
            self.stop()
        elif operation == "archive" and set(args) == {"sample_wal"}:
            return self.archive(args["sample_wal"] is True)
        elif operation == "purge" and set(args) == {"archive_sha256"}:
            if self.lab.started or not self.archive_digest or args["archive_sha256"] != self.archive_digest:
                raise ValueError("Verify the exported archive before purging owned scratch")
            shutil.rmtree(self.container)
            self.container = None
        else:
            raise ValueError(f"Unknown operation, state or arguments: {operation}")

    def source_cpu(self, pid: int) -> tuple[int, int] | None:
        if type(pid) is not int or pid <= 0:
            raise ValueError("Expected a positive source backend PID")
        try:
            pidfile = self.lab.standby_dir / "postmaster.pid"
            postmaster = int(pidfile.read_text().splitlines()[0])
            if sys.platform.startswith("linux"):
                stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
                parent = int(stat[1])
            else:
                result = subprocess.run(
                    ["ps", "-p", str(pid), "-o", "ppid="],
                    capture_output=True, text=True, timeout=2, check=True,
                )
                parent = int(result.stdout.strip())
            if parent == postmaster:
                return read_backend_cpu_ns(pid)
        except (OSError, subprocess.SubprocessError, ValueError, IndexError):
            pass
        return None


def _serve(options: argparse.Namespace) -> None:
    listen = private_ipv4(options.listen_private) if options.listen_private else None
    client = private_ipv4(options.allow_client) if options.allow_client else None
    if bool(listen) != bool(client):
        raise ValueError("Set both --listen-private and --allow-client for direct SQL")
    source = _Source(options.runtime_root.resolve(), options.pg_bin.resolve(), listen, client)

    def interrupt(signum, _frame):
        raise SystemExit(128 + signum)

    for signum in (signal.SIGHUP, signal.SIGTERM):
        signal.signal(signum, interrupt)
    try:
        for line in sys.stdin:
            request_id = None
            try:
                request = json.loads(line)
                request_id = request["id"]
                value = source.request(request["op"], request["args"])
                response = {"id": request_id, "value": value}
            except Exception as error:
                response = {"id": request_id, "error": f"{type(error).__name__}: {error}"}
            print(json.dumps(response, separators=(",", ":")), flush=True)
    finally:
        for signum in (signal.SIGHUP, signal.SIGTERM):
            signal.signal(signum, signal.SIG_IGN)
        source.stop()
        if source.container is not None:
            print(f"Source evidence remains at {source.container}", file=sys.stderr)


Forward = Callable[[dict[str, int]], AbstractContextManager[dict[str, int]]]


class SplitPostgresLab:
    """Controller-side impersonation of one disposable PostgresLab fixture."""

    def __init__(
        self,
        command: Sequence[str],
        runtime_dir: Path,
        *,
        forward: Forward | None = None,
        allow_direct: bool = False,
        sample_wal: bool = False,
    ):
        self.command = list(command)
        self.runtime_dir = runtime_dir.resolve()
        self.forward = forward
        self.allow_direct = allow_direct
        self.sample_wal = sample_wal
        self.started: set[str] = set()
        self.origin_tli: int | None = None
        self.source: dict = {}
        self.transport = "source-loopback"
        self._id = 0
        self._process: subprocess.Popen[bytes] | None = None
        self._responses = bytearray()
        self._mapping = None
        self._mapped = False
        self._opened = False
        self._address = "127.0.0.1"
        self._password = None
        self._remote_ports: dict[str, int] = {}
        self._sql_ports: dict[str, int] = {}

    def _call(self, operation: str, *, timeout_s: float = 120, **args) -> Any:
        assert self._process and self._process.stdin and self._process.stdout
        self._id += 1
        message = {"id": self._id, "op": operation, "args": args}
        self._process.stdin.write((json.dumps(message, separators=(",", ":")) + "\n").encode())
        self._process.stdin.flush()
        try:
            result = json.loads(self._receive(operation, timeout_s))
        except json.JSONDecodeError as error:
            raise EndpointError(f"Invalid source response for {operation}") from error
        if result.get("id") != self._id:
            raise EndpointError(f"Unmatched source response for {operation}")
        if "error" in result:
            raise EndpointError(result["error"])
        return result["value"]

    def _receive(self, operation: str, timeout_s: float) -> bytes:
        deadline = time.monotonic() + timeout_s
        fd = self._process.stdout.fileno()
        while True:
            separator = self._responses.find(b"\n")
            if separator >= 0:
                line = bytes(self._responses[:separator])
                del self._responses[:separator + 1]
                return line
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:
                raise TimeoutError(f"Timed out waiting for source operation {operation}")
            chunk = os.read(fd, 65536)
            if not chunk:
                raise EndpointError(f"Source exited during {operation}; inspect endpoint.log")
            self._responses.extend(chunk)
            if len(self._responses) > _MAX_RESPONSE_BYTES:
                raise EndpointError(f"Source response exceeded bound during {operation}")

    def __enter__(self) -> SplitPostgresLab:
        self.runtime_dir.mkdir(parents=True, exist_ok=False)
        with (self.runtime_dir / "endpoint.log").open("w") as log:
            self._process = subprocess.Popen(
                self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log,
            )
        try:
            hello = self._call("open")
            self._opened = True
            self.origin_tli = hello["origin_tli"]
            self.source = hello["source"]
            self._remote_ports = hello["ports"]
            if hello["direct_address"]:
                if not self.allow_direct or self.forward:
                    raise ValueError("Direct private SQL requires explicit consent and no tunnel")
                self._address = private_ipv4(hello["direct_address"])
                if not hello["password"]:
                    raise EndpointError("Direct private SQL lacked a SCRAM credential")
                self._password = hello["password"]
                self.transport = "private-tcp"
                self._sql_ports = self._remote_ports
            elif self.forward:
                self._mapping = self.forward(self._remote_ports)
                self._sql_ports = self._mapping.__enter__()
                self._mapped = True
                self.transport = "ssh-loopback"
            else:
                self._sql_ports = self._remote_ports
            self.started.add("primary")
            return self
        except BaseException as error:
            self.__exit__(type(error), error, error.__traceback__)
            raise

    def connect(self, role: str, autocommit: bool = True) -> psycopg.Connection:
        if role not in self.started:
            raise RuntimeError(f"The disposable source {role} is not started")
        return psycopg.connect(
            host=self._address, port=self._sql_ports[role], user="study", dbname="postgres",
            password=self._password, hostaddr=self._address, autocommit=autocommit, connect_timeout=3,
            application_name="geode-recovery-split",
        )

    def start_standby(self) -> None:
        self._call("start_standby")
        self.started.add("standby")

    def wait_replay(self, lsn: int | str, timeout_s: float = 30) -> int:
        # The wrapper timeout is passed separately from the source polling deadline.
        return self._call("wait_replay", lsn=lsn, replay_timeout_s=timeout_s)

    def stop_primary(self) -> None:
        self._call("stop_primary")
        self.started.discard("primary")

    def promote(self) -> dict:
        return self._call("promote")

    def read_tail(self, timeline: int, start: int, end: int, system_identifier: int = 0) -> dict:
        return self._call("read_tail", timeline=timeline, start=start, end=end,
                          system_identifier=system_identifier)

    def source_cpu(self, pid: int) -> tuple[int, int] | None:
        data = self._call("source_cpu", pid=pid)
        return tuple(data) if data is not None else None

    def prepare_companion(self, pressure: PressureSpec) -> None:
        from dataclasses import asdict

        self._call("prepare_companion", spec=asdict(pressure))

    def start_companion(self) -> dict:
        return self._call("start_companion")

    def finish_companion(self) -> dict:
        return self._call("finish_companion")

    def _archive(self) -> str:
        data = self._call("archive", sample_wal=self.sample_wal)
        content = base64.b64decode(data["tar_gz"], validate=True)
        digest = sha256(content).hexdigest()
        if digest != data["sha256"]:
            raise EndpointError("Native evidence archive did not match the source digest")
        archive_path = self.runtime_dir / "native-evidence.tar.gz"
        archive_path.write_bytes(content)
        with tarfile.open(fileobj=io.BytesIO(content), mode="r:gz") as archive:
            for member in archive:
                target = self.runtime_dir / member.name
                if not member.isfile() or not target.resolve().is_relative_to(self.runtime_dir):
                    raise EndpointError(f"Unsafe native archive entry {member.name}")
                with archive.extractfile(member) as source:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    with target.open("xb") as output:
                        shutil.copyfileobj(source, output)
        return digest

    def close(self) -> None:
        self.__exit__(None, None, None)

    def __exit__(self, exc_type, exc, trace) -> None:
        errors = []
        if self._opened:
            try:
                self._call("stop")
                digest = self._archive()
                self._call("purge", archive_sha256=digest)
            except Exception as error:
                errors.append(error)
            self._opened = False
            self.started.clear()
        if self._mapped:
            try:
                self._mapping.__exit__(exc_type, exc, trace)
            except Exception as error:
                errors.append(error)
            self._mapped = False
        if self._process:
            try:
                self._process.communicate(timeout=20)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.communicate()
                errors.append(EndpointError("Source endpoint did not terminate; inspect endpoint.log"))
            self._process = None
        if errors:
            if exc is None:
                raise ExceptionGroup("Source cleanup failed", errors)
            for error in errors:
                exc.add_note(f"Source cleanup also failed: {error}")


def ssh_forward(target: str, ssh_options: Sequence[str] = ()) -> Forward:
    """Create the loopback-only SQL tunnel for each disposable remote pair."""
    from contextlib import contextmanager

    from pg_lab import _ports

    @contextmanager
    def mapping(remote: dict[str, int]):
        local = _ports()
        forwarding = [
            part for role in _ROLES for part in (
                "-L", f"127.0.0.1:{local[role]}:127.0.0.1:{remote[role]}",
            )
        ]
        process = subprocess.Popen(
            ["ssh", "-NT", "-S", "none", "-o", "ControlMaster=no", "-o", "ControlPersist=no",
             "-o", "BatchMode=yes", "-o", "ExitOnForwardFailure=yes", *ssh_options, *forwarding, target],
            stdin=subprocess.DEVNULL,
        )
        try:
            deadline = time.monotonic() + 10
            while True:
                if process.poll() is not None:
                    raise EndpointError(f"SSH tunnel exited with status {process.returncode}")
                try:
                    with socket.create_connection(("127.0.0.1", local["primary"]), timeout=0.15):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("No loopback SQL tunnel became ready")
                    time.sleep(0.05)
            yield local
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    return mapping


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    serve = subparsers.add_parser("serve", help="Serve one owned fixture over stdin/stdout")
    serve.add_argument("--runtime-root", required=True, type=Path)
    serve.add_argument("--pg-bin", type=Path, default=PG_BIN)
    serve.add_argument("--listen-private")
    serve.add_argument("--allow-client")
    options = parser.parse_args()
    _serve(options)


if __name__ == "__main__":
    main()
