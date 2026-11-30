"""Disposable loopback Geode members and a persistent client for the pilot."""

from __future__ import annotations

from concurrent.futures import Future
import itertools
import json
from pathlib import Path
import subprocess
import threading
import time
from typing import Callable

Json = dict[str, object]
Results = dict[str, Json]


class GeodeCluster:
    """Run a locator, two redundant data stores, and a JSON-line client."""

    def __init__(
        self,
        geode_home: Path,
        run_dir: Path,
        *,
        java: str = "java",
        javac: str = "javac",
        timeout: float = 45.0,
    ):
        self.home = geode_home.resolve()
        self.run_dir = run_dir.resolve()
        self.java = java
        self.javac = javac
        self.timeout = timeout
        self._processes: list[subprocess.Popen[str]] = []
        self._members: dict[str, subprocess.Popen[str]] = {}
        self._client: subprocess.Popen[str] | None = None
        self._reader: threading.Thread | None = None
        self._pending: dict[int, Future[object]] = {}
        self._ids = itertools.count()
        self._wire_lock = threading.Lock()
        self._epoch_lock = threading.Lock()
        self._epoch = -1

    def __enter__(self) -> GeodeCluster:
        self.run_dir.mkdir(parents=True, exist_ok=True)
        classes = self.run_dir / "classes"
        classes.mkdir()
        self._properties = self.run_dir / "empty.properties"
        self._properties.touch(exist_ok=False)
        library_path = self.home / "lib" / "*"
        self._classpath = f"{classes}:{library_path}"
        source = Path(__file__).resolve().parent.parent / "geode" / "GeodePilot.java"
        try:
            with (self.run_dir / "javac.log").open("w") as log:
                subprocess.run(
                    [self.javac, "--release", "17", "-proc:none", "-cp", str(library_path),
                     "-d", str(classes), str(source)],
                    check=True,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    timeout=self.timeout,
                )
            _, locator = self._start("locator", "locator")
            ports = []
            for name in ("member-a", "member-b"):
                process, member = self._start(name, "member", name, str(locator["port"]))
                self._members[name] = process
                ports.append(str(member["port"]))
            self._client, _ = self._start("client", "client", *ports, rpc=True)
            self._reader = threading.Thread(target=self._read_responses, daemon=True)
            self._reader.start()
            return self
        except BaseException:
            self.close()
            raise

    def __exit__(self, *_exc_info: object) -> None:
        self.close()

    def _start(
        self, name: str, *arguments: str, rpc: bool = False
    ) -> tuple[subprocess.Popen[str], Json]:
        directory = self.run_dir / name
        directory.mkdir()
        log_path = directory / "process.log"
        with log_path.open("w") as log:
            process = subprocess.Popen(
                [self.java, "-Xms64m", "-Xmx512m", "-XX:ActiveProcessorCount=4",
                 "-Djava.net.preferIPv4Stack=true",
                 f"-DgemfirePropertyFile={self._properties}",
                 f"-DgemfireSecurityPropertyFile={self._properties}",
                 "-cp", self._classpath, "GeodePilot", *arguments],
                cwd=directory,
                stdin=subprocess.PIPE if rpc else subprocess.DEVNULL,
                stdout=subprocess.PIPE if rpc else log,
                stderr=log,
                text=True,
                encoding="utf-8",
                start_new_session=True,
            )
        self._processes.append(process)
        ready = directory / "ready.json"
        deadline = time.monotonic() + self.timeout
        while not ready.exists():
            if process.poll() is not None:
                raise RuntimeError(f"{name} exited with {process.returncode}. See {log_path}")
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{name} did not become ready. See {log_path}")
            time.sleep(0.05)
        return process, json.loads(ready.read_text())

    def _read_responses(self) -> None:
        assert self._client is not None and self._client.stdout is not None
        try:
            for line in self._client.stdout:
                response = json.loads(line)
                with self._wire_lock:
                    future = self._pending.pop(response["id"], None)
                if future is not None:
                    if "error" in response:
                        future.set_exception(RuntimeError(response["error"]))
                    else:
                        future.set_result(response["result"])
            issue = RuntimeError(f"Geode client closed. See {self.run_dir / 'client/process.log'}")
        except (ValueError, KeyError, OSError) as error:
            issue = RuntimeError(f"Invalid Geode client response: {error}")
        with self._wire_lock:
            pending = list(self._pending.values())
            self._pending.clear()
        for future in pending:
            future.set_exception(issue)

    def _request(self, operation: str, **data: object) -> object:
        future: Future[object] = Future()
        with self._wire_lock:
            if not self._client or not self._client.stdin or self._client.poll() is not None:
                raise RuntimeError("Geode client is not running")
            request_id = next(self._ids)
            request = json.dumps({"id": request_id, "op": operation, **data}, separators=(",", ":"))
            self._pending[request_id] = future
            try:
                self._client.stdin.write(request + "\n")
                self._client.stdin.flush()
            except BaseException:
                self._pending.pop(request_id, None)
                raise
        try:
            return future.result(timeout=self.timeout)
        finally:
            with self._wire_lock:
                self._pending.pop(request_id, None)

    def put(self, entries: dict[str, Json], *, expected_epoch: int | None = None) -> bool:
        """Put value and evidence together, fencing a fill tied to a recovery epoch."""
        request: Json = {"entries": entries}
        if expected_epoch is not None:
            request["epoch"] = expected_epoch
        response = self._request("put", **request)
        assert isinstance(response, dict)
        return bool(response["applied"])

    def install(self, proof: Json) -> None:
        """Publish an immutable proof under a strictly advancing recovery epoch."""
        with self._epoch_lock:
            response = self._request("install", proof=proof)
            assert isinstance(response, dict)
            if type(response.get("epoch")) is not int or response["epoch"] != proof["epoch"]:
                raise RuntimeError("Geode did not acknowledge the requested proof epoch")
            self._epoch = response["epoch"]

    def query(
        self,
        keys: list[str],
        epoch: int,
        mode: str = "certify",
        *,
        before_delivery: Callable[[], None] | None = None,
    ) -> Results:
        """Execute on the Geode owners and fence the result at delivery."""
        results = self._request("query", keys=keys, epoch=epoch, mode=mode)
        assert isinstance(results, dict)
        if before_delivery is not None:
            before_delivery()
        return self.fence_response(results, epoch)

    def fence_response(self, results: Results, expected_epoch: int) -> Results:
        with self._epoch_lock:
            if self._epoch == expected_epoch:
                return results
            return {
                key: {"epoch": self._epoch, "member": result.get("member"),
                      "reason": "stale-epoch", "certified": False, "value": None}
                for key, result in results.items()
            }

    def stop_member(self, name: str) -> None:
        """Stop one owned data store and leave its surviving copy available."""
        self._stop(self._members[name])

    @staticmethod
    def _stop(process: subprocess.Popen[str]) -> None:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=6)

    def close(self) -> None:
        if self._client is not None and self._client.stdin is not None:
            try:
                self._client.stdin.close()
            except OSError:
                pass
            try:
                self._client.wait(timeout=3)
            except subprocess.TimeoutExpired:
                pass
        for process in reversed(self._processes):
            self._stop(process)
        if self._reader is not None:
            self._reader.join(timeout=2)
        if self._client is not None and self._client.stdout is not None:
            self._client.stdout.close()
        self._processes.clear()
        self._members.clear()
