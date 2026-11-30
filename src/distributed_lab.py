"""One disposable remote primary and a local physically promoted winner."""
import hashlib
import ipaddress
import json
from pathlib import Path
import secrets
import shlex
import shutil
import subprocess
import tempfile

import psycopg

from pg_lab import PostgresLab, _wait, _write_tli, scalar
from study import write_json


class DistributedLab(PostgresLab):
    local_roles = ("standby",)

    def __init__(self, pg_bin, runtime_dir, *, primary, winner, alias, budget):
        super().__init__(pg_bin, runtime_dir)
        self.primary_ip, self.winner_ip = [str(ipaddress.IPv4Address(v)) for v in (primary, winner)]
        if self.primary_ip == self.winner_ip or not all(ipaddress.ip_address(v).is_private
                                                        for v in (primary, winner)):
            raise ValueError("Separate private IPv4 endpoints required")
        self.alias = alias
        self.budget = budget
        self.ports["primary"] = 15432
        self.secret = secrets.token_urlsafe(32)
        self.remote_root = None

    def remote(self, *command, stdin=None, check=True):
        proc = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
                               "-o", "ControlMaster=auto", "-o", "ControlPersist=30",
                               "-o", f"ControlPath={self.socket_dir}/socket", self.alias,
                               shlex.join(map(str, command))], input=stdin, capture_output=True,
                              text=True, timeout=90, check=False)
        if check and proc.returncode:
            raise RuntimeError(f"Remote {command[0]} failed with {proc.returncode}: {proc.stderr}")
        return proc.stdout.strip()

    def __enter__(self):
        self.runtime_dir.mkdir(parents=True, exist_ok=False)
        self.socket_dir = tempfile.mkdtemp(prefix="pg-study-ssh-")
        try:
            # mktemp ownership gates all writes and removal on the primary.
            self.remote_root = Path(self.remote("mktemp", "-d", "/tmp/geode-hybrid.XXXXXXXXXX"))
            if self.remote_root.parent != Path("/tmp") or not self.remote_root.name.startswith("geode-hybrid."):
                raise RuntimeError("Unexpected primary temporary directory")
            self.primary_dir = self.remote_root / "data"
            self.data_dirs["primary"] = self.primary_dir
            self.remote_bin = Path(self.remote("pwd")) / "study/.tools/pg18/bin"
            ident = lambda b: hashlib.sha256(b.encode()).hexdigest()
            self.topology = {
                "winner_machine_sha256": ident(Path("/etc/machine-id").read_text().strip()),
                "primary_machine_sha256": ident(self.remote("cat", "/etc/machine-id")),
                "primary_ip": self.primary_ip, "winner_ip": self.winner_ip,
                "primary_version": self.remote(self.remote_bin / "postgres", "--version"),
                "winner_version": subprocess.check_output([self.pg_bin / "postgres", "--version"], text=True).strip(),
            }
            if (self.topology["primary_machine_sha256"] == self.topology["winner_machine_sha256"]
                    or self.topology["primary_version"] != self.topology["winner_version"]):
                raise RuntimeError("Primary and standby identity or version check failed")
            self.remote(self.remote_bin / "initdb", "--no-locale", "--encoding=UTF8", "--username=study",
                        "--auth-host=scram-sha-256", "--auth-local=trust", "--pwfile=/dev/stdin",
                        "-D", self.primary_dir, stdin=self.secret + "\n")
            config = f"""
listen_addresses = '{self.primary_ip}'
port = {self.ports['primary']}
unix_socket_directories = ''
max_connections = 40
shared_buffers = '256MB'
autovacuum = off
checkpoint_timeout = '30min'
max_wal_size = '1GB'
wal_keep_size = '256MB'
summarize_wal = on
wal_summary_keep_time = 0
wal_level = replica
track_io_timing = on
io_method = sync
"""
            self.remote("tee", "-a", self.primary_dir / "postgresql.conf", stdin=config)
            self.remote("tee", "-a", self.primary_dir / "pg_hba.conf",
                        stdin=f"\nhost postgres study {self.winner_ip}/32 scram-sha-256\n"
                              f"host replication study {self.winner_ip}/32 scram-sha-256\n")
            self.started.add("primary")
            self.remote(self.remote_bin / "pg_ctl", "-D", self.primary_dir,
                        "-l", self.remote_root / "primary.log", "-w", "start")
            with self.connect("primary") as primary:
                self.origin_tli = _write_tli(primary)
                primary.execute("CREATE EXTENSION pageinspect")
                primary.execute("CREATE EXTENSION pg_walinspect")
            return self
        except BaseException:
            self.close()
            raise

    def connect(self, role, autocommit=True):
        return psycopg.connect(host=self.primary_ip if role == "primary" else "127.0.0.1",
                               port=self.ports[role], user="study", dbname="postgres",
                               password=self.secret, autocommit=autocommit, connect_timeout=5,
                               application_name="geode-distributed-study")

    def start_standby(self):
        password_file = self.runtime_dir / ".pgpass"
        password_file.touch(mode=0o600, exist_ok=False)
        password_file.write_text(f"{self.primary_ip}:{self.ports['primary']}:*:study:{self.secret}\n")
        conninfo = (f"host={self.primary_ip} port={self.ports['primary']} user=study "
                    f"passfile='{password_file}' application_name=study_winner")
        self._run("pg_basebackup", "-d", conninfo, "-D", str(self.standby_dir), "-R", "-X", "stream",
                  "-c", "fast", timeout_s=300)
        with (self.standby_dir / "postgresql.conf").open("a") as conf:
            conf.write(f"\nlisten_addresses = '127.0.0.1'\nport = {self.ports['standby']}\n"
                       "debug_io_direct = 'data'\n")
        self._start("standby")
        with self.connect("standby") as conn:
            self.topology["receiver"] = list(_wait(lambda: conn.execute("""
                SELECT status, sender_host, sender_port FROM pg_stat_wal_receiver WHERE status='streaming'
            """).fetchone(), "private streaming receiver", 30))
            if not scalar(conn, "SELECT pg_is_in_recovery()"):
                raise RuntimeError("Winner skipped physical recovery")

    def prepare_fault(self):
        with self.connect("primary") as source:
            self.topology["sender"] = list(source.execute("""
                SELECT state, sync_state, host(client_addr), current_setting('synchronous_standby_names')
                FROM pg_stat_replication WHERE application_name='study_winner'
            """).fetchone())
        if (self.topology["receiver"] != ["streaming", self.primary_ip, 15432]
                or self.topology["sender"] != ["streaming", "async", self.winner_ip, ""]):
            raise RuntimeError(f"Physical replication topology differs: {self.topology}")
        self.budget.enable()
        self.topology["limits_at_fault"] = self.budget.settings()

    def stop_primary(self):
        kill_script = """
import json, os, signal, sys, time
from pathlib import Path
data = Path(sys.argv[1])
pid = int((data / "postmaster.pid").read_text().splitlines()[0])
proc = Path("/proc") / str(pid)
args = (proc / "cmdline").read_bytes().split(b"\\0")
if os.fsencode(data) not in args or not args[0].endswith(b"/postgres"):
    raise RuntimeError("Postmaster identity differs")
os.kill(pid, signal.SIGKILL)
for i in range(100):
    try:
        if (proc / "stat").read_text().rsplit(")", 1)[1].split()[0] == "Z":
            break
    except FileNotFoundError:
        break
    time.sleep(.005)
else:
    raise RuntimeError("Old postmaster survived fault")
print(json.dumps({"pid":pid, "signal":"SIGKILL", "confirmed_dead":True}))
"""
        self.topology["resource_before_fault"] = self.budget.sample()
        self.topology["crash"] = json.loads(self.remote("python3", "-c", kill_script, self.primary_dir))
        self.started.remove("primary")
        write_json(self.runtime_dir.parent / "topology.json", self.topology)

    def close(self):
        self.budget.disable()
        try:
            self._stop("standby", "fast")
            if self.remote_root is not None:
                if "primary" in self.started:
                    self.remote(self.remote_bin / "pg_ctl", "-D", self.primary_dir, "-m", "immediate",
                                "-w", "stop", check=False)
                    self.started.discard("primary")
                log = self.remote("cat", self.remote_root / "primary.log", check=False)
                (self.runtime_dir / "primary.log").write_text(log + "\n")
                if self.remote_root.parent == Path("/tmp") and self.remote_root.name.startswith("geode-hybrid."):
                    self.remote("rm", "-rf", "--", self.remote_root)
        finally:
            (self.runtime_dir / ".pgpass").unlink(missing_ok=True)
            # Persistent control sockets expire automatically.
            shutil.rmtree(self.socket_dir, ignore_errors=True)
