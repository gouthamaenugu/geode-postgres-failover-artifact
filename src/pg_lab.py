"""Disposable PostgreSQL primary/standby fixtures and evidence readers."""

from __future__ import annotations

import argparse
import json
import shlex
import socket
import subprocess
import time
from collections.abc import Callable, Iterable, Sequence
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql


def lsn_int(value: int | str) -> int:
    if isinstance(value, int):
        return value
    high, low = value.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def lsn_text(value: str | int) -> str:
    number = lsn_int(value)
    return f"{number >> 32:X}/{number & 0xFFFFFFFF:X}"


def scalar(conn: psycopg.Connection, query: str, params: Sequence[Any] = ()) -> Any:
    row = conn.execute(query, params).fetchone()
    if row is None:
        raise RuntimeError(f"No row for scalar query: {query}")
    return row[0]


def _ports() -> dict[str, int]:
    with ExitStack() as stack:
        chosen = {}
        for role in ("primary", "standby"):
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            chosen[role] = sock.getsockname()[1]
        return chosen


def _wait(
    check: Callable[[], Any],
    description: str,
    timeout_s: float,
) -> Any:
    deadline = time.monotonic() + timeout_s
    while True:
        result = check()
        if result:
            return result
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for {description}")
        time.sleep(0.02)


class PostgresLab:
    """One fresh physical replica pair. The caller owns the runtime directory."""

    def __init__(
        self,
        pg_bin: Path | str,
        runtime_dir: Path | str,
        *,
        wal_level: str = "replica",
    ):
        if wal_level not in {"replica", "logical"}:
            raise ValueError("wal_level must be replica or logical")
        self.pg_bin = Path(pg_bin).resolve()
        self.runtime_dir = Path(runtime_dir).resolve()
        self.primary_dir = self.runtime_dir / "primary"
        self.standby_dir = self.runtime_dir / "standby"
        self.data_dirs = {"primary": self.primary_dir, "standby": self.standby_dir}
        self.ports = _ports()
        self.wal_level = wal_level
        self.started: set[str] = set()
        self.origin_tli: int | None = None

    def __enter__(self) -> PostgresLab:
        self.runtime_dir.mkdir(parents=True, exist_ok=False)
        try:
            self._run(
                "initdb",
                "--no-locale",
                "--encoding=UTF8",
                "--username=study",
                "--auth=trust",
                "-D",
                str(self.primary_dir),
            )
            self._configure_primary()
            self._start("primary")
            with self.connect("primary") as conn:
                self.origin_tli = _write_tli(conn)
                conn.execute("CREATE EXTENSION pageinspect")
                conn.execute("CREATE EXTENSION pg_walinspect")
            return self
        except BaseException:
            self.close()
            raise

    def __exit__(self, exc_type, exc, trace) -> None:
        try:
            self.close()
        except Exception as cleanup_error:
            if exc is None:
                raise
            exc.add_note(f"PostgreSQL fixture cleanup also failed: {cleanup_error}")

    def _run(
        self,
        utility: str,
        *args: str,
        timeout_s: float = 90,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        command = [str(self.pg_bin / utility), *args]
        completed = subprocess.run(
            command,
            check=False,
            timeout=timeout_s,
            text=True,
            capture_output=True,
        )
        with (self.runtime_dir / "commands.log").open("a") as log:
            log.write(f"{completed.returncode} {shlex.join(command)}\n")
            log.write(completed.stdout)
            log.write(completed.stderr)
        if check and completed.returncode != 0:
            raise subprocess.CalledProcessError(
                completed.returncode,
                command,
                completed.stdout,
                completed.stderr,
            )
        return completed

    def _configure_primary(self) -> None:
        with (self.primary_dir / "postgresql.conf").open("a") as config:
            config.write(
                "\n# Disposable recovery experiment\n"
                "listen_addresses = '127.0.0.1'\n"
                f"port = {self.ports['primary']}\n"
                "unix_socket_directories = ''\n"
                "max_connections = 40\n"
                "shared_buffers = '96MB'\n"
                "autovacuum = off\n"
                "checkpoint_timeout = '30min'\n"
                "max_wal_size = '1GB'\n"
                "wal_keep_size = '96MB'\n"
                "summarize_wal = on\n"
                "wal_summary_keep_time = 0\n"
                f"wal_level = {self.wal_level}\n"
            )

    def _start(self, role: str) -> None:
        data_dir = self.data_dirs[role]
        self.started.add(role)
        self._run(
            "pg_ctl",
            "-D",
            str(data_dir),
            "-l",
            str(self.runtime_dir / f"{role}.log"),
            "-w",
            "-t",
            "30",
            "start",
        )

    def _stop(self, role: str, mode: str) -> None:
        if role not in self.started:
            return
        data_dir = self.data_dirs[role]
        status = self._run("pg_ctl", "-D", str(data_dir), "status", check=False)
        if status.returncode == 0:
            self._run(
                "pg_ctl",
                "-D",
                str(data_dir),
                "-w",
                "-t",
                "30",
                "-m",
                mode,
                "stop",
            )
        elif status.returncode != 3:
            raise RuntimeError(f"Could not confirm {role} state: {status.stderr}")
        self.started.remove(role)

    def close(self) -> None:
        errors = []
        for role in ("standby", "primary"):
            try:
                self._stop(role, "fast")
            except Exception as error:
                errors.append(error)
        if errors:
            raise ExceptionGroup("PostgreSQL fixture instances could not all be stopped", errors)

    def connect(self, role: str, autocommit: bool = True) -> psycopg.Connection:
        if role not in self.started:
            raise RuntimeError(f"The disposable {role} is not started")
        return psycopg.connect(
            host="127.0.0.1",
            port=self.ports[role],
            user="study",
            dbname="postgres",
            autocommit=autocommit,
            connect_timeout=3,
            application_name="geode-recovery-study",
        )

    def start_standby(self) -> None:
        self._run(
            "pg_basebackup",
            "-h",
            "127.0.0.1",
            "-p",
            str(self.ports["primary"]),
            "-U",
            "study",
            "-D",
            str(self.standby_dir),
            "-R",
            "-X",
            "stream",
            "-c",
            "fast",
        )
        with (self.standby_dir / "postgresql.conf").open("a") as config:
            config.write(f"\n# Physical receiver\nport = {self.ports['standby']}\n")
        self._start("standby")
        with self.connect("standby") as standby:
            if not scalar(standby, "SELECT pg_is_in_recovery()"):
                raise RuntimeError("Replica started without entering recovery")
            _wait(
                lambda: scalar(
                    standby,
                    "SELECT EXISTS (SELECT FROM pg_stat_wal_receiver WHERE status = 'streaming')",
                ),
                "replica streaming",
                30,
            )

    def wait_replay(self, lsn: int | str, timeout_s: float = 30) -> int:
        expected = lsn_int(lsn)
        with self.connect("standby") as conn:
            def replay() -> int | None:
                position = scalar(conn, "SELECT pg_last_wal_replay_lsn()")
                return lsn_int(position) if position and lsn_int(position) >= expected else None

            return _wait(replay, f"standby replay through {lsn_text(lsn)}", timeout_s)

    def pause_replay(self) -> int:
        with self.connect("standby") as conn:
            conn.execute("SELECT pg_wal_replay_pause()")
            _wait(
                lambda: scalar(conn, "SELECT pg_get_wal_replay_pause_state()") == "paused",
                "completed replay pause",
                30,
            )
            return lsn_int(scalar(conn, "SELECT pg_last_wal_replay_lsn()"))

    def resume_replay(self) -> None:
        with self.connect("standby") as conn:
            conn.execute("SELECT pg_wal_replay_resume()")

    def isolate_standby(self) -> int:
        """Disable streaming, confirm its termination, then drain received WAL."""
        with self.connect("standby") as standby:
            standby.execute("ALTER SYSTEM SET primary_conninfo TO ''")
            standby.execute("SELECT pg_reload_conf()")
            _wait(
                lambda: scalar(
                    standby, "SELECT current_setting('primary_conninfo') = ''"
                )
                and not scalar(standby, "SELECT EXISTS (SELECT FROM pg_stat_wal_receiver)"),
                "disabled replication receiver",
                30,
            )
            received = scalar(standby, "SELECT pg_last_wal_receive_lsn()")
        with self.connect("primary") as primary:
            _wait(
                lambda: not scalar(primary, "SELECT EXISTS (SELECT FROM pg_stat_replication)"),
                "closed original replication sender",
                30,
            )
        if received is None:
            raise RuntimeError("Replica did not receive streaming WAL")
        return self.wait_replay(received)

    def stop_primary(self) -> None:
        """Fail the disposable writer before promoting its replica."""
        self._stop("primary", "immediate")

    def promote(self) -> dict[str, Any]:
        if "primary" in self.started:
            raise RuntimeError("Stop the original primary to fence its generation before promotion")
        self._run(
            "pg_ctl",
            "-D",
            str(self.standby_dir),
            "-w",
            "-t",
            "30",
            "promote",
        )
        with self.connect("standby") as conn:
            if scalar(conn, "SELECT pg_is_in_recovery()"):
                raise RuntimeError("Promotion did not finish")
            replay_end = lsn_int(scalar(conn, "SELECT pg_last_wal_replay_lsn()"))
            target_tli = _write_tli(conn)
        history_path = self.standby_dir / "pg_wal" / f"{target_tli:08X}.history"
        history = history_path.read_text()
        parents = [line.split(None, 2) for line in history.splitlines()
                   if line.strip() and not line.lstrip().startswith("#")]
        if not parents or int(parents[-1][0]) != self.origin_tli:
            raise RuntimeError(f"Unexpected promotion parent: {history}")
        fork_lsn = lsn_int(parents[-1][1])
        return {
            "origin_tli": self.origin_tli,
            "target_tli": target_tli,
            "fork_lsn": fork_lsn,
            "replay_end": replay_end,
            "ancestor_end": min(fork_lsn, replay_end),
            "history": history,
        }


def _write_tli(conn: psycopg.Connection) -> int:
    filename = scalar(conn, "SELECT pg_walfile_name(pg_current_wal_insert_lsn())")
    return int(filename[:8], 16)


def insert_lsn(conn: psycopg.Connection) -> int:
    return lsn_int(scalar(conn, "SELECT pg_current_wal_insert_lsn()"))


def flush_lsn(conn: psycopg.Connection) -> int:
    return lsn_int(scalar(conn, "SELECT pg_current_wal_flush_lsn()"))


def _receipt_rows(
    conn: psycopg.Connection,
    table: str,
    keys: Sequence[int],
    value_column: str,
) -> list[tuple]:
    query = sql.SQL(
        """
        SELECT i.id, i.{},
               split_part(trim(both '()' from i.ctid::text), ',', 1)::bigint AS block,
               i.xmax::text::bigint AS xmax,
               concat_ws('/',
                         COALESCE(NULLIF(c.reltablespace, 0), d.dattablespace),
                         d.oid, pg_relation_filenode(i.tableoid)) AS relation
          FROM {} AS i
          JOIN pg_class c ON c.oid = i.tableoid
         CROSS JOIN pg_database d
         WHERE d.datname = current_database() AND i.id = ANY(%s)
         ORDER BY i.id
        """
    ).format(sql.Identifier(value_column), sql.Identifier(table))
    return conn.execute(query, (keys,)).fetchall()


def _pack_receipts(
    rows: Iterable[tuple],
    origin: str,
    lo: int,
    hi: int,
) -> dict[str, dict[str, Any]]:
    return {
        str(key): {
            "value": value,
            "origin": origin,
            "relation": relation,
            "block": block,
            "xmax": xmax,
            "lo": lo,
            "hi": hi,
        }
        for key, value, block, xmax, relation in rows
    }


def read_receipt_batch(
    conn: psycopg.Connection,
    keys: Iterable[int | str],
    table: str = "items",
    origin: str = "old",
    *,
    value_column: str = "value",
) -> dict[str, dict[str, Any]]:
    """Read positive rows from the active writer with a fresh shared bracket."""
    keys = [int(key) for key in keys]
    if not keys:
        return {}
    if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        raise ValueError("Receipt acquisition requires an independent transaction")
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY")
        opening_tli = _write_tli(conn)
        lo = insert_lsn(conn)
        rows = _receipt_rows(conn, table, keys, value_column)
        hi = insert_lsn(conn)
        if _write_tli(conn) != opening_tli:
            raise RuntimeError("Writer timeline changed while acquiring receipt")
    return _pack_receipts(rows, origin, lo, hi)


def read_receipt(
    conn: psycopg.Connection,
    key: int | str,
    table: str = "items",
    origin: str = "old",
    *,
    value_column: str = "value",
) -> dict[str, Any]:
    return read_receipt_batch(conn, [key], table, origin, value_column=value_column)[str(key)]


def read_paused_receipt(
    conn: psycopg.Connection,
    key: int | str,
    table: str = "items",
    origin: str = "old",
    *,
    value_column: str = "value",
) -> dict[str, Any]:
    """Test-only oracle observation at a confirmed paused replay boundary."""
    if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        raise ValueError("Paused read requires an independent transaction")
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY")
        def cut() -> int:
            paused, replay = conn.execute(
                """
                SELECT pg_is_in_recovery() AND pg_get_wal_replay_pause_state() = 'paused',
                       pg_last_wal_replay_lsn()
                """
            ).fetchone()
            if not paused:
                raise RuntimeError("Replay must be confirmed paused")
            return lsn_int(replay)

        opening = cut()
        rows = _receipt_rows(conn, table, [int(key)], value_column)
        if cut() != opening:
            raise RuntimeError("Replay advanced while capturing the paused observation")
    return _pack_receipts(rows, origin, opening, opening)[str(key)]


def read_survivor_wal(
    conn: psycopg.Connection,
    floor: int | str,
    cut: int | str,
) -> dict[str, Any]:
    """Read an unfiltered old-lineage record chain on the survivor before promotion."""
    floor, cut = lsn_int(floor), lsn_int(cut)
    if not scalar(conn, "SELECT pg_is_in_recovery()"):
        raise RuntimeError("Read the old timeline on the standby, before it is promoted")
    replay = lsn_int(scalar(conn, "SELECT pg_last_wal_replay_lsn()"))
    if cut > replay or floor > cut:
        raise ValueError("WAL evidence bounds exceed completed standby replay")
    if floor == cut:
        if cut != replay:
            raise RuntimeError("Empty evidence requires the observed replay boundary")
        return {"floor": floor, "end": cut, "records": [], "blocks": []}
    bounds = (lsn_text(floor), lsn_text(cut))
    records = [
        {
            "start": lsn_int(start),
            "end": lsn_int(end),
            "prev": lsn_int(prev),
            "xid": int(xid),
            "rmgr": rmgr,
            "type": record_type,
            "description": description,
            "block_ref": block_ref,
        }
        for start, end, prev, xid, rmgr, record_type, description, block_ref in conn.execute(
            """
            SELECT start_lsn, end_lsn, prev_lsn, xid, resource_manager,
                   record_type, description, block_ref
              FROM pg_get_wal_records_info(%s::pg_lsn, %s::pg_lsn)
             ORDER BY start_lsn
            """,
            bounds,
        )
    ]
    if not records or records[-1]["end"] != cut:
        raise RuntimeError("WAL reader did not demonstrate coverage through the target end")
    if records[0]["start"] < floor or any(
        right["prev"] != left["start"] or right["start"] < left["end"]
        for left, right in zip(records, records[1:])
    ):
        raise RuntimeError("Discontinuous or out-of-bounds WAL record chain")
    predecessor_end = scalar(
        conn,
        "SELECT end_lsn FROM pg_get_wal_record_info(%s::pg_lsn)",
        (lsn_text(records[0]["prev"]),),
    )
    # At a WAL page boundary the requested floor can lie in a record-free
    # header gap between the predecessor's end and the next record's start.
    if lsn_int(predecessor_end) > floor:
        raise RuntimeError(
            f"The floor {lsn_text(floor)} overlaps a record ending at {predecessor_end}"
        )
    blocks = [
        {
            "start": lsn_int(start),
            "end": lsn_int(end),
            "relation": f"{tablespace}/{database}/{filenode}",
            "fork": fork,
            "block": block,
            "xid": int(xid),
        }
        for start, end, tablespace, database, filenode, fork, block, xid in conn.execute(
            """
            SELECT start_lsn, end_lsn, reltablespace, reldatabase,
                   relfilenode, relforknumber, relblocknumber, xid
              FROM pg_get_wal_block_info(%s::pg_lsn, %s::pg_lsn, false)
             ORDER BY start_lsn, block_id
            """,
            bounds,
        )
    ]
    endpoints = {(record["start"], record["end"]) for record in records}
    if any((block["start"], block["end"]) not in endpoints for block in blocks):
        raise RuntimeError("WAL block evidence does not match the record chain")
    return {"floor": floor, "end": cut, "records": records, "blocks": blocks}


def read_wal_summaries(
    conn: psycopg.Connection, relation: str | None = None,
) -> list[dict[str, Any]]:
    """Copy each still-available summary from the survivor without collapsing limits."""
    summaries = []
    for tli, start, end in conn.execute(
        "SELECT tli, start_lsn, end_lsn FROM pg_available_wal_summaries() "
        "ORDER BY tli, start_lsn, end_lsn"
    ):
        contents = [
            {
                "relation": f"{tablespace}/{database}/{filenode}",
                "fork": fork,
                "block": block,
                "is_limit": is_limit,
            }
            for tablespace, database, filenode, fork, block, is_limit in conn.execute(
                """
                SELECT reltablespace, reldatabase, relfilenode,
                       relforknumber, relblocknumber, is_limit_block
                  FROM pg_wal_summary_contents(%s, %s::pg_lsn, %s::pg_lsn)
                 WHERE %s::text IS NULL
                       OR concat_ws('/', reltablespace, reldatabase, relfilenode) = %s
                 ORDER BY reltablespace, reldatabase, relfilenode,
                          relforknumber, relblocknumber, is_limit_block
                """,
                (tli, start, end, relation, relation),
            )
        ]
        summaries.append(
            {"tli": tli, "start": lsn_int(start), "end": lsn_int(end), "contents": contents}
        )
    return summaries


def _fixture_marker(conn: psycopg.Connection, label: str) -> int:
    conn.execute("INSERT INTO markers (label) VALUES (%s)", (label,))
    return flush_lsn(conn)


def run_correctness_fixture(
    lab: PostgresLab,
    artifacts_dir: Path | str,
    before_promotion: Callable[[dict[str, dict[str, Any]]], Any] | None = None,
) -> dict[str, Any]:
    """Observe a physical failover, with an optional real cache fill before the fault."""
    artifacts_dir = Path(artifacts_dir)
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    for name in ("physical-fixture.json", "timeline.history"):
        if (artifacts_dir / name).exists():
            raise FileExistsError(f"Refusing to overwrite recorded evidence in {artifacts_dir}")
    with lab.connect("primary") as primary:
        source_settings = {
            "postgres": scalar(primary, "SHOW server_version"),
            "data_checksums": scalar(primary, "SHOW data_checksums"),
            "wal_level": scalar(primary, "SHOW wal_level"),
        }
        primary.execute("CREATE TABLE items (id integer PRIMARY KEY, value text NOT NULL)")
        primary.execute("ALTER TABLE items ALTER COLUMN value SET STORAGE PLAIN")
        primary.execute("CREATE TABLE markers (label text NOT NULL)")
        for key in range(1, 5):
            primary.execute(
                "INSERT INTO items VALUES (%s, %s)", (key, f"row-{key}-" + str(key) * 5000)
            )
        primary.execute("CHECKPOINT")

    lab.start_standby()
    with lab.connect("primary") as primary:
        # Set ordinary tuple visibility hints before the settled scenario.
        # The initial cold-read attempt produced an FPI_FOR_HINT inside its bracket.
        primary.execute("SELECT sum(length(value)) FROM items").fetchone()
        primary.execute("CHECKPOINT")
        floor = _fixture_marker(primary, "before-receipts")
        lab.wait_replay(floor)
        receipts = read_receipt_batch(primary, (1, 3))
        if any(receipt["xmax"] != 0 for receipt in receipts.values()):
            raise RuntimeError("Fixture did not produce a settled live row")
        with lab.connect("primary", autocommit=False) as deleting:
            deleting.execute("DELETE FROM items WHERE id = 2")
            delete_xid = int(scalar(deleting, "SELECT pg_current_xact_id()::text"))
            # A checkpoint while the transaction is open aligns the evidence boundary
            # after the heap edit, allowing a sealed summary to isolate commit redo.
            primary.execute("CHECKPOINT")
            edit_replayed = _fixture_marker(primary, "delete-heap-record-before-commit")
            lab.wait_replay(edit_replayed)
            anchor = lab.pause_replay()
            with lab.connect("standby") as standby:
                receipts["2"] = read_paused_receipt(standby, 2)
            if receipts["2"]["xmax"] != delete_xid or receipts["2"]["lo"] != anchor:
                raise RuntimeError("Held-delete visibility fixture did not establish its anchor")
            deleting.commit()

        primary.execute("UPDATE items SET value = 'changed-on-winning-branch' WHERE id = 3")
        primary.execute("CHECKPOINT")
        replay_marker = _fixture_marker(primary, "winning-commit-and-page-update")
        lab.resume_replay()
        lab.wait_replay(replay_marker)
        cut_before_promote = lab.isolate_standby()
        primary.execute("SET synchronous_commit = off")
        primary.execute("UPDATE items SET value = 'lost-on-old-branch' WHERE id = 4")
        receipts["4"] = read_receipt(primary, 4)

    if len({(receipt["relation"], receipt["block"]) for receipt in receipts.values()}) != 4:
        raise RuntimeError("Fixture rows must occupy four distinct original heap pages")
    if receipts["4"]["hi"] <= cut_before_promote:
        raise RuntimeError("Lost-branch receipt must extend beyond survivor replay")
    if before_promotion is not None:
        before_promotion(receipts)

    lab.stop_primary()
    relation = receipts["1"]["relation"]
    with lab.connect("standby") as standby:
        observed_wal = read_survivor_wal(standby, floor, cut_before_promote)
        summaries = read_wal_summaries(standby, relation)

    promotion = lab.promote()
    if promotion["ancestor_end"] != cut_before_promote:
        raise RuntimeError("Standby replay advanced beyond the evidenced cut")
    with lab.connect("standby") as promoted:
        rows = promoted.execute("SELECT id, value FROM items ORDER BY id").fetchall()
        # Advance the new branch with unrelated writes after observing the exact data cut.
        for _ in range(128):
            new_branch_insert = insert_lsn(promoted)
            if new_branch_insert > receipts["4"]["hi"]:
                break
            promoted.execute("INSERT INTO markers VALUES (repeat('n', 500))")
        else:
            raise RuntimeError("New branch did not reach the numeric lost-branch control")

    oracle = {str(key): None for key in range(1, 5)}
    oracle.update((str(key), value) for key, value in rows)
    if not (
        oracle["1"] == receipts["1"]["value"] and oracle["2"] is None
        and oracle["3"] == "changed-on-winning-branch"
        and oracle["4"] == "row-4-" + "4" * 5000
        and receipts["4"]["value"] == "lost-on-old-branch"
    ):
        raise RuntimeError("Promoted SQL results do not match the intended history")

    old_page_changes = {
        key: [
            block for block in observed_wal["blocks"]
            if block["fork"] == 0 and block["relation"] == receipt["relation"]
            and block["block"] == receipt["block"] and block["end"] > receipt["lo"]
        ]
        for key, receipt in receipts.items()
    }
    delete_records = [
        record for record in observed_wal["records"]
        if record["xid"] == delete_xid and record["type"].startswith("DELETE")
    ]
    delete_commits = [
        record for record in observed_wal["records"]
        if record["xid"] == delete_xid and record["type"] == "COMMIT"
    ]
    discriminating = (
        len(delete_records) == len(delete_commits) == 1
        and delete_records[0]["end"] <= anchor <= delete_commits[0]["start"]
        and not old_page_changes["1"] and not old_page_changes["2"]
        and bool(old_page_changes["3"])
    )

    result = {
        "versions": source_settings,
        "receipts": receipts,
        "capture": {"1": "live", "2": "paused", "3": "live", "4": "live"},
        "oracle": oracle,
        "expectations": {"1": "retain", "2": "revalidate", "3": "revalidate", "4": "revalidate"},
        "promotion": promotion,
        "new_branch_insert": new_branch_insert,
        "witness": {
            "delete_xid": delete_xid,
            "paused_anchor": anchor,
            "discriminating": discriminating,
            "heap_delete": delete_records[0] if len(delete_records) == 1 else None,
            "delete_commit": delete_commits[0] if len(delete_commits) == 1 else None,
            "page_changes_after_opening": old_page_changes,
        },
        "wal": observed_wal,
        "summaries": summaries,
    }
    (artifacts_dir / "timeline.history").write_text(promotion["history"])
    (artifacts_dir / "physical-fixture.json").write_text(json.dumps(result, indent=2) + "\n")
    if not discriminating:
        raise RuntimeError(
            f"Exact survivor WAL did not discriminate the cases. Evidence: {artifacts_dir}"
        )
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the disposable PostgreSQL recovery fixture")
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    with PostgresLab(args.pg_bin, args.output / "runtime") as lab:
        result = run_correctness_fixture(lab, args.output)
    witness = result["witness"]
    promotion = result["promotion"]
    print(
        f"Witness captured at {lsn_text(witness['paused_anchor'])}. "
        f"Heap edit at {lsn_text(witness['heap_delete']['start'])}. "
        f"Commit at {lsn_text(witness['delete_commit']['start'])}. "
        f"Promoted cut {lsn_text(promotion['ancestor_end'])}. "
        f"Evidence {args.output / 'physical-fixture.json'}."
    )


if __name__ == "__main__":
    main()
