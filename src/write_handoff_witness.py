"""Exercise a single managed cutover on a physical PostgreSQL replica and a Geode cluster."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from datetime import datetime, timezone
from hashlib import sha256
import json
import linecache
from pathlib import Path
import shutil
import sys
import threading
import time
from uuid import uuid4

import psycopg

from evidence import prepare_evidence
from geode_lab import GeodeCluster
from pg_lab import PostgresLab, flush_lsn, read_receipt, read_survivor_wal, scalar
from scale_controls import RecoveryReads
from scale_pilot import Service
from study import GEODE_HOME, PG_BIN, PROJECT, exact_tail, new_run, write_json
from write_handoff import WriteHandoff


KEYS = ["1", "2"]
INITIAL = {"1": "at-cut", "2": None}


class Trace:
    def __init__(self, path):
        self.file = path
        self.lock = threading.Lock()
        self.seq = 0

    def __call__(self, event, **data):
        with self.lock:
            self.seq += 1
            row = {"seq": self.seq, "monotonic_ns": time.monotonic_ns(),
                   "utc": datetime.now(timezone.utc).isoformat(),
                   "thread": threading.current_thread().name, "event": event, **data}
            with self.file.open("a") as stream:
                stream.write(json.dumps(row, sort_keys=True) + "\n")


class TraceCluster(GeodeCluster):
    def __init__(self, path, log):
        super().__init__(GEODE_HOME, path)
        self.log = log

    def _request(self, operation, **data):
        try:
            reply = super()._request(operation, **data)
        except Exception as exc:
            self.log("gateway_error", op=operation, request=data, error=str(exc))
            raise
        self.log("gateway_reply", op=operation, request=data, reply=reply)
        return reply


class LostFirstAck:
    def __init__(self, cluster, log):
        self.cluster = cluster
        self.log = log
        self.installs = []

    def install(self, proof):
        self.cluster.install(proof)
        self.installs.append(proof["epoch"])
        if len(self.installs) == 1:
            self.log("retirement_ack_withheld", epoch=proof["epoch"])
            raise TimeoutError("witness withheld real retirement acknowledgment")
        self.log("retirement_ack_returned", epoch=proof["epoch"])


def await_signal(signal):
    if not signal.wait(20):
        raise TimeoutError("synchronization point did not complete")


class HeldFixed:
    """Hold a real computed Service result inside the controller's read section."""
    def __init__(self, service, log):
        self.service = service
        self.log = log
        self.hold = False
        self.ready = threading.Event()
        self.release = threading.Event()

    def resolve(self, keys):
        values = self.service.resolve(keys)
        if self.hold:
            self.log("fixed_response_held", values=values)
            self.ready.set()
            await_signal(self.release)
            self.log("fixed_response_returned", values=values)
        return values


def connect(lab, name, writer=False, autocommit=True):
    return psycopg.connect(host="127.0.0.1", port=lab.ports["standby"],
                           user="recovery_writer" if writer else "study", dbname="postgres",
                           autocommit=autocommit, application_name=name, connect_timeout=3)


def establish(lab, geode, run, log):
    origin = str(uuid4())
    with lab.connect("primary") as primary:
        primary.execute("ALTER SYSTEM SET log_statement = 'all'")
        primary.execute("ALTER SYSTEM SET log_line_prefix = '%m pid=%p app=%a user=%u xid=%x '")
        primary.execute("SELECT pg_reload_conf()")
        primary.execute("CREATE ROLE recovery_writer LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB NOREPLICATION NOBYPASSRLS")
        primary.execute("CREATE TABLE public.items (id integer PRIMARY KEY, value text NOT NULL)")
        primary.execute("GRANT SELECT ON TABLE public.items TO recovery_writer")
        primary.execute("CREATE TABLE markers (label text NOT NULL)")
        primary.execute("INSERT INTO public.items VALUES (1, 'at-cut')")
        primary.execute("VACUUM (FREEZE, ANALYZE) public.items")
        primary.execute("CHECKPOINT")
        version = scalar(primary, "SHOW server_version")
    lab.start_standby()
    with lab.connect("primary") as primary:
        primary.execute("INSERT INTO markers VALUES ('floor')")
        floor = flush_lsn(primary)
        receipt = read_receipt(primary, "1", origin=origin)
        assert geode.put({"1": receipt})
        primary.execute("INSERT INTO markers VALUES ('cut')")
        lab.wait_replay(flush_lsn(primary))
    cut = lab.isolate_standby()
    lab.stop_primary()
    with lab.connect("standby") as standby:
        wal = read_survivor_wal(standby, floor, cut)
    promotion = lab.promote()
    assert cut == promotion["replay_end"] == promotion["fork_lsn"]
    timeline = promotion["origin_tli"]
    evidence = prepare_evidence(origin=origin, relation=receipt["relation"], timeline=timeline,
                                floor=floor, cut=cut, summaries=[],
                                tail=exact_tail(wal, receipt["relation"], timeline))
    proof = evidence.proof_for(epoch=1, surviving_timeline=timeline, replay_end=cut,
                               fork_lsn=promotion["fork_lsn"], relation=receipt["relation"])
    assert proof["complete"]
    geode.install(proof)
    (run / "timeline.history").write_text(promotion["history"])
    write_json(run / "witness.json", {"postgres": version, "geode": GEODE_HOME.name,
                                      "promotion": promotion, "receipts": {"1": receipt},
                                      "proof": proof, "wal": wal, "writer_role": "recovery_writer"})
    log("promoted", cut=cut, origin_tli=timeline, target_tli=promotion["target_tli"])
    return proof, receipt


def writer_acl(lab, log, stage, granted, app=None):
    with (nullcontext(app) if app else connect(lab, "handoff-app-acl", writer=True)) as app:
        row = app.execute("""
            SELECT session_user, current_user, pg_backend_pid(), c.relowner::regrole::text,
                   r.rolsuper, r.rolcreaterole, r.rolbypassrls,
                   has_table_privilege(c.oid, 'INSERT'), has_table_privilege(c.oid, 'UPDATE'),
                   has_table_privilege(c.oid, 'DELETE'), has_table_privilege(c.oid,'SELECT'),
                   current_setting('synchronous_commit')
            FROM pg_class c JOIN pg_roles r ON r.rolname=current_user
            WHERE c.oid='public.items'::regclass
        """).fetchone()
        fields = "session_user current_user pid owner superuser createrole bypassrls insert update delete select synchronous_commit".split()
        log("app_acl", stage=stage, **dict(zip(fields, row, strict=True)))
        assert row[:2] == ("recovery_writer", "recovery_writer") and row[3] != row[0]
        assert row[4:7] == (False,) * 3 and row[7:10] == (granted,) * 3 and row[10:12] == (True, "on")
        if not granted:
            for stmt in ("INSERT INTO public.items VALUES (91, 'forbidden')",
                         "UPDATE public.items SET value='forbidden' WHERE id=1",
                         "DELETE FROM public.items WHERE id=1"):
                try:
                    with app.transaction(force_rollback=True):
                        app.execute(stmt)
                except psycopg.errors.InsufficientPrivilege as exc:
                    log("app_dml_denied", stage=stage, pid=app.info.backend_pid,
                        sql=stmt, sqlstate=exc.sqlstate)
                else:
                    raise AssertionError(f"Writer unexpectedly admitted during {stage}")


def read_check(controller, oracle, log, stage, expected, routes):
    values = controller.resolve(KEYS)
    rows = oracle.execute("SELECT id, value FROM public.items ORDER BY id").fetchall()
    snapshot = dict.fromkeys(KEYS)
    snapshot.update((str(key), value) for key, value in rows)
    log("read", stage=stage, keys=KEYS, values=values, oracle_rows=rows,
        oracle_pid=oracle.info.backend_pid, oracle=snapshot)
    assert snapshot == expected and values == {key: (expected[key], path)
                                                for key, path in zip(KEYS, routes, strict=True)}


def draining(lab, controller, hold, geode, oracle, app, log):
    old_ready = threading.Event()
    old_release = threading.Event()
    attempting = threading.Event()
    resumer = []

    def delayed_delivery():
        log("computed_gateway_reply_held")
        old_ready.set()
        await_signal(old_release)

    def attempt():
        resumer.append(threading.get_ident())
        log("resume_entered")
        attempting.set()
        controller.resume_writes()

    with ThreadPoolExecutor(max_workers=3, thread_name_prefix="handoff") as pool:
        try:
            gateway = pool.submit(geode.query, ["1"], 1, before_delivery=delayed_delivery)
            await_signal(old_ready)
            hold.hold = True
            read = pool.submit(controller.resolve, KEYS)
            await_signal(hold.ready)
            retirement = pool.submit(attempt)
            await_signal(attempting)
            # Observe the actual thread stopped at the production read lock.
            deadline = time.monotonic() + 5
            while True:
                frame = sys._current_frames()[resumer[0]]
                line = linecache.getline(frame.f_code.co_filename, frame.f_lineno).strip()
                if frame.f_code is WriteHandoff.resume_writes.__code__ and line == "with self._reads:":
                    break
                if retirement.done() or time.monotonic() > deadline:
                    raise AssertionError("Did not observe retirement waiting for the fixed read")
                time.sleep(0.001)
            log("resume_waiting_for_fixed", function=frame.f_code.co_name, source=line)
            writer_acl(lab, log, "draining", False, app)
            read_check(controller, oracle, log, "draining_new_read", INITIAL, ["live-sql"] * 2)
            assert not retirement.done() and not read.done()
            log("fixed_release_requested")
            hold.release.set()
            result = read.result(10)
            assert result == {"1": ("at-cut", "certified"), "2": (None, "source")}
            log("drained_result", values=result)
            try:
                retirement.result(10)
            except TimeoutError as exc:
                if str(exc) != "witness withheld real retirement acknowledgment":
                    raise
                log("resume_timeout", error=str(exc))
            else:
                raise AssertionError("Lost acknowledgment was ignored")
            writer_acl(lab, log, "lost_ack", False, app)
            read_check(controller, oracle, log, "lost_ack", INITIAL, ["live-sql"] * 2)
            old_release.set()
            delayed = gateway.result(10)
            log("delayed_gateway_delivery", values=delayed)
            assert delayed["1"]["reason"] == "stale-epoch" and delayed["1"]["value"] is None
        finally:
            old_release.set()
            hold.release.set()


def mutations(lab, controller, oracle, log, initial):
    with connect(lab, "handoff-app-dml", writer=True, autocommit=False) as app:
        login, sync = app.execute("SELECT current_user, current_setting('synchronous_commit')").fetchone()
        app.commit()
        assert login == "recovery_writer" and sync == "on"
        steps = [
            ("update", "UPDATE public.items SET value='updated' WHERE id=1", {"1": "updated"}),
            ("delete", "DELETE FROM public.items WHERE id=1", {"1": None}),
            ("insert_absent", "INSERT INTO public.items VALUES (2,'inserted')", {"2": "inserted"}),
            ("rollback", "UPDATE public.items SET value='rolled-back' WHERE id=2", {}),
            ("reinsert", "INSERT INTO public.items VALUES (1,'replacement')", {"1": "replacement"}),
        ]
        expected = initial.copy()
        for stage, stmt, change in steps:
            n = app.execute(stmt).rowcount
            xid = str(scalar(app, "SELECT pg_current_xact_id()"))
            private = app.execute("SELECT id,value FROM public.items ORDER BY id").fetchall()
            log("dml", stage=stage, sql=stmt, rows=n, transaction_view=private,
                xid=xid, pid=app.info.backend_pid, login=login)
            assert n == 1
            read_check(controller, oracle, log, stage + "_uncommitted", expected, ["live-sql"] * 2)
            if stage == "rollback":
                app.rollback()
                outcome = "rollback"
            else:
                app.commit()
                outcome = "commit"
            log("txn_finished", stage=stage, outcome=outcome, xid=xid,
                pid=app.info.backend_pid, flush_lsn=flush_lsn(oracle), synchronous_commit=sync)
            expected.update(change)
            read_check(controller, oracle, log, stage + "_finished", expected, ["live-sql"] * 2)
        return expected


def exercise(lab, geode, run, log):
    proof, receipt = establish(lab, geode, run, log)
    fault = LostFirstAck(geode, log)

    withhold_grant_ack = False

    @contextmanager
    def winner():
        nonlocal withhold_grant_ack
        with connect(lab, "handoff-controller") as conn:
            pid = conn.info.backend_pid
            log("controller_connection", pid=pid)
            yield conn
        # The inner transaction exited, committed, and closed its connection.
        if withhold_grant_ack:
            withhold_grant_ack = False
            log("grant_commit_ack_withheld", pid=pid)
            raise OSError("witness withheld winner GRANT commit acknowledgment")

    with (connect(lab, "handoff-fixed") as fixed_conn,
          connect(lab, "handoff-oracle") as oracle,
          connect(lab, "handoff-preconnected-app", writer=True) as app):
        service = Service(geode, RecoveryReads(fixed_conn, proof), "summary", proof)
        hold = HeldFixed(service, log)
        controller = WriteHandoff(fault, winner, epoch=1, fixed_service=hold)
        writer_acl(lab, log, "fixed", False, app)
        read_check(controller, oracle, log, "warm", INITIAL, ["certified", "source"])
        read_check(controller, oracle, log, "memo", INITIAL, ["certified", "source"])
        log("fixed_memos", answers=service.memo, source=service.reads.row_values,
            owner_queries=service.region_queries, row_queries=service.reads.row_queries)
        assert service.region_queries == service.reads.row_queries == 1
        draining(lab, controller, hold, geode, oracle, app, log)
        log("retry_started")
        withhold_grant_ack = True
        try:
            controller.resume_writes()
        except OSError as exc:
            if str(exc) != "witness withheld winner GRANT commit acknowledgment":
                raise
            log("resume_grant_uncertain", error=str(exc))
        else:
            raise AssertionError("Lost SQL acknowledgment was ignored")
        writer_acl(lab, log, "grant_uncertain", True, app)
        n = app.execute("UPDATE public.items SET value='grant-uncertain' WHERE id=1").rowcount
        assert n == 1
        log("grant_uncertain_autocommit", pid=app.info.backend_pid, rows=n, flush_lsn=flush_lsn(oracle))
        updated = {"1": "grant-uncertain", "2": None}
        read_check(controller, oracle, log, "grant_uncertain_after_commit", updated, ["live-sql"] * 2)
        log("grant_retry_started")
        controller.resume_writes()
        log("retry_returned", epochs=fault.installs)
        assert fault.installs == [2, 3, 4]
        writer_acl(lab, log, "retry", True, app)
        controller.resume_writes()
        assert fault.installs == [2, 3, 4]
        log("repeat_returned", epochs=fault.installs)
        expected = mutations(lab, controller, oracle, log, updated)
        obsolete = geode.query(["1"], 1)
        stale_put = geode.put({"1": receipt}, expected_epoch=1)
        try:
            geode.install(proof)
        except RuntimeError as exc:
            if "epoch must advance" not in str(exc):
                raise
            refusal = str(exc)
        else:
            raise AssertionError("Old proof reactivated")
        log("stale_operations", old_read=obsolete, fill_applied=stale_put, old_proof_error=refusal)
        assert obsolete["1"]["reason"] == "stale-epoch" and not stale_put
        for mode in ("certify", "raw", "rebuilt", "page-only"):
            retired = geode.query(["1"], 4, mode=mode)
            log("retired_proof_result", mode=mode, values=retired)
            assert (retired["1"]["reason"] == "retired" and retired["1"]["value"] is None
                    and not retired["1"]["certified"] and "receipt" not in retired["1"])
        try:
            WriteHandoff(fault, winner, epoch=4, fixed_service=hold)
        except RuntimeError as exc:
            assert "fenced application writer" in str(exc)
            log("fixed_reentry_refused", error=str(exc))
        else:
            raise AssertionError("Re-entry into fixed mode with live writer")
        restarted = WriteHandoff(fault, winner, epoch=4)
        read_check(restarted, oracle, log, "restart", expected, ["live-sql"] * 2)
        # A new commit between reads also tests the reconstructed controller's routing.
        with connect(lab, "handoff-restarted-app", writer=True) as app:
            changed = app.execute("UPDATE public.items SET value='after-restart' WHERE id=2").rowcount
            assert changed == 1
            log("restart_autocommit", pid=app.info.backend_pid, rows=changed,
                flush_lsn=flush_lsn(oracle))
        expected["2"] = "after-restart"
        read_check(restarted, oracle, log, "restart_after_commit", expected, ["live-sql"] * 2)


def freeze_sources(run):
    paths = {PROJECT / "geode/GeodePilot.java", PROJECT / "WRITE_HANDOFF_PROTOCOL.md"}
    for module in list(sys.modules.values()):
        path = getattr(module, "__file__", None)
        if path and Path(path).resolve().parent == PROJECT / "src":
            paths.add(Path(path).resolve())
    hashes = {}
    for path in sorted(paths):
        relative = path.relative_to(PROJECT)
        dest = run / "frozen-source" / relative
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, dest)
        hashes[str(relative)] = sha256(dest.read_bytes()).hexdigest()
    write_json(run / "source-sha256.json", hashes)


def main():
    if not __debug__:
        raise RuntimeError("Witness checks require normal Python execution")
    run = new_run("write-handoff")
    print(run, flush=True)
    freeze_sources(run)
    log = Trace(run / "events.jsonl")
    runtime = run / "runtime"
    try:
        with ExitStack() as stack:
            geode = stack.enter_context(TraceCluster(runtime / "geode", log))
            lab = stack.enter_context(PostgresLab(PG_BIN, runtime / "postgres"))
            exercise(lab, geode, run, log)
    except BaseException as exc:
        write_json(run / "decision.json", {"pass": False, "error": repr(exc)})
        raise
    finally:
        for filename in ("commands.log", "primary.log", "standby.log"):
            original = runtime / "postgres" / filename
            if original.exists():
                shutil.copyfile(original, run / filename)
    write_json(run / "decision.json", {"pass": True, "physical_promotions": 1,
                                      "final_event_seq": log.seq, "retirement_epochs": [2, 3, 4]})
    print("PASS", flush=True)


if __name__ == "__main__":
    main()
