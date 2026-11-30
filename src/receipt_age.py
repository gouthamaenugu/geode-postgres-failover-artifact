"""Paced receipt-aging experiment on PostgreSQL and Geode, with retained WAL for replay."""
import argparse
import ast
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
from types import SimpleNamespace
from uuid import uuid4

import psycopg
from geode_lab import GeodeCluster
from matched_serving import independent_projection, put_batches
from natural_recovery import exact_cut, make_physical_proof
from pg_lab import PostgresLab, read_receipt_batch, scalar
from pilot import relation_identity
from recovery_resource import _process
from scale_fixture import stage_summaries
from scale_wal import build_reader, DEFAULT_WAL_SEGMENT_SIZE
from study import GEODE_HOME, PG_BIN, PROJECT, current_projection, new_run, write_json

KEYS = list(range(1, 12289))
RATE = 240
ORDERS = ((3, 12, 27), (12, 27, 3), (27, 3, 12))
VIEWS = ("complete", "latest", "closed")
SEG = DEFAULT_WAL_SEGMENT_SIZE
CLOCK = time.monotonic


def compact(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()


def gzjson(path, obj):
    with gzip.open(path, "wb", compresslevel=3) as stream:
        stream.write(compact(obj))


def wait_until(when):
    time.sleep(max(0, when - CLOCK()))


def setup(lab):
    with lab.connect("primary") as c:
        c.execute("CREATE TABLE items(id integer, value text NOT NULL, padding text NOT NULL, PRIMARY KEY (id) INCLUDE (value))")
        c.execute("ALTER TABLE items ALTER COLUMN padding SET STORAGE PLAIN")
        c.execute("INSERT INTO items SELECT i,lpad(i::text,8,'0')||':original',repeat('p',5000) FROM generate_series(1,12288) i")
        c.execute("CREATE TABLE age_markers(seq integer NOT NULL, payload text NOT NULL)")
        c.execute("ALTER TABLE age_markers ALTER COLUMN payload SET STORAGE PLAIN")
        c.execute("VACUUM (FREEZE, ANALYZE) items")
        c.execute("CHECKPOINT")
    lab.start_standby()


def summarizers(lab):
    samples = {}
    for role in ("primary", "standby"):
        with lab.connect(role) as conn:
            pid = scalar(conn, "SELECT summarizer_pid FROM pg_get_wal_summarizer_state()")
        if pid:
            sample = _process(pid)
            samples[role] = [pid, sample["user_ns"] + sample["system_ns"]]
    return samples


def fill(conn, origin, trial):
    def plain():
        return current_projection(conn, list(map(str, KEYS)))

    plain()
    funcs = {"plain": plain, "receipt": lambda: read_receipt_batch(conn, KEYS, origin=origin)}
    order = ["plain", "receipt"] if trial % 2 == 0 else ["receipt", "plain"]
    runs, clocks = {}, {}
    for name in order:
        start = CLOCK()
        runs[name] = funcs[name]()
        end = CLOCK()
        clocks[name] = end - start
        if name == "receipt":
            receipt_completed = end
    if {key: row["value"] for key, row in runs["receipt"].items()} != runs["plain"]:
        raise ValueError("Plain and receipt projections differ")
    return runs, clocks, order, receipt_completed


def writes(lab, started, age):
    log = []
    with lab.connect("primary") as c:
        try:
            for seq in range(1, RATE * age + 1):
                wait_until(started + (seq - 1) / RATE)
                begin = CLOCK() - started
                with c.transaction():
                    c.execute("INSERT INTO age_markers VALUES (%s,repeat('m',7000))", (seq,))
                    if seq % 16 == 0:
                        key = (seq // 16 * 97) % len(KEYS) + 1
                        c.execute("UPDATE items SET value = %s WHERE id = %s", (f"write-{seq}", key))
                log.append([seq, begin, CLOCK() - started])
        except (psycopg.OperationalError, psycopg.errors.AdminShutdown):
            pass
    return log


def checkpoints(lab, started, age):
    log = []
    with lab.connect("primary") as c:
        for offset in range(5, age, 8):
            wait_until(started + offset)
            before = CLOCK() - started
            c.execute("CHECKPOINT")
            log.append([offset, before, CLOCK() - started])
    return log


def inventory(wal, tli):
    return {p.name: {"bytes": p.stat().st_size, "allocated": p.stat().st_blocks * 512}
            for p in sorted(wal.iterdir()) if re.fullmatch(f"{tli:08X}[0-9A-F]{{16}}", p.name)}


def filename(tli, number):
    log, segment = divmod(number, 2**32 // SEG)
    return f"{tli:08X}{log:08X}{segment:08X}"


def view_files(archived, end_name, view):
    if view == "latest":
        return [name for name in archived if name == end_name]
    if view == "closed":
        return [name for name in archived if name < end_name]
    return list(archived)


def prove(reader, data, prefix, metrics, epoch):
    relation = metrics["relation"]
    binding = dict(epoch=epoch, origin=metrics["origin"], relation=metrics["winner_relation"],
                   floor=metrics["floor"], replay_end=metrics["promotion"]["ancestor_end"],
                   complete=False, changed={})
    return make_physical_proof(reader, SimpleNamespace(standby_dir=data), prefix, relation,
                               metrics["floor"], metrics["promotion"], binding, metrics["system_id"])


def execute_view(geode, winner, reader, data, prefix, metrics, epoch, oracle, folder):
    start = CLOCK()
    proof, route, attempts = prove(reader, data, prefix, metrics, epoch)
    proof_s = CLOCK() - start
    before_publish = CLOCK()
    geode.install(proof)
    publish_s = CLOCK() - before_publish
    replies, fallback, sql_s = {}, {}, 0
    for offset in range(0, len(KEYS), 512):
        replies.update(geode.query(list(map(str, KEYS[offset:offset + 512])), epoch))
    refused = [k for k, row in replies.items() if not row["certified"]]
    for offset in range(0, len(refused), 512):
        before = CLOCK()
        fallback.update(current_projection(winner, refused[offset:offset + 512]))
        sql_s += CLOCK() - before
    answers = {k: row["value"] for k, row in replies.items() if row["certified"]}
    answers.update(fallback)
    if answers != oracle:
        raise ValueError("Geode/SQL answers differ from independent SQL")
    gzjson(folder / "answers.json.gz", {"owner": replies, "sql": fallback})
    failures = []
    for attempt in attempts:
        if attempt["error"] and "CalledProcessError" in attempt["error"]:
            begin = prefix[-1].end if attempt["route"] == "staged" else metrics["floor"]
            diagnostic = subprocess.run([reader, data / "pg_wal", str(metrics["promotion"]["origin_tli"]),
                                         str(begin), str(metrics["promotion"]["ancestor_end"]),
                                         str(SEG), str(metrics["system_id"])], capture_output=True)
            failures.append(dict(route=attempt["route"], returncode=diagnostic.returncode,
                                 stderr=diagnostic.stderr.decode().strip()))
    write_json(folder / "failure-diagnostics.json", failures)
    gzjson(folder / "attempts.json.gz", attempts)
    write_json(folder / "proof.json", proof)
    return dict(epoch=epoch, route=route, proof_s=proof_s, publish_s=publish_s,
                fallback=len(refused), sql_s=sql_s, wrong=0, attempted=[r["route"] for r in attempts],
                read_bytes=sum(r["capture"]["read_bytes"] for r in attempts if r.get("capture")))


def trial(folder, geode, reader, ix, age, block):
    folder.mkdir()
    origin = str(uuid4())
    with tempfile.TemporaryDirectory(prefix="receipt-age-") as temp:
        root = Path(temp)
        with PostgresLab(PG_BIN, root / "runtime") as lab:
            setup(lab)
            cpu0 = summarizers(lab)
            with lab.connect("primary") as c:
                settings = dict(c.execute("SELECT name,setting FROM pg_settings WHERE name=ANY(%s)",
                                (["server_version", "synchronous_commit", "wal_segment_size", "wal_keep_size",
                                  "summarize_wal", "checkpoint_timeout", "full_page_writes", "wal_compression"],)).fetchall())
                if int(settings["wal_segment_size"]) != SEG:
                    raise ValueError("Unexpected segment size")
                runs, clocks, order, receipt_end = fill(c, origin, ix)
            receipts = runs["receipt"]
            relation = next(iter(receipts.values()))["relation"]
            floor = min(r["lo"] for r in receipts.values())
            # A balanced fill order can include the plain query after the receipt. Send the
            # scheduled writes due since receipt completion immediately on writer startup.
            with ThreadPoolExecutor(max_workers=3) as executor:
                writer = executor.submit(writes, lab, receipt_end, age)
                checkpoint = executor.submit(checkpoints, lab, receipt_end, age)
                before = CLOCK()
                put_batches(geode, receipts)
                geode_s = CLOCK() - before
                wait_until(receipt_end + age - .20)
                with lab.connect("standby") as c:
                    staged_at = CLOCK() - receipt_end
                    anchor, summaries, prefix, staging = stage_summaries(
                        c, arm="summary", relation=relation, timeline=lab.origin_tli, floor=floor)
                    streaming = scalar(c, "SELECT EXISTS(SELECT FROM pg_stat_wal_receiver WHERE status='streaming')")
                summary_dir = lab.standby_dir / "pg_wal" / "summaries"
                observed_summaries = {}
                for row in summaries:
                    filename_summary = f"{row['tli']:08X}{row['start']:016X}{row['end']:016X}.summary"
                    path = summary_dir / filename_summary
                    observed_summaries[filename_summary] = path.stat().st_size
                    shutil.copy2(path, folder / filename_summary)
                cpu1 = summarizers(lab)
                wait_until(receipt_end + age)
                stop = CLOCK()
                lab.stop_primary()
                down = CLOCK()
                promotion = lab.promote()
                promoted = CLOCK()
                write_log, checks = writer.result(), checkpoint.result()
            if not streaming or not exact_cut(promotion):
                raise ValueError("Unconfirmed stream or cut")
            gzjson(folder / "writes.json.gz", write_log)
            gzjson(folder / "receipts.json.gz", receipts)
            gzjson(folder / "summaries.json.gz", summaries)
            wal = lab.standby_dir / "pg_wal"
            cut = promotion["ancestor_end"]
            available = inventory(wal, lab.origin_tli)
            first, last = floor // SEG, (cut - 1) // SEG
            intersect = [filename(lab.origin_tli, i) for i in range(first, last + 1)]
            prior = filename(lab.origin_tli, first - 1)
            archived = [n for n in [prior, *intersect] if n in available]
            summary_sizes = {p.name: p.stat().st_size for p in (wal / "summaries").glob("*.summary")}
            with lab.connect("standby") as winner:
                sequences = [r[0] for r in winner.execute("SELECT seq FROM age_markers ORDER BY seq")]
                if not sequences or sequences != list(range(1, sequences[-1] + 1)):
                    raise ValueError("Surviving stream is not a contiguous prefix")
                expected = runs["plain"].copy()
                for seq in sequences[15::16]:
                    expected[str((seq // 16 * 97) % len(KEYS) + 1)] = f"write-{seq}"
                oracle = independent_projection(winner, KEYS)
                if oracle != expected:
                    raise ValueError("Winner independent query differs from surviving-write model")
                gzjson(folder / "oracle.json.gz", oracle)
                m = dict(block=block, age=age, ix=ix, origin=origin, relation=relation,
                         winner_relation=relation_identity(winner), floor=floor, receipt_hi=max(r["hi"] for r in receipts.values()),
                         promotion=promotion, system_id=int(scalar(winner, "SELECT system_identifier FROM pg_control_system()")),
                         checkpoints=checks, cpu_before=cpu0, cpu_after=cpu1, settings=settings,
                         anchor=anchor, staging=staging, staged_at=staged_at, horizon=cut-floor,
                         prefix=staging["covered_lsn_bytes"], prefault_summary_sizes=observed_summaries,
                         postpromotion_summary_sizes=summary_sizes,
                         fill_s=clocks, fill_order=order, geode_fill_s=geode_s,
                         payload_bytes={k:len(compact(v)) for k,v in runs.items()}, actual_age=stop-receipt_end,
                         stop_to_down_s=down-stop, stop_to_promotion_s=promoted-stop, offered=RATE*age,
                         acknowledged=len(write_log), surviving=len(sequences), available=available,
                         intersect=intersect, archived=archived, end_file=intersect[-1], views={})
                view_order = VIEWS[ix % 3:] + VIEWS[:ix % 3]
                for j, view in enumerate(view_order):
                    data = root / view
                    directory = data / "pg_wal"
                    directory.mkdir(parents=True)
                    files = view_files(archived, intersect[-1], view)
                    for name in files:
                        os.link(wal / name, directory / name)
                    out = folder / view
                    out.mkdir()
                    m["views"][view] = execute_view(geode, winner, reader, data, prefix, m, ix * 3 + j + 1,
                                                    oracle, out)
                    m["views"][view]["files"] = files
                for name in archived:
                    with (wal / name).open("rb") as inp, gzip.open(folder / (name + ".gz"), "wb", compresslevel=3) as out:
                        shutil.copyfileobj(inp, out)
                write_json(folder / "metrics.json", m)
            for name in ("commands.log", "primary.log", "standby.log"):
                shutil.copy2(lab.runtime_dir / name, folder / name)
    print(f"{folder.name} {m['actual_age']:.3f}s {m['acknowledged']}/{m['offered']} commits "
          f"{m['horizon']} WAL bytes; {[m['views'][v]['route'] for v in VIEWS]}", flush=True)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(smoke):
    group = "receipt-age-smoke" if smoke else "receipt-age"
    root = new_run(group)
    print(root, flush=True)
    frozen = root / "frozen-source"
    inputs = ["RECEIPT_AGE_PROTOCOL.md", "requirements.txt", "geode/GeodePilot.java", "wal_reader/read_tail.c"]
    pending = [PROJECT / "src" / "receipt_age.py"]
    sources = set()
    while pending:
        source = pending.pop()
        if source in sources:
            continue
        sources.add(source)
        for node in ast.walk(ast.parse(source.read_text())):
            if isinstance(node, ast.ImportFrom) and node.module:
                local = source.parent / (node.module + ".py")
                if local.exists():
                    pending.append(local)
    inputs.extend(str(p.relative_to(PROJECT)) for p in sources)
    for name in inputs:
        target = frozen / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(PROJECT / name, target)
    reader = build_reader(PG_BIN)
    write_json(root / "runtime.json", {"reader_sha256": sha(reader), "postgres": subprocess.check_output(
        [PG_BIN / "postgres", "--version"], text=True).strip(), "smoke": smoke})
    with tempfile.TemporaryDirectory(prefix="receipt-age-geode-") as tmp, GeodeCluster(GEODE_HOME, Path(tmp)) as geode:
        ix = 0
        for block, order in enumerate(((3,),) if smoke else ORDERS, 1):
            for age in order:
                trial(root / f"block-{block}-age-{age:02d}", geode, reader, ix, age, block)
                ix += 1
    files = sorted(p for p in root.rglob("*") if p.is_file())
    write_json(root / "sha256.json", {str(p.relative_to(root)):sha(p) for p in files})
    return root


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["run", "smoke"])
    args = parser.parse_args()
    run(args.action == "smoke")
