"""Positive and fail-closed integration controls with two legitimate sibling copies."""
from contextlib import ExitStack, contextmanager
from dataclasses import asdict
import argparse
import json
from pathlib import Path
import shutil
import tempfile
import time
from uuid import uuid4

from geode_lab import GeodeCluster
from hybrid_recovery import proof_worker, publish_when_ready, receive
from managed_history import observe_winner, stage_managed
from pg_lab import PostgresLab, _wait, _write_tli, flush_lsn, read_receipt_batch, scalar
from scale_wal import build_reader
from study import GEODE_HOME, PG_BIN, write_json


@contextmanager
def copy_source(seed, directory):
    lab = PostgresLab(PG_BIN, directory)
    lab.runtime_dir.mkdir()
    shutil.copytree(seed, lab.primary_dir)
    try:
        with (lab.primary_dir / "postgresql.conf").open("a") as f:
            f.write(f"\nport={lab.ports['primary']}\n")
        lab._start("primary")
        with lab.connect("primary") as c:
            lab.origin_tli = _write_tli(c)
        yield lab
    finally:
        lab.close()


def history(lab, value):
    origin = str(uuid4())
    with lab.connect("primary") as c:
        c.execute("UPDATE items SET value=%s WHERE id=1", (value,))
        c.execute("VACUUM (FREEZE, ANALYZE) items")
        c.execute("CHECKPOINT")
    lab.start_standby()
    with lab.connect("primary") as c:
        c.execute("SELECT pg_switch_wal()")
        c.execute("CHECKPOINT")
        c.execute("INSERT INTO markers VALUES ('receipt')")
        floor = flush_lsn(c)
        lab.wait_replay(floor)
        receipts = read_receipt_batch(c, [1], origin=origin)
        relation = receipts["1"]["relation"]
        c.execute("INSERT INTO markers VALUES ('prefix')")
        c.execute("CHECKPOINT")
        c.execute("INSERT INTO markers VALUES ('tail')")
        lab.wait_replay(flush_lsn(c))
    with lab.connect("standby") as standby:
        def closed_prefix():
            _, staged, _ = stage_managed(standby, lab, origin, relation, floor)
            return staged if staged.summaries else None
        staged = _wait(closed_prefix, "stock summary covering receipt floor", 20)
    lab.isolate_standby()
    lab.stop_primary()
    promotion = lab.promote()
    with lab.connect("standby") as c:
        instance = observe_winner(c, lab, promotion, relation)
        oracle = scalar(c, "SELECT value FROM items WHERE id=1")
    binding = dict(epoch=1, origin=origin, floor=floor, relation=relation,
                   replay_end=promotion["ancestor_end"], complete=False, changed={})
    return staged, instance, promotion, binding, receipts["1"], oracle


def publish(geode, reader, staged, winner, promotion, binding):
    with proof_worker() as (_, channel):
        answer = publish_when_ready(channel, dict(reader=reader, staged=staged, winner=winner,
                                    promotion=promotion, binding=binding), geode, time.perf_counter())
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "attempts.json"
            channel.send(path)
            assert receive(channel) == "archived"
            attempts = json.loads(path.read_text())
    return answer, attempts


def run(runtime):
    reader = build_reader(PG_BIN)
    with ExitStack() as stack:
        seed = stack.enter_context(PostgresLab(PG_BIN, runtime / "seed"))
        with seed.connect("primary") as c:
            c.execute("CREATE TABLE items(id int PRIMARY KEY,value text NOT NULL)")
            c.execute("CREATE TABLE markers(note text)")
            c.execute("INSERT INTO items VALUES (1,'start')")
            c.execute("VACUUM (FREEZE, ANALYZE) items")
        seed._stop("primary", "fast")
        histories = {}
        for label, value in (("A", "alpha"), ("B", "bravo")):
            lab = stack.enter_context(copy_source(seed.primary_dir, runtime / label))
            histories[label] = history(lab, value)
        geode = stack.enter_context(GeodeCluster(GEODE_HOME, runtime / "geode"))
        a, b = histories["A"], histories["B"]
        raw = {}
        for label, (stage, winner, promotion, binding, receipt, oracle) in histories.items():
            identity = asdict(winner)
            identity["data_dir"] = Path(identity["data_dir"]).relative_to(runtime.resolve()).as_posix()
            raw[label] = dict(instance=identity, promotion=promotion, receipt=receipt, oracle=oracle,
                              summaries=[dict(timeline=s.timeline, start=s.start, end=s.end,
                                              changed_pages=sorted(s.changed_pages), relation_limit=s.relation_limit)
                                         for s in stage.summaries], binding=binding)
        assert a[1].system_identifier == b[1].system_identifier and a[1] != b[1]
        assert a[4]["relation"] == b[4]["relation"] and a[4]["block"] == b[4]["block"]
        assert a[0].origin != b[0].origin and a[5] == "alpha" and b[5] == "bravo"
        for field in ("origin_tli", "target_tli", "fork_lsn", "replay_end", "ancestor_end"):
            assert a[2][field] == b[2][field], (field, a[2], b[2])
        assert a[2]["ancestor_end"] == a[2]["fork_lsn"] == a[2]["replay_end"]
        assert a[3]["floor"] == b[3]["floor"] and a[0].summaries == b[0].summaries
        assert b[3]["floor"] <= a[4]["lo"] <= a[4]["hi"] <= b[2]["replay_end"]
        assert all(a[4][k] == b[4][k] for k in ("lo", "hi", "xmax", "block"))
        assert a[4]["xmax"] == 0 and a[0].summaries[-1].end < a[2]["ancestor_end"]
        assert geode.put({"1": a[4]})
        # The fresh epoch has no active proof. The normal publisher must keep it that way.
        mismatch, errors = publish(geode, reader, a[0], b[1], b[2], b[3])
        # Only the process/directory differs from A's previously enrolled source.
        different_instance, _ = publish(geode, reader, a[0], b[1], b[2], a[3])
        # B's enrolled process agrees, but the attached receipt namespace differs.
        different_origin, _ = publish(geode, reader, b[0], b[1], b[2], a[3])
        assert all(item["published_s"] is None and not item["proof"]["complete"]
                   for item in (different_instance, different_origin))
        owner_unpublished = geode.query(["1"], b[3]["epoch"])["1"]
        assert not mismatch["proof"]["complete"] and mismatch["published_s"] is None
        assert not owner_unpublished["certified"] and owner_unpublished["value"] is None
        matched, reads = publish(geode, reader, b[0], b[1], b[2], b[3])
        assert matched["route"] == "staged" and matched["published_s"] is not None
        tail = reads[-1]["capture"]
        assert tail["floor"] == a[0].summaries[-1].end and tail["end"] == b[2]["ancestor_end"]
        assert tail["records"][-1]["end"] == tail["end"]
        owner_mismatch = geode.query(["1"], b[3]["epoch"])["1"]
        assert owner_mismatch["reason"] == "origin-mismatch" and owner_mismatch["value"] is None
        assert geode.put({"1": b[4]}, expected_epoch=b[3]["epoch"])
        owner_match = geode.query(["1"], b[3]["epoch"])["1"]
        assert owner_match["certified"] and owner_match["value"] == b[5], (owner_match, matched, raw)
        own_a, reads_a = publish(geode, reader, a[0], a[1], a[2], a[3] | {"epoch": 2})
        assert own_a["published_s"] is not None and own_a["route"] == "staged"
        assert geode.put({"1": a[4]}, expected_epoch=2)
        answer_a = geode.query(["1"], 2)["1"]
        assert answer_a["certified"] and answer_a["value"] == a[5]
        assert reads_a[-1]["capture"]["floor"] == tail["floor"]
        assert reads_a[-1]["capture"]["end"] == tail["end"]
        return dict(histories=raw, mismatch=mismatch, errors=errors, owner_unpublished=owner_unpublished,
                    different_instance=different_instance, different_origin=different_origin,
                    matched_a=own_a, owner_match_a=answer_a, tail_a=reads_a[-1]["capture"],
                    matched=matched, tail=tail, owner_mismatch=owner_mismatch, owner_match=owner_match)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("choose a fresh output file")
    args.output.parent.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(prefix="managed-history-") as temp:
        result = run(Path(temp))
    write_json(args.output, result)
    print(args.output)


if __name__ == "__main__":
    main()
