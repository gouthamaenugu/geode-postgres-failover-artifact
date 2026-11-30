"""Exercise the live guarded-page route across a surviving cross-block key update."""
from concurrent.futures import Future
import hashlib
import json
from pathlib import Path
import time

from challenge_page import PageReads, PageService, hold_fence, page_stage, page_winner, publish_page
from geode_lab import GeodeCluster
from native_admission_checks import source_state
from pg_lab import PostgresLab, flush_lsn
from study import GEODE_HOME, PG_BIN, current_projection, new_run, write_json


def audit(report):
    stable, old, new = (report["rows"][k] for k in ("1", "17", "117"))
    assert report["verified"] and report["published"] and report["promotion"]["ancestor_end"] == report["cut"]
    assert old["origin_block"] != new["winner_block"]
    assert old["raw_xmax"] == stable["raw_xmax"] == 0
    assert old["page_end"] > old["lower"] and 0 < stable["page_end"] <= stable["lower"]
    assert [r["route"] for r in (stable, old, new)] == ["certified", "source", "source"]
    for r in (stable, old, new):
        assert r["returned_digest"] == r["sql_digest"]
    assert old["sql_digest"] is None and stable["sql_digest"] != new["sql_digest"]


def digest(value):
    return None if value is None else hashlib.sha256(value.encode()).hexdigest()


def main():
    run = new_run("guarded-page-move")
    with GeodeCluster(GEODE_HOME, run/"runtime"/"geode") as cluster, PostgresLab(PG_BIN, run/"runtime"/"pg") as lab:
        with lab.connect("primary") as primary:
            primary.execute("CREATE EXTENSION IF NOT EXISTS pageinspect")
        floor, receipts = source_state(lab, cluster)
        old = receipts["17"]
        with lab.connect("standby") as replica:
            stage = page_stage(replica, lab, old["origin"], old["relation"], floor)
        lab.stop_primary()
        promotion = lab.promote()
        binding = dict(epoch=1, relation=old["relation"], origin=old["origin"], floor=floor,
                       replay_end=promotion["ancestor_end"], complete=False, changed={})
        with hold_fence(lab) as holder, lab.connect("standby") as winner:
            witness = page_winner(winner, lab, promotion, binding, stage, holder)
            start = time.perf_counter()
            future = Future()
            publication = publish_page(cluster, binding, witness, start)
            future.set_result(publication)
            keys = ["1","17","117"]
            reads = PageReads(winner, binding)
            answers = PageService(cluster, reads, binding, future, start).resolve(keys)
            oracle = current_projection(winner, keys)
            blocks = dict(winner.execute("SELECT id,(ctid::text::point)[0]::int FROM items WHERE id IN (1,17,117)"))
            rows = {}
            for key in keys:
                row = dict(route=answers[key][1], returned_digest=digest(answers[key][0]),
                           sql_digest=digest(oracle[key]), winner_block=blocks.get(int(key)))
                if key in receipts:
                    receipt = receipts[key]
                    row.update(origin_block=receipt["block"], raw_xmax=receipt["xmax"],
                               lower=receipt["lo"], upper=receipt["hi"], page_end=reads.page_lsns[receipt["block"]])
                rows[key] = row
            report = dict(verified=witness["verified"],published=publication["published_s"] is not None,
                          promotion=promotion, cut=binding["replay_end"],rows=rows)
            audit(report)
            write_json(run/"checks.json", report)
            print(run/"checks.json")


if __name__ == "__main__":
    main()
