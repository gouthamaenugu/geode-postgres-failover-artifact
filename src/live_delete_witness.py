"""Reproduce a stale page-only result using the live-primary receipt path."""

from evidence import prepare_evidence
from geode_lab import GeodeCluster
from pg_lab import PostgresLab, flush_lsn, lsn_text, read_receipt, read_survivor_wal, scalar
from study import GEODE_HOME, PG_BIN, current_projection, exact_tail, new_run, write_json


KEY = "2"
OLD_VALUE = "visible-before-delete"


def establish_history(lab: PostgresLab, geode: GeodeCluster):
    with lab.connect("primary") as primary:
        version = scalar(primary, "SHOW server_version")
        if scalar(primary, "SHOW server_version_num") != "180007":
            raise RuntimeError(f"The witness requires PostgreSQL 18.7, found {version}")
        primary.execute("CREATE TABLE items (id integer PRIMARY KEY, value text NOT NULL)")
        primary.execute("CREATE TABLE markers (label text NOT NULL)")
        primary.execute("INSERT INTO items VALUES (%s, %s)", (int(KEY), OLD_VALUE))
        primary.execute("VACUUM (FREEZE, ANALYZE) items")
        primary.execute("CHECKPOINT")

    lab.start_standby()
    with lab.connect("primary") as primary:
        primary.execute("INSERT INTO markers VALUES ('receipt evidence floor')")
        floor = flush_lsn(primary)
        with lab.connect("primary", autocommit=False) as deleting:
            deleting.execute("DELETE FROM items WHERE id = %s", (int(KEY),))
            xid = int(scalar(deleting, "SELECT pg_current_xact_id()::text"))
            primary.execute("INSERT INTO markers VALUES ('heap edit before primary read')")
            lab.wait_replay(flush_lsn(primary))

            # The writer stays open while the ordinary cache receipt is acquired.
            if scalar(primary, "SELECT pg_is_in_recovery()"):
                raise RuntimeError("The fill connection is not the primary")
            receipt = read_receipt(primary, KEY)
            if receipt["value"] != OLD_VALUE or receipt["xmax"] != xid:
                raise RuntimeError("The independent read did not observe the pending delete")
            if not geode.put({KEY: receipt}):
                raise RuntimeError("The live receipt did not populate the cache")
            deleting.commit()

        primary.execute("INSERT INTO markers VALUES ('delete commit before promotion')")
        lab.wait_replay(flush_lsn(primary))
    return version, floor, xid, receipt


def validate_history(wal: dict, receipt: dict, xid: int):
    edits, = (
        record for record in wal["records"]
        if record["xid"] == xid and record["type"] == "DELETE"
    )
    commit, = (
        record for record in wal["records"]
        if record["xid"] == xid and record["type"] == "COMMIT"
    )
    page_records = [
        block for block in wal["blocks"] if
        block["relation"] == receipt["relation"]
        and block["block"] == receipt["block"]
        and block["fork"] == 0
    ]
    if not (
        wal["floor"] < edits["end"] <= receipt["lo"] <= receipt["hi"]
        <= commit["start"] < commit["end"] <= wal["end"]
        and any(block["start"] == edits["start"] for block in page_records)
        and all(block["end"] <= receipt["lo"] for block in page_records)
        and all(block["start"] != commit["start"] for block in wal["blocks"])
    ):
        raise RuntimeError("The surviving WAL does not isolate the visibility-only transition")
    return edits, commit, page_records


def main() -> None:
    run = new_run("live-delete-witness")
    print(f"Evidence directory: {run}", flush=True)
    with (
        GeodeCluster(GEODE_HOME, run / "runtime" / "geode") as geode,
        PostgresLab(PG_BIN, run / "runtime" / "postgres") as lab,
    ):
        version, floor, xid, receipt = establish_history(lab, geode)
        cut = lab.isolate_standby()
        lab.stop_primary()
        with lab.connect("standby") as standby:
            wal = read_survivor_wal(standby, floor, cut)
        promotion = lab.promote()
        if not cut == promotion["replay_end"] == promotion["fork_lsn"]:
            raise RuntimeError("The promoted cut differs from the inspected survivor")
        heap_delete, delete_commit, page_records = validate_history(wal, receipt, xid)

        timeline = promotion["origin_tli"]
        evidence = prepare_evidence(
            origin=receipt["origin"], relation=receipt["relation"], timeline=timeline,
            floor=floor, cut=cut, summaries=[], tail=exact_tail(wal, receipt["relation"], timeline),
        )
        proof = evidence.proof_for(
            epoch=1, surviving_timeline=timeline, replay_end=cut,
            fork_lsn=promotion["fork_lsn"], relation=receipt["relation"],
        )
        geode.install(proof)
        page_only = geode.query([KEY], 1, mode="page-only")[KEY]
        guarded = geode.query([KEY], 1)[KEY]
        with lab.connect("standby") as winner:
            fallback = current_projection(winner, [KEY])[KEY]
            oracle = scalar(winner, "SELECT NOT EXISTS (SELECT FROM items WHERE id = %s)", (int(KEY),))

        if not (
            proof["complete"] and page_only["certified"] and page_only["value"] == OLD_VALUE
            and not guarded["certified"] and guarded["reason"] == "pending-visibility"
            and fallback is None and oracle
        ):
            raise RuntimeError("The guarded and page-only routes did not discriminate the case")

    (run / "timeline.history").write_text(promotion["history"])
    write_json(run / "live-delete-witness.json", {
        "postgres_version": version,
        "geode_distribution": GEODE_HOME.name,
        "key": KEY,
        "capture": "live-primary",
        "delete_xid": xid,
        "receipt": receipt,
        "heap_delete": heap_delete,
        "delete_commit": delete_commit,
        "watched_page_records": page_records,
        "wal": wal,
        "promotion": promotion,
        "proof": proof,
        "page_only": page_only,
        "guarded": guarded,
        "fallback_value": fallback,
        "winner_row_absent": oracle,
    })
    print(
        f"Live receipt [{lsn_text(receipt['lo'])}, {lsn_text(receipt['hi'])}], "
        f"delete commit at {lsn_text(delete_commit['start'])}, cut {lsn_text(cut)}. "
        "The page-only route returned the deleted value. Guarded SQL returned absence."
    )


if __name__ == "__main__":
    main()
