"""Exercise the eligibility rule during a real PostgreSQL/Geode failover."""

from dataclasses import replace

from evidence import Summary, prepare_evidence
from geode_lab import GeodeCluster
from pg_lab import PostgresLab, run_correctness_fixture
from study import GEODE_HOME, PG_BIN, current_projection, exact_tail, new_run, write_json


def main() -> None:
    run = new_run("correctness")
    print(f"Evidence directory: {run}", flush=True)
    keys = ["1", "2", "3", "4"]
    with GeodeCluster(GEODE_HOME, run / "runtime" / "geode") as geode:
        with PostgresLab(PG_BIN, run / "runtime" / "postgres") as lab:
            fixture = run_correctness_fixture(lab, run, before_promotion=geode.put)
            promotion = fixture["promotion"]
            timeline = promotion["origin_tli"]
            relation = fixture["receipts"]["1"]["relation"]
            floor = fixture["wal"]["floor"]
            cut = promotion["ancestor_end"]
            tail = exact_tail(fixture["wal"], relation, timeline)
            proof_source = prepare_evidence(
                origin="old", relation=relation, timeline=timeline, floor=floor, cut=cut,
                summaries=[], tail=tail,
            )
            arguments = dict(
                surviving_timeline=timeline, replay_end=cut,
                fork_lsn=promotion["fork_lsn"], relation=relation,
            )
            proof = proof_source.proof_for(epoch=1, **arguments)
            assert proof["complete"], proof
            geode.install(proof)
            guarded = geode.query(keys, 1)
            page_only = geode.query(keys, 1, mode="page-only")
            assert guarded["1"]["certified"] and guarded["1"]["value"] == fixture["oracle"]["1"]
            assert guarded["2"]["reason"] == "pending-visibility"
            assert guarded["3"]["reason"] == "changed-page"
            assert guarded["4"]["reason"] == "wal-range"
            assert page_only["2"]["certified"] and page_only["2"]["value"] != fixture["oracle"]["2"]

            with lab.connect("standby") as successor:
                missing = [key for key in keys if not guarded[key]["certified"]]
                fallback = current_projection(successor, missing)
            delivered = {
                key: guarded[key]["value"] if guarded[key]["certified"] else fallback[key]
                for key in keys
            }
            assert delivered == fixture["oracle"]

            incomplete = replace(proof_source, complete=False).proof_for(epoch=2, **arguments)
            geode.install(incomplete)
            gap = geode.query(["1"], 2)["1"]
            assert gap["reason"] == "incomplete-proof"

            # Unit-size injected boundaries, applied to the real networked path.
            abandoned = Summary(timeline, cut, cut + 8192, frozenset({0}), relation_limit=True)
            overrun_control = prepare_evidence(
                origin="old", relation=relation, timeline=timeline, floor=floor, cut=cut,
                summaries=[abandoned], tail=tail,
            )
            assert overrun_control == proof_source
            geode.install(overrun_control.proof_for(epoch=3, **arguments))
            excluded = geode.query(["1"], 3)["1"]
            assert excluded["certified"]
            original = fixture["receipts"]["1"]
            geode.put({"1": {**original, "hi": cut + 24}})
            header_gap = geode.query(["1"], 3)["1"]
            assert header_gap["reason"] == "wal-range"
            geode.put({"1": original})

            before_move = geode.query(["1"], 3)["1"]
            old_member = before_move["member"]

            def change_epoch_and_owner():
                geode.stop_member(old_member)
                geode.install(proof_source.proof_for(epoch=4, **arguments))

            late = geode.query(["1"], 3, before_delivery=change_epoch_and_owner)["1"]
            after_move = geode.query(["1"], 4)["1"]
            assert late["reason"] == "stale-epoch"
            assert after_move["certified"] and after_move["member"] != old_member
            assert after_move["value"] == fixture["oracle"]["1"]

    write_json(run / "geode-proof.json", {
        "path": "physical standby WAL and Geode 2.0.3 partitioned region",
        "fixture_file": "physical-fixture.json",
        "proof": proof,
        "certified_keys": [key for key in keys if guarded[key]["certified"]],
        "eligibility_reasons": {key: guarded[key]["reason"] for key in keys},
        "source_revalidations": missing,
        "all_equal_to_promoted_sql": delivered == fixture["oracle"],
        "page_only_control_served_deleted_row": page_only["2"]["certified"],
        "injected_controls": {
            "missing_evidence": gap["reason"],
            "excluded_summary_starting_at_fork": excluded["reason"],
            "upper_bound_above_replay": header_gap["reason"],
        },
        "actual_member_change": {
            "before": old_member,
            "stale_response": late["reason"],
            "after": after_move["member"],
        },
    })
    print(f"Correctness checks passed: {run / 'geode-proof.json'}", flush=True)


if __name__ == "__main__":
    main()
