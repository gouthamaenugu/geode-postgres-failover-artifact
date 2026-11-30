"""Paired local recovery measurements with a fixed offered-read trace."""

import argparse
from dataclasses import asdict, dataclass
import csv
from itertools import permutations
import json
from pathlib import Path
import random
import statistics
import time

from geode_lab import GeodeCluster
from pg_lab import PostgresLab, flush_lsn, lsn_int, read_receipt_batch, scalar
from study import (
    GEODE_HOME, PG_BIN, capture_with_summaries, current_projection, new_run, write_json,
)


@dataclass(frozen=True)
class Protocol:
    rows: int = 2048
    offers_per_second: int = 2000
    window_s: float = 1.0
    deadline_s: float = 0.075
    batch_size: int = 32
    minimum_gain: float = 0.05
    maximum_extra_write_s: float = 0.010


@dataclass(frozen=True)
class Offer:
    key: str
    offset_s: float


def make_trace(protocol: Protocol, seed: int) -> list[Offer]:
    rng = random.Random(seed)
    hot = list(range(1, 3 * protocol.rows // 4 + 1))
    count = round(protocol.window_s * protocol.offers_per_second)
    return [
        Offer(str(hot[index]) if index < len(hot) else str(rng.choice(hot)),
              index / protocol.offers_per_second)
        for index in range(count)
    ]


def settle_table(lab: PostgresLab, protocol: Protocol, workload: str):
    with lab.connect("primary") as conn:
        conn.execute("CREATE TABLE items (id integer PRIMARY KEY, value text NOT NULL) WITH (fillfactor=80)")
        conn.execute("ALTER TABLE items ALTER COLUMN value SET STORAGE PLAIN")
        conn.execute("CREATE TABLE markers (note text NOT NULL)")
        conn.execute("CREATE TABLE write_probe (note text PRIMARY KEY)")
        conn.execute(
            "INSERT INTO items SELECT i, lpad(i::text, 8, '0') || repeat('a', 512) "
            "FROM generate_series(1, %s) AS i", (protocol.rows,),
        )
        conn.execute("VACUUM (FREEZE, ANALYZE) items")
        conn.execute("CHECKPOINT")
    lab.start_standby()

    with lab.connect("primary") as conn:
        conn.execute("INSERT INTO markers VALUES ('receipt floor')")
        floor = flush_lsn(conn)
        lab.wait_replay(floor)
        keys = list(range(1, 3 * protocol.rows // 4 + 1))
        plain_start = time.perf_counter()
        conn.execute("SELECT id, value FROM items WHERE id = ANY(%s)", (keys,)).fetchall()
        plain_s = time.perf_counter() - plain_start
        fill_start = time.perf_counter()
        receipts = read_receipt_batch(conn, keys, origin="old")
        fill_s = time.perf_counter() - fill_start
        if len(receipts) != len(keys):
            raise RuntimeError("Pre-fault resident set is incomplete")
        if workload == "shared-page":
            conn.execute(
                "UPDATE items SET value = overlay(value placing 'z' FROM 12 FOR 1) "
                "WHERE mod(id, 23) = 0 AND id <= %s", (keys[-1],),
            )
        else:
            conn.execute(
                "UPDATE items SET value = overlay(value placing 'z' FROM 12 FOR 1) WHERE id > %s",
                (keys[-1] + 64,),
            )
        conn.execute("CHECKPOINT")
        conn.execute("INSERT INTO markers VALUES ('final replay fence')")
        lab.wait_replay(flush_lsn(conn))
    return receipts, floor, plain_s, fill_s


def page_headers(conn, blocks: list[int]) -> dict[str, int]:
    if not blocks:
        return {}
    rows = conn.execute(
        """
        SELECT block, (page_header(get_raw_page('items', block))).lsn
          FROM unnest(%s::bigint[]) AS bounds(block)
        """,
        (blocks,),
    )
    return {str(block): lsn_int(lsn) for block, lsn in rows}


def relation_identity(conn) -> str:
    return scalar(conn, """
        SELECT concat_ws('/', COALESCE(NULLIF(c.reltablespace, 0), d.dattablespace),
                         d.oid, pg_relation_filenode(c.oid))
          FROM pg_class c CROSS JOIN pg_database d
         WHERE c.oid = 'items'::regclass AND d.datname = current_database()
        """)


def drive_trace(geode, conn, *, arm: str, epoch: int, offers: list[Offer],
                protocol: Protocol, started: float):
    observations = []
    memo: dict[str, str | None] = {}
    fallback_queries = 0
    fallback_rows = 0
    region_queries = 0
    next_offer = 0
    while next_offer < len(offers):
        now = time.perf_counter() - started
        if now < offers[next_offer].offset_s:
            time.sleep(min(0.001, offers[next_offer].offset_s - now))
            continue
        # Account for requests whose deadlines passed before the new
        # route could begin serving them.
        if now > offers[next_offer].offset_s + protocol.deadline_s:
            offer = offers[next_offer]
            observations.append((offer.key, offer.offset_s, None, None, "deadline-before-service"))
            next_offer += 1
            continue
        batch = []
        while next_offer < len(offers) and len(batch) < protocol.batch_size:
            offer = offers[next_offer]
            if offer.offset_s > now or offer.offset_s + protocol.deadline_s < now:
                break
            batch.append(offer)
            next_offer += 1
        keys = list(dict.fromkeys(offer.key for offer in batch))
        uncached = [key for key in keys if key not in memo]
        values = {key: memo[key] for key in keys if key in memo}
        labels = dict.fromkeys(values, "earlier-revalidation")
        misses = uncached
        if uncached and arm != "row":
            guard = geode.query(uncached, epoch)
            region_queries += 1
            misses = []
            for key in uncached:
                if guard[key]["certified"]:
                    values[key] = guard[key]["value"]
                    labels[key] = "certified"
                else:
                    misses.append(key)
        if misses:
            refreshed = current_projection(conn, misses)
            fallback_queries += 1
            fallback_rows += len(misses)
            values.update(refreshed)
            memo.update(refreshed)
            labels.update(dict.fromkeys(refreshed, "source-revalidation"))
        completed = time.perf_counter() - started
        observations.extend(
            (offer.key, offer.offset_s, completed, values[offer.key], labels[offer.key])
            for offer in batch
        )
    return observations, {
        "source_revalidation_queries": fallback_queries,
        "source_revalidation_keys": fallback_rows,
        "region_queries": region_queries,
    }


def run_episode(geode, *, protocol: Protocol, arm: str, workload: str, offers: list[Offer],
                epoch: int, run: Path, write_trial: bool = False) -> dict:
    run.mkdir()
    with PostgresLab(PG_BIN, run / "runtime") as lab:
        receipts, floor, plain_fill_s, bracket_fill_s = settle_table(lab, protocol, workload)
        relation = next(iter(receipts.values()))["relation"]
        if any(item["relation"] != relation for item in receipts.values()):
            raise RuntimeError("Unexpected relation identity change at fill")
        blocks = sorted({item["block"] for item in receipts.values()})
        geode.put(receipts)

        # Match the pre-fault standby preparation opportunity. Reuse any
        # staged proof only if its exact observed cut survives promotion.
        pre_cut = lab.isolate_standby()
        prepare_start = time.perf_counter()
        pre_pages: dict[str, int] = {}
        candidate = None
        if arm == "summary":
            with lab.connect("standby") as standby:
                candidate, capture = capture_with_summaries(
                    standby, origin="old", relation=relation,
                    timeline=lab.origin_tli, floor=floor, cut=pre_cut,
                )
        elif arm == "page":
            with lab.connect("standby") as standby:
                pre_pages = page_headers(standby, blocks)
        prep_s = time.perf_counter() - prepare_start
        if arm == "summary":
            write_json(run / "wal-evidence.json", capture)
        with lab.connect("primary") as conn:
            conn.execute(
                "UPDATE items SET value = overlay(value placing 'x' FROM 14 FOR 1) WHERE id = 1"
            )
            conn.execute("INSERT INTO markers VALUES ('old branch only')")
        started = time.perf_counter()
        lab.stop_primary()
        primary_down_s = time.perf_counter() - started
        promotion = lab.promote()
        promoted_s = time.perf_counter() - started

        with lab.connect("standby") as winner:
            cut = promotion["ancestor_end"]
            winner_relation = relation_identity(winner)
            matched = cut == pre_cut and winner_relation == relation
            fallback_page_probes = 0
            if candidate is not None:
                proof = candidate.proof_for(
                    epoch=epoch, surviving_timeline=promotion["origin_tli"],
                    replay_end=cut, fork_lsn=promotion["fork_lsn"], relation=winner_relation,
                )
            else:
                if arm == "page" and not matched:
                    pre_pages = page_headers(winner, blocks) if winner_relation == relation else {}
                    fallback_page_probes = len(pre_pages)
                proof = {
                    "epoch": epoch, "origin": "old", "relation": relation, "floor": floor,
                    "replay_end": cut, "complete": (
                        arm == "page" and winner_relation == relation and len(pre_pages) == len(blocks)
                    ),
                    "changed": pre_pages,
                }
            geode.install(proof)
            ready_s = time.perf_counter() - started
            metrics = {
                "arm": arm, "workload": workload, "offered": len(offers),
                "primary_down_s": primary_down_s, "promoted_s": promoted_s, "ready_s": ready_s,
                "preparation_s": prep_s, "plain_fill_s": plain_fill_s, "bracket_fill_s": bracket_fill_s,
                "resident_keys": len(receipts), "resident_pages": len(blocks),
                "standby_page_probes": len(blocks) if arm == "page" else 0,
                "promoted_page_probes": fallback_page_probes,
                "verified_cut_matches_preparation": matched,
                "proof_complete": proof["complete"],
                "summary_files": candidate.summary_count if candidate else 0,
                "tail_bytes": candidate.tail_bytes if candidate else 0,
                "promotion": promotion,
            }
            if write_trial:
                # This first client write was offered at the fault. Only
                # the promoted and published route may execute it.
                winner.execute("SET synchronous_commit = on")
                winner.execute("INSERT INTO write_probe VALUES ('client offered at failure')")
                metrics["write_ack_s"] = time.perf_counter() - started
                metrics["write_readback"] = scalar(winner, "SELECT count(*) FROM write_probe") == 1
            else:
                observations, counters = drive_trace(
                    geode, winner, arm=arm, epoch=epoch, offers=offers, protocol=protocol, started=started,
                )
                # The correctness oracle runs after timed requests.
                oracle = current_projection(winner, sorted({offer.key for offer in offers}))
                metrics.update(counters)
                metrics["wrong"] = sum(
                    finish is not None and oracle[key] != value
                    for key, _, finish, value, _ in observations
                )
                metrics["on_time"] = sum(
                    finish is not None and finish <= offset + protocol.deadline_s and value == oracle[key]
                    for key, offset, finish, value, _ in observations
                )
                metrics["on_time_fraction"] = metrics["on_time"] / len(offers)
                metrics["deadline_before_service"] = sum(finish is None for _, _, finish, _, _ in observations)
                metrics["certified_responses"] = sum(label == "certified" for *_, label in observations)
                write_json(run / "sql-oracle.json", oracle)
                with (run / "offered-reads.csv").open("w", newline="") as stream:
                    writer = csv.writer(stream)
                    writer.writerow(["key", "arrived_s", "completed_s", "path", "value_json", "exact_answer"])
                    for key, offset, completed, value, label in observations:
                        writer.writerow([key, offset, completed, label,
                                         None if completed is None else json.dumps(value),
                                         None if completed is None else value == oracle[key]])
    write_json(run / "metrics.json", metrics)
    print(run.name, {key: metrics[key] for key in
                     ("ready_s", "summary_files", "proof_complete", "wrong", "on_time_fraction", "write_ack_s")
                     if key in metrics}, flush=True)
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=6)
    parser.add_argument("--instrumentation-only", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.repeats <= 6 or (args.repeats < 3 and not args.instrumentation_only):
        parser.error("Use 3–6 paired episodes per arm for the decision, or --instrumentation-only")
    run = new_run("pilot")
    print(f"Evidence directory: {run}", flush=True)
    protocol = Protocol()
    arms = ("summary", "page", "row")
    document = {
        "settings": asdict(protocol), "repeats": args.repeats,
        "versions": {"postgres": "18.7", "geode": "2.0.3"},
        "scope": "local, asynchronously promoted stock processes and synthetic tables",
        "instrumentation_only": args.instrumentation_only,
        "primary_workload": "stable", "adverse_workload": "shared-page",
        "comparison": "strongest of prepared page-header proof and demand-batched fresh SQL",
        "calibration": "cal-page and cal-row use the same fixed load and are excluded",
        "primary_statistic": "absolute difference in on-time correct fraction by paired episode",
        "qualitative_change_from_prior_run": "Serialize answers and SQL oracle after timing for independent rescoring",
        "advance": "mean gain of at least five percentage points over each control in the stable "
                   "workload with gain in a majority of pairs, zero wrong answers and durable write probe",
    }
    with GeodeCluster(GEODE_HOME, run / "runtime") as geode:
        epoch = 0
        calibration = []
        for arm in ("page", "row"):
            epoch += 1
            calibration.append(run_episode(
                geode, protocol=protocol, arm=arm, workload="stable",
                offers=make_trace(protocol, 47), epoch=epoch, run=run / ("cal-" + arm),
            ))
        if any(item["wrong"] != 0 or item["on_time_fraction"] < 0.25 for item in calibration):
            raise RuntimeError("Controls-only calibration failed; retain artifacts and inspect the protocol")
        write_json(run / "frozen-protocol.json", document)
        performance = []
        for workload in ("stable", "shared-page"):
            for index, order in enumerate(permutations(arms)):
                if index == args.repeats:
                    break
                offers = make_trace(protocol, 921 + index)
                for arm in order:
                    epoch += 1
                    record = run_episode(
                        geode, protocol=protocol, arm=arm, workload=workload, offers=offers,
                        epoch=epoch, run=run / f"{workload}-{index + 1}-{arm}",
                    )
                    performance.append({**record, "episode": index + 1})
        writes = []
        for arm in arms:
            epoch += 1
            writes.append(run_episode(
                geode, protocol=protocol, arm=arm, workload="stable", offers=[],
                epoch=epoch, run=run / ("write-" + arm), write_trial=True,
            ))

    differences = {}
    for workload in ("stable", "shared-page"):
        rows = {(item["episode"], item["arm"]): item for item in performance
                if item["workload"] == workload}
        differences[workload] = {
            arm: [
                rows[(index, "summary")]["on_time_fraction"] - rows[(index, arm)]["on_time_fraction"]
                for index in range(1, args.repeats + 1)
            ]
            for arm in ("page", "row")
        }
    read_win = all(
        statistics.mean(values) >= protocol.minimum_gain
        and sum(gain > 0 for gain in values) > len(values) / 2
        for values in differences["stable"].values()
    )
    measured = [item for item in performance if item["arm"] == "summary"]
    decisive_measurement = all(item["proof_complete"] and item["summary_files"] > 0 for item in measured)
    write_acks = {item["arm"]: item["write_ack_s"] for item in writes}
    write_ok = all(item["write_readback"] for item in writes) and (
        write_acks["summary"] <= min(write_acks["page"], write_acks["row"]) + protocol.maximum_extra_write_s
    )
    correct = all(item["wrong"] == 0 for item in performance)
    if args.instrumentation_only:
        decision = "instrumentation only"
    elif read_win and decisive_measurement and write_ok and correct:
        decision = "advance"
    else:
        decision = "pilot gate unmet"
    result = {
        "decision": decision, "performance": performance, "writes": writes,
        "paired_gains": differences, "correct": correct,
        "read_threshold_met": read_win, "write_check_met": write_ok,
        "all_candidate_episodes_with_complete_stock_summaries": decisive_measurement,
    }
    write_json(run / "result.json", result)
    print(f"{decision}: {run / 'result.json'}", flush=True)


if __name__ == "__main__":
    main()
