"""Check cut admission and summary/WAL seams against one retained native episode."""

import argparse
from dataclasses import replace
import json
from pathlib import Path
import subprocess

from cdc_comparison import exact_cut
from evidence import prepare_evidence
from scale_wal import build_reader
from study import PG_BIN, exact_tail, new_run, summaries_for, write_json


def check(episode):
    evidence = json.loads((episode / "physical.json").read_text())
    meta = json.loads((episode / "metrics.json").read_text())
    report = {}
    cut = exact_cut(meta["promotion"])
    for field in ("fork_lsn", "replay_end", "ancestor_end"):
        unequal = meta["promotion"] | {field: cut - 8}
        try:
            exact_cut(unequal)
        except RuntimeError:
            report[f"mismatched_{field}_rejected"] = True
        else:
            raise AssertionError(f"Accepted a mismatched {field}")

    proof = evidence["proof"]
    observed = evidence["tail"]
    floor = proof["floor"]
    timeline = observed["timeline"]
    relation = proof["relation"]
    summaries = summaries_for(evidence["summaries"], relation)
    tail = exact_tail(observed, relation, timeline)

    def join(prefix, suffix):
        return prepare_evidence(
            origin=proof["origin"], relation=relation, timeline=timeline, floor=floor,
            cut=cut, summaries=prefix, tail=suffix,
        )

    assembled = join(summaries, tail)
    if not assembled.complete or assembled.summary_count != 1:
        raise RuntimeError("Pick a retained episode that used one complete summary and a tail")
    summary = summaries[0]
    assert summary.end == tail.start
    assert observed["predecessor"]["end"] == summary.end
    assert observed["records"][0]["start"] == summary.end
    assert {str(k): v for k, v in assembled.last_change.items()} == proof["changed"]
    assert summary.changed_pages
    assert all(assembled.last_change[p] >= summary.end for p in summary.changed_pages)
    report["native_summary_to_tail_seam"] = {
        "summary_end": summary.end, "previous_record_end": observed["predecessor"]["end"],
        "first_record_start": observed["records"][0]["start"],
        "first_record_end": observed["records"][0]["end"], "last_record_end": cut,
        "summary_page_count": len(summary.changed_pages),
    }
    assert not join([], tail).complete
    assert not join(summaries, replace(tail, start=tail.start + 8)).complete
    assert not join(summaries, replace(tail, timeline=timeline + 1)).complete
    report["injected_seam_gap_and_wrong_timeline_rejected"] = True

    standby = episode / "runtime" / "standby"
    env = {"LC_ALL": "C"}
    control = subprocess.check_output(
        [PG_BIN / "pg_controldata", standby], text=True, env=env
    )
    fields = dict(line.split(":", 1) for line in control.splitlines() if ":" in line)
    identifier = int(fields["Database system identifier"])
    segment_size = int(fields["Bytes per WAL segment"])
    reader = build_reader(PG_BIN)

    def read(start, end):
        return subprocess.run(
            [reader, standby / "pg_wal", str(timeline), str(start), str(end),
             str(segment_size), str(identifier)],
            text=True, capture_output=True, timeout=20,
        )

    valid = read(tail.start, cut)
    assert valid.returncode == 0 and f"E\t{cut}\t" in valid.stdout
    for label, start, end, diagnostic in (
        ("clipped_nonnative_end", tail.start, cut - 1, "does not close"),
        ("floor_overlaps_record", observed["records"][0]["start"] + 1, cut,
         "overlaps the first old timeline record"),
    ):
        failed = read(start, end)
        if not failed.returncode or diagnostic not in failed.stderr:
            raise RuntimeError(f"Unexpected probe outcome {label}: {failed.returncode} {failed.stderr}")
        report[label] = {
            "start": start, "end": end, "exit": failed.returncode, "diagnostic": diagnostic,
        }
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("episode", type=Path)
    args = parser.parse_args()
    report = check(args.episode.resolve())
    run = new_run("boundary-checks")
    write_json(run / "checks.json", {"episode": args.episode.as_posix(), "checks": report})
    print(run / "checks.json")


if __name__ == "__main__":
    main()
