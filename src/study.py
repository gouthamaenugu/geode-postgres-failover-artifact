"""Shared capture and recovery controls for the local Geode study."""

from datetime import datetime, timezone
import json
from pathlib import Path

from evidence import ExactTail, PreparedEvidence, Summary, prepare_evidence, summary_prefix
from pg_lab import read_survivor_wal, read_wal_summaries

PROJECT = Path(__file__).resolve().parents[1]
PG_BIN = PROJECT / ".tools" / "pg18" / "bin"
GEODE_HOME = PROJECT / ".tools" / "apache-geode-2.0.3"


def new_run(group: str) -> Path:
    label = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    path = PROJECT / "results" / group / label
    path.mkdir(parents=True)
    return path


def write_json(path: Path, content) -> None:
    path.write_text(json.dumps(content, indent=2, sort_keys=True) + "\n")


def summaries_for(rows: list[dict], relation: str) -> list[Summary]:
    summaries = []
    for row in rows:
        contents = [
            entry for entry in row["contents"]
            if entry["relation"] == relation and entry["fork"] == 0
        ]
        summaries.append(Summary(
            timeline=row["tli"],
            start=row["start"],
            end=row["end"],
            changed_pages=frozenset(entry["block"] for entry in contents if not entry["is_limit"]),
            relation_limit=any(entry["is_limit"] for entry in contents),
        ))
    return summaries


def exact_tail(capture: dict, relation: str, timeline: int) -> ExactTail:
    last_change: dict[int, int] = {}
    for block in capture["blocks"]:
        if block["relation"] == relation and block["fork"] == 0:
            last_change[block["block"]] = max(last_change.get(block["block"], 0), block["end"])
    # The study also freezes DDL. Treat ambiguous file lifecycle activity
    # conservatively when an exact range includes it.
    lifecycle = {"database", "storage", "tablespace", "relmap"}
    relation_limit = any(record["rmgr"].lower() in lifecycle for record in capture["records"])
    return ExactTail(timeline, capture["floor"], capture["end"], last_change, relation_limit)


def capture_with_summaries(
    conn, *, origin: str, relation: str, timeline: int, floor: int, cut: int
) -> tuple[PreparedEvidence, dict]:
    raw_summaries = read_wal_summaries(conn, relation)
    summaries = summaries_for(raw_summaries, relation)
    prefix = summary_prefix(summaries, timeline, floor, cut)
    tail_start = prefix[-1].end if prefix else floor
    wal = read_survivor_wal(conn, tail_start, cut)
    evidence = prepare_evidence(
        origin=origin, relation=relation, timeline=timeline, floor=floor, cut=cut,
        summaries=prefix, tail=exact_tail(wal, relation, timeline),
    )
    return evidence, {
        "summaries": raw_summaries,
        "selected": [[item.timeline, item.start, item.end] for item in prefix],
        "tail": wal,
    }


def current_projection(conn, keys: list[str]) -> dict[str, str | None]:
    if not keys:
        return {}
    rows = conn.execute(
        "SELECT id, value FROM items WHERE id = ANY(%s)", ([int(key) for key in keys],)
    ).fetchall()
    values = dict.fromkeys(keys)
    values.update((str(key), value) for key, value in rows)
    return values
