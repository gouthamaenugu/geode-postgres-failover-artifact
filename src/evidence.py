"""Assemble conservative page-change evidence for one admitted origin timeline."""

from dataclasses import dataclass, field
from typing import Iterable


@dataclass(frozen=True)
class Summary:
    timeline: int
    start: int
    end: int
    changed_pages: frozenset[int]
    relation_limit: bool = False


@dataclass(frozen=True)
class ExactTail:
    """The verified output of the survivor's WAL reader for a closed interval."""

    timeline: int
    start: int
    end: int
    last_change: dict[int, int] = field(default_factory=dict)
    relation_limit: bool = False
    complete: bool = True


@dataclass(frozen=True)
class PreparedEvidence:
    origin: str
    relation: str
    timeline: int
    floor: int
    cut: int
    last_change: dict[int, int]
    complete: bool
    summary_count: int
    tail_bytes: int

    def proof_for(
        self, *, epoch: int, surviving_timeline: int, replay_end: int,
        fork_lsn: int, relation: str
    ) -> dict:
        # The initial study permits one managed promotion along this origin.
        # A precomputed index ends at a real completed record on the survivor.
        # If promotion applied more WAL, the evidence has a gap.
        covers_winner = (
            self.complete
            and surviving_timeline == self.timeline
            and replay_end == self.cut
            and fork_lsn >= replay_end
            and relation == self.relation
        )
        return {
            "epoch": epoch,
            "origin": self.origin,
            "relation": self.relation,
            "floor": self.floor,
            "replay_end": replay_end,
            "complete": covers_winner,
            "changed": {str(block): end for block, end in self.last_change.items()},
        }


def summary_prefix(
    summaries: Iterable[Summary], timeline: int, floor: int, cut: int
) -> list[Summary]:
    """Return a contiguous prefix of closed, whole summary files."""
    candidates = sorted(
        (
            summary
            for summary in summaries
            if summary.timeline == timeline
            and summary.start < summary.end <= cut
            and summary.end > floor
        ),
        key=lambda summary: (summary.start, summary.end),
    )
    chosen = []
    frontier = floor
    for summary in candidates:
        if summary.start > frontier:
            break
        if summary.end > frontier:
            chosen.append(summary)
            frontier = summary.end
    return chosen


def prepare_evidence(
    *, origin: str, relation: str, timeline: int, floor: int, cut: int,
    summaries: Iterable[Summary], tail: ExactTail,
) -> PreparedEvidence:
    if not 0 < floor <= cut:
        raise ValueError("Need nonempty lineage coordinates in replay order")

    selected = summary_prefix(summaries, timeline, floor, cut)
    frontier = selected[-1].end if selected else floor
    last_change: dict[int, int] = {}
    limits = False
    for summary in selected:
        limits |= summary.relation_limit
        for block in summary.changed_pages:
            last_change[block] = max(last_change.get(block, 0), summary.end)

    complete = (
        tail.complete and tail.timeline == timeline and tail.start == frontier
        and tail.end == cut and not (limits or tail.relation_limit)
        and all(frontier <= end <= cut for end in tail.last_change.values())
    )
    for block, end in tail.last_change.items():
        last_change[block] = max(last_change.get(block, 0), end)
    return PreparedEvidence(
        origin=origin,
        relation=relation,
        timeline=timeline,
        floor=floor,
        cut=cut,
        last_change=last_change,
        complete=complete,
        summary_count=len(selected),
        tail_bytes=cut - frontier,
    )


def receipt_on_cut(receipt: dict, proof: dict) -> bool:
    """Shared provenance and visibility checks for physical-page controls."""
    return (
        receipt["origin"] == proof["origin"]
        and receipt["relation"] == proof["relation"]
        and proof["floor"] <= int(receipt["lo"]) <= int(receipt["hi"]) <= proof["replay_end"]
        and int(receipt["xmax"]) == 0
    )
