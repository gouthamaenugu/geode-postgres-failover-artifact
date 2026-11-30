"""Historical hot-key ranking and exact SQL memo loading for one fenced cut."""

from collections import Counter
from collections.abc import Iterable, Sequence
import time

from scale_challenge import BULK_SQL
from scale_controls import RecoveryReads


HOT_SQL = "SELECT id, value FROM items WHERE id = ANY(%s) ORDER BY id"


def rank_hot_keys(history: Iterable[Iterable[str | int]], *, resident_keys: int) -> list[str]:
    """Rank the resident domain using only the supplied pre-fault traces."""
    frequencies = Counter(int(key) for trace in history for key in trace)
    if resident_keys < 1 or any(not 1 <= key <= resident_keys for key in frequencies):
        raise ValueError("History must use the declared resident key domain")
    return [str(key) for key in sorted(range(1, resident_keys + 1),
                                      key=lambda key: (-frequencies[key], key))]


def prefetch_exact(conn, reads: RecoveryReads, *, resident_keys: int,
                   hot_keys: Sequence[str | int] | None = None) -> dict:
    """Load a full or hot exact SQL memo before opening the recovery route.

    None chooses the full covering query. An empty hot frontier leaves the
    route entirely demand-driven. All requested keys, including keys that
    now have no row, are covered by the loaded memo. Unrequested keys on the
    hot route remain ordinary demand misses. The caller keeps the cut fenced
    and uses the same ready timestamp and deadline rules for every arm.
    """
    started = time.perf_counter()
    if resident_keys < 1:
        raise ValueError("The resident key domain must be nonempty")
    if hot_keys is None:
        domain = range(1, resident_keys + 1)
        statement = BULK_SQL
        rows = conn.execute(statement).fetchall()
    else:
        domain = sorted({int(key) for key in hot_keys})
        if domain and not 1 <= domain[0] <= domain[-1] <= resident_keys:
            raise ValueError("Prefetch keys must use the declared resident key domain")
        statement = HOT_SQL if domain else None
        rows = conn.execute(statement, (domain,)).fetchall() if domain else []

    memo = dict.fromkeys(str(key) for key in domain)
    memo.update((str(key), value) for key, value in rows)
    reads.row_values.update(memo)
    return {
        "prefetch_s": time.perf_counter() - started,
        "prefetched_domain_keys": len(domain),
        "prefetch_rows": len(rows),
        "prefetch_queries": int(statement is not None),
        "prefetch_sql": statement,
    }
