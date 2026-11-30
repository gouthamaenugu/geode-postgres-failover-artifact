"""Select a retained proof interval from record boundaries on one verified history."""


def choose_floor(previous, cut, max_span_bytes, boundaries):
    """Bound the logical span. Call only after verifying cut and boundary lineage.

    previous is the last published floor on this origin. The caller supplies
    verified record/summary ends, never a byte offset guessed from an LSN.
    The cut itself is a valid last resort, which can expire every receipt.
    """
    if not 0 < previous <= cut or max_span_bytes < 0:
        raise ValueError("Invalid floor, cut or byte budget")
    threshold = max(previous, cut - max_span_bytes)
    return min(point for point in (previous, *boundaries, cut)
               if threshold <= point <= cut)
