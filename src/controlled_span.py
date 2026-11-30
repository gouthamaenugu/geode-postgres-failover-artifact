"""Set a known post-edit summary boundary and grow an unrelated WAL tail."""
from time import monotonic, sleep

from managed_history import stage_managed
from pg_lab import flush_lsn, lsn_int

MIB = 1024**2


def prepare_span(lab, origin, relation, floor, target_mib):
    """Use on a dedicated synthetic fixture, before admission, with writers controlled."""
    if target_mib not in (4,16,32,64,160):
        raise ValueError("Unexpected study span")
    with lab.connect("primary") as source, lab.connect("standby") as standby:
        source.execute("CREATE TABLE span_padding (payload text NOT NULL)")
        source.execute("ALTER TABLE span_padding ALTER COLUMN payload SET STORAGE PLAIN")
        source.execute("INSERT INTO span_padding VALUES ('post-edit boundary')")
        after_edits = flush_lsn(source)
        clock=monotonic()
        source.execute("CHECKPOINT")
        target=flush_lsn(source)
        lab.wait_replay(target)
        # The summarizer closes the preceding range at the next redo point.
        # Supplying further primary activity lets it reach the new checkpoint.
        while monotonic()-clock < 30:
            source.execute("INSERT INTO span_padding VALUES ('await summary')")
            rows=standby.execute("SELECT tli, end_lsn FROM pg_available_wal_summaries()").fetchall()
            if any(tli==lab.origin_tli and lsn_int(end)>=after_edits for tli,end in rows):
                break
            sleep(.02)
        else:
            raise RuntimeError("No closed post-edit summary")
        summaries,staged,stats = stage_managed(standby,lab,origin,relation,floor)
        if not staged.summaries or staged.summaries[-1].end < after_edits:
            raise RuntimeError("Summary chain does not cover the edits")
        boundary=staged.summaries[-1].end
        target=boundary+target_mib*MIB
        retained = flush_lsn(source)
        while retained < target:
            count=min(256,max(1,(target-retained)//8192))
            source.execute("INSERT INTO span_padding SELECT repeat('w',7000) FROM generate_series(1,%s)",(count,))
            retained=flush_lsn(source)
        lab.wait_replay(retained)
        stats=dict(stats,requested_mib=target_mib,post_edit_boundary=boundary,
                   last_generated_end=retained,setup_s=monotonic()-clock)
        return summaries,staged,stats
