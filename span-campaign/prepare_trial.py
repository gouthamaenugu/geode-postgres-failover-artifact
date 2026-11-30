"""Apply the unique prefault hook to a separate frozen copy of the trial."""
from pathlib import Path
import hashlib
import sys


def prepare(root):
    src=root/"src/challenge_trial.py"
    target=root/"src/controlled_span_trial.py"
    text=src.read_text()
    def change(old,new):
        nonlocal text
        if text.count(old)!=1:
            raise ValueError("Baseline does not match: "+old[:80])
        text=text.replace(old,new)
    change("pin_no_prefix=False, archive_wal=False):","pin_no_prefix=False, archive_wal=False, span_mib=None):")
    change("        def evict_target():\n",'''        controlled = {}
        def evict_target():
            nonlocal summaries, staged, staging
            if span_mib is not None:
                from controlled_span import prepare_span
                began = time.perf_counter()
                summaries, staged, staging = prepare_span(lab, origin, relation, floor, span_mib)
                controlled.update(staging)
                stage_attestation["staged"] = instance_witness(staged.instance)
                guard_cost["postedit_setup_s"] = time.perf_counter()-began
''')
    change('        cut = promotion["ancestor_end"]\n','''        cut = promotion["ancestor_end"]
        if controlled:
            boundary=controlled["post_edit_boundary"]
            span=cut-boundary
            if not floor <= boundary <= cut:
                raise RuntimeError("Controlled summary boundary outside winner history")
            controlled.update(floor=floor,cut=cut,actual_span_B=span,
                              within_one_MiB=abs(span-span_mib*1024**2)<1024**2)
            write_json(path/"controlled-span.json",controlled)
''')
    change("            post_start = time.perf_counter()","""            if controlled and regime in {"resident-high","partial-high"}:
                from span_residency import condition
                observed = condition(lab,promotion,controlled["post_edit_boundary"],cut,
                                     256*1024 if regime=="partial-high" else 0)
                write_json(path/"controlled-residency.json",observed)
            post_start = time.perf_counter()""")
    compile(text,str(target),"exec")
    target.write_text(text)
    return (hashlib.sha256(src.read_bytes()).hexdigest(),hashlib.sha256(text.encode()).hexdigest())


if __name__=="__main__":
    print(*prepare(Path(sys.argv[1]).resolve()))
