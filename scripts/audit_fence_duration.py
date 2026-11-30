"""Recompute the shortened-fence versus live-SQL comparisons from per-offer evidence."""
import argparse
import json
from pathlib import Path
from statistics import mean, median


def audit(run):
    protocol=json.loads((run/'protocol.json').read_bytes())
    rate=protocol['rate']
    assert protocol['rows']==1048576 and protocol['receipts']==4096 and protocol['deadline_ms']==75
    expected=range(protocol['duration']*rate)
    rows=[]
    for block,order in enumerate(protocol['order'],1):
        baseline=None
        for idx,budget in enumerate(order):
            row=json.loads((run/f'{block}-{idx}.json').read_bytes())
            assert row['block']==block and row['budget_s']==budget and row['offered']==len(expected)
            assert row['cut']['fork_lsn']==row['cut']['ancestor_end']==row['cut']['replay_end']
            assert 0<=row['ready_s']<=row['first_write_commit_s'] and row['first_write_commit_s']>=budget
            assert len(row['samples'])==len(expected)
            timely=0; certified=set(); keys=[]
            for i,(seq,key,end,route,val) in zip(expected,row['samples'],strict=True):
                assert i==seq and end>=i/rate
                live=end>=row['first_write_commit_s']
                assert (route=='live-sql')==live
                want=('post-cut' if key=='1' and live else 'surviving' if key=='4001' else 'value-'+key)
                assert want==val
                if route=='certified':
                    certified.add(key)
                timely+=end<=i/rate+protocol['deadline_ms']/1000
                keys.append(key)
            if baseline is None:
                baseline=keys
            else:
                assert keys==baseline
            assert len(certified)==row['first_certified'] and timely==row['timely']
            assert bool(certified)==bool(budget)
            rows.append({k:v for k,v in row.items() if k!='samples'})
    assert len(rows)==16
    return {str(b):dict(n=len(group),first=mean(r['first_certified'] for r in group),
                        timely_pct=mean(100*r['timely']/r['offered'] for r in group),
                        commit_ms=median(1000*r['first_write_commit_s'] for r in group))
            for b in sorted(set(r['budget_s'] for r in rows)) if (group:=[r for r in rows if r['budget_s']==b])}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('run',type=Path)
    print(json.dumps(audit(parser.parse_args().run),indent=2))
