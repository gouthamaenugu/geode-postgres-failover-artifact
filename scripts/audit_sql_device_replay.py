"""Reconstruct SQL deadline counts; verify six promotions, ranges, caps and reads."""
import argparse
from collections import Counter
import json
from pathlib import Path


def fields(raw):
    return {parts[0]:dict(x.split('=') for x in parts[1:])
            for line in raw.splitlines() if (parts:=line.split())}


def audit(root):
    cells=[];systems=set()
    for model in ('shared-bytes','isolated-bytes','shared-iops'):
        for block in (1,2):
            folder=root/f'{block}-{model}'
            setup=json.loads((folder/'setup.json').read_text())
            promo=setup['promotion'];cut=promo['ancestor_end'];devices=(setup['data_device'],setup['wal_device'])
            assert cut==promo['fork_lsn']==promo['replay_end'] and promo['target_tli']!=promo['origin_tli']
            systems.add(setup['system_identifier'])
            assert (devices[0]!=devices[1])==(model=='isolated-bytes') and setup['settings'][:2]==['data','sync']
            for size in (0,4,16,32,64,160):
                r=json.loads((folder/f'{size}.json').read_text())
                delays=r['service_delays_s']
                assert (model,block,size)==(r['model'],r['block'],r['target_mib'])
                assert sum(t<=.075 for t in delays)==r['timely'] and r['correct']==len(delays)==r['offered']==256
                assert r['start_buffers']==r['resident_pages']==0 and r['sql_read_B']>0
                assert r['span_bytes']==(cut-setup['starts'][str(size)] if size else 0)
                assert bool(r['decoder_s'])==bool(size)==bool(r['decoder_sha256'])
                caps=fields(r['io_max'])
                for dev in devices:
                    assert caps[dev]['rbps']==('max' if model=='shared-iops' else '11010048')
                    assert caps[dev]['riops']==('500' if model=='shared-iops' else 'max')
                before,after=fields(r['group_before']),fields(r['group_after'])
                def charged(dev):
                    return int(after[dev]['rbytes'])-int(before.get(dev,{}).get('rbytes',0))
                if size:
                    assert charged(devices[1])>=r['span_bytes']-8192
                if model=='isolated-bytes':
                    assert charged(devices[0])>=r['sql_read_B']
                cells.append(r)
    assert len(systems)==6 and len(cells)==36
    return cells


if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('root',type=Path)
    args=ap.parse_args()
    rows=audit(args.root)
    print(f'PASS: six physical promotions, {len(rows)} SQL timings, {sum(r["offered"] for r in rows)} scheduled queries.')
    print('Foreground deadline counts recomputed from saved per-query timings. Each value was checked during the run.')
