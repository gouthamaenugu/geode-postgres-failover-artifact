"""Archive one synthetic promoted history with five valid scan boundaries."""
import argparse
import gzip
import json
import shutil
from pathlib import Path

from natural_recovery import exact_cut
from pg_lab import PostgresLab, flush_lsn, scalar
from study import PG_BIN

MIB = 1024**2
SIZES = (4, 16, 32, 64, 160)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    out = parser.parse_args().out
    out.mkdir(exist_ok=False, parents=True)
    from tempfile import TemporaryDirectory
    with TemporaryDirectory(prefix="span-fixture-") as tmp, PostgresLab(PG_BIN,Path(tmp)/"runtime") as lab:
        with lab.connect("primary") as c:
            c.execute("CREATE TABLE marker(n bigint GENERATED ALWAYS AS IDENTITY, payload text NOT NULL)")
            c.execute("ALTER TABLE marker ALTER COLUMN payload SET STORAGE PLAIN")
        lab.start_standby()
        with lab.connect("primary") as c:
            c.execute("INSERT INTO marker(payload) VALUES ('floor')")
            points = [flush_lsn(c)]
            while points[-1] - points[0] < 161*MIB:
                c.execute("INSERT INTO marker(payload) SELECT repeat('w',7000) FROM generate_series(1,64)")
                points.append(flush_lsn(c))
            lab.wait_replay(points[-1])
        lab.stop_primary()
        promo = lab.promote()
        assert exact_cut(promo)
        cut = promo["ancestor_end"]
        starts = {s:min(points,key=lambda p:abs(cut-p-s*MIB)) for s in SIZES}
        with lab.connect("standby") as c:
            system = scalar(c,"SELECT system_identifier FROM pg_control_system()")
        seg = 16*MIB
        first = min(starts.values())//seg
        for num in range(max(0,first-1),(cut-1)//seg+1):
            name = f'{promo["origin_tli"]:08X}{num//256:08X}{num%256:08X}'
            source = lab.standby_dir/"pg_wal"/name
            if num < first and not source.exists():
                continue
            with source.open("rb") as inp, gzip.open(out/(name+".gz"),"wb",compresslevel=1) as dest:
                shutil.copyfileobj(inp,dest)
        (out/"fixture.json").write_text(json.dumps(dict(starts=starts,cut=cut,system=str(system),
            segment_size=seg,promotion=promo),indent=2)+"\n")


if __name__=="__main__":
    main()
