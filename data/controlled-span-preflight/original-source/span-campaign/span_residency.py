"""Set and measure the physical winner's exact 16-MiB-tail residency treatment."""
from contextlib import ExitStack
import os
from pathlib import Path
import stat
import time

from challenge_cold import resident_pages, segment_ranges
from scale_wal import DEFAULT_WAL_SEGMENT_SIZE as SEGMENT


def condition(lab,promotion,start,end,target_missing):
    if target_missing not in (0,256*1024) or "primary" in lab.started:
        raise ValueError("Invalid postcrash residency intervention")
    if end!=promotion["fork_lsn"] or end!=promotion["replay_end"] or promotion["origin_tli"]!=lab.origin_tli:
        raise ValueError("Winner coordinates differ")
    page=os.sysconf("SC_PAGE_SIZE")
    began=time.perf_counter_ns()
    rows=[]
    with ExitStack() as stack:
        directory=os.open(lab.standby_dir/"pg_wal",os.O_DIRECTORY|os.O_NOFOLLOW|os.O_CLOEXEC)
        stack.callback(os.close,directory)
        files=[]
        for name,low,high in segment_ranges(lab.origin_tli,start,end):
            fd=os.open(name,os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC,dir_fd=directory)
            stack.callback(os.close,fd)
            identity=os.fstat(fd)
            if identity.st_uid!=os.geteuid() or not stat.S_ISREG(identity.st_mode) or identity.st_size!=SEGMENT:
                raise ValueError("Unexpected WAL segment")
            a=low//page*page
            b=(high+page-1)//page*page
            n=(b-a)//page
            files.append((fd,a,b))
            initial=resident_pages(fd,a,b-a,page)
            for pos in range(a,b,1024**2):
                if len(os.pread(fd,min(b-pos,1024**2),pos))!=min(b-pos,1024**2):
                    raise OSError("short read while establishing resident span")
            rows.append(dict(name=name,offset=a,length=b-a,pages=n,initial_resident=initial,
                             device=identity.st_dev,inode=identity.st_ino))
        biggest=max(range(len(files)),key=lambda ix: files[ix][2]-files[ix][1])
        if target_missing:
            fd,a,b=files[biggest]
            middle=((a+b-target_missing)//2)//page*page
            assert a+page<=middle<middle+target_missing<=b-page
            os.fsync(fd)
            os.posix_fadvise(fd,middle,target_missing,os.POSIX_FADV_DONTNEED)
            rows[biggest].update(evicted_start=middle,evicted_length=target_missing)
        for row,(fd,a,b) in zip(rows,files,strict=True):
            row["resident"]=resident_pages(fd,a,b-a,page)
        missing=sum((r["pages"]-r["resident"])*page for r in rows)
        if missing!=target_missing:
            raise ValueError(f"Residency treatment had {missing} missing bytes, expected {target_missing}")
    return dict(start=start,cut=end,requested_missing_B=target_missing,measured_missing_B=missing,
                segments=rows,page_B=page,begin_ns=began,end_ns=time.perf_counter_ns())
