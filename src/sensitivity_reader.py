"""Link the unchanged study reader with Linux-only WAL scan measurement wrappers."""
from pathlib import Path
import shlex
import subprocess

from study import PROJECT


def instrumented_reader(pg_bin, destination):
    def flags(option):
        return shlex.split(subprocess.check_output([pg_bin / "pg_config", option], text=True))
    objdir = pg_bin.parent.parent / "postgres-build/postgresql-18.7/src/bin/pg_waldump"
    objects = [p for p in sorted(objdir.glob("*.o")) if p.name != "pg_waldump.o"]
    if not objects:
        raise RuntimeError("PostgreSQL 18.7 frontend object files unavailable")
    command = [*flags("--cc"), *flags("--cppflags"), *flags("--cflags"), "-DFRONTEND",
               "-I", *flags("--includedir-server"), "-I", objdir, PROJECT / "wal_reader/read_tail.c",
               PROJECT / "wal_reader/linux_scan_io.c", *objects, *flags("--ldflags"), *flags("--ldflags_ex"),
               "-Wl,--wrap=main,--wrap=XLogFindNextRecord,--wrap=XLogReaderFree",
               "-L", *flags("--libdir"), *flags("--libs"), "-o", destination]
    subprocess.run(command, check=True)
    return destination
