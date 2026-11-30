"""Bounded PostgreSQL 18.7 WAL evidence from the promoted survivor."""

from hashlib import sha256
from pathlib import Path
import shlex
import subprocess
import tempfile


PG_VERSION = "18.7"
DEFAULT_WAL_SEGMENT_SIZE = 16 * 1024 * 1024
PROJECT = Path(__file__).resolve().parents[1]


def build_reader(pg_bin: Path) -> Path:
    """Link a narrow frontend against the artifacts from the stock build."""
    pg_bin = Path(pg_bin).resolve()
    pg_config = pg_bin / "pg_config"

    def config(flag: str) -> str:
        return subprocess.check_output([pg_config, flag], text=True).strip()

    if config("--version") != f"PostgreSQL {PG_VERSION}":
        raise ValueError(f"The WAL evidence reader requires PostgreSQL {PG_VERSION}")

    tools_dir = pg_bin.parent.parent
    wal_source_dir = Path(f"postgresql-{PG_VERSION}/src/bin/pg_waldump")
    sources = sorted(tools_dir.glob(f"*/{wal_source_dir}/pg_waldump.c"))
    frontend = next((source for source in sources if source.with_suffix(".o").is_file()), None)
    if frontend is None:
        raise FileNotFoundError(f"Retain the PostgreSQL {PG_VERSION} build under {tools_dir}")
    wrapper = PROJECT / "wal_reader" / "read_tail.c"
    stock_objects = sorted(
        obj for obj in frontend.parent.glob("*.o") if obj.name != "pg_waldump.o"
    )
    include = config("--includedir-server")
    lib = Path(config("--libdir"))
    archives = [lib / "libpgcommon.a", lib / "libpgport.a"]
    flags = {
        flag: shlex.split(config(flag))
        for flag in ["--cc", "--cppflags", "--cflags", "--ldflags", "--ldflags_ex", "--libs"]
    }
    digest = sha256(repr(flags).encode())
    for source in [wrapper, frontend, *stock_objects, *archives]:
        digest.update(sha256(source.read_bytes()).digest())

    build_dir = PROJECT / ".tools" / "wal-reader"
    build_dir.mkdir(parents=True, exist_ok=True)
    binary = build_dir / f"pg18-read-tail-{digest.hexdigest()[:16]}"
    if binary.is_file():
        return binary

    with tempfile.TemporaryDirectory(dir=build_dir) as temp:
        output = Path(temp) / "read-tail"
        subprocess.run(
            [
                *flags["--cc"],
                *flags["--cppflags"],
                *flags["--cflags"],
                "-DFRONTEND",
                "-I", include,
                "-I", frontend.parent,
                wrapper,
                *stock_objects,
                *flags["--ldflags"],
                *flags["--ldflags_ex"],
                "-L", lib,
                *flags["--libs"],
                "-o", output,
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        output.replace(binary)
    return binary


def read_promoted_tail(
    reader: Path,
    survivor_data: Path,
    *,
    timeline: int,
    start: int,
    end: int,
    wal_segment_size: int = DEFAULT_WAL_SEGMENT_SIZE,
    system_identifier: int = 0,
) -> dict:
    """Read retained old-timeline WAL through a caller-verified ancestor end.

    The caller supplies the promoted survivor and actual old-lineage cut.
    Missing WAL, unknown record types and unprovable bounds fail closed.
    """
    if not 0 < timeline < 2**32 or not 0 < start <= end < 2**64:
        raise ValueError("Invalid timeline or WAL evidence bounds")
    if not 0 <= system_identifier < 2**64:
        raise ValueError("Invalid PostgreSQL system identifier")

    capture = {
        "timeline": timeline,
        "floor": start,
        "end": end,
        "records": [],
        "blocks": [],
        "read_bytes": 0,
        "page_reads": 0,
        "predecessor": None,
    }
    if start == end:
        return capture

    timeout = getattr(reader, "timeout_s", 15)
    if hasattr(reader, "native_timeout"):
        timeout = reader.native_timeout(Path(survivor_data) / "pg_wal", timeline, start, end,
                                        wal_segment_size, system_identifier)
    result = subprocess.run(
        [
            reader, Path(survivor_data) / "pg_wal", str(timeline), str(start), str(end),
            str(wal_segment_size), str(system_identifier),
        ],
        check=True,
        capture_output=True,
        text=True,
        encoding="ascii",
        timeout=timeout,
    )

    previous_start = previous_end = None
    records = capture["records"]
    blocks = capture["blocks"]
    for line in result.stdout.splitlines():
        tag, *fields = line.split("\t")
        if capture["page_reads"]:
            raise ValueError("WAL reader emitted data after exact closure")
        if tag == "P" and previous_end is None:
            previous_start, previous_end = map(int, fields)
            if not 0 < previous_start < previous_end <= start:
                raise ValueError("WAL floor overlaps its predecessor")
            capture["predecessor"] = {"start": previous_start, "end": previous_end}
        elif tag == "R":
            raw_start, raw_end, raw_prev, xid, rmgr, kind = fields
            begin, finish, prev = int(raw_start), int(raw_end), int(raw_prev)
            if (
                previous_end is None
                or not max(start, previous_end) <= begin < finish <= end
                or prev != previous_start
            ):
                raise ValueError("Discontinuous old-timeline WAL records")
            records.append({
                "start": begin, "end": finish, "prev": prev, "xid": int(xid),
                "rmgr": rmgr, "type": kind,
            })
            previous_start, previous_end = begin, finish
        elif tag == "B" and records:
            raw_start, raw_end, relation, fork, block, xid = fields
            tag_start, tag_end, tag_xid = int(raw_start), int(raw_end), int(xid)
            if (tag_start, tag_end, tag_xid) != (
                records[-1]["start"], records[-1]["end"], records[-1]["xid"]
            ):
                raise ValueError("WAL block tag does not belong to the current record")
            blocks.append({
                "start": tag_start, "end": tag_end, "relation": relation, "fork": int(fork),
                "block": int(block), "xid": tag_xid,
            })
        elif tag == "E":
            observed_end, read_bytes, page_reads = map(int, fields)
            if not previous_end == observed_end == end or read_bytes <= 0 or page_reads <= 0:
                raise ValueError("WAL tail failed exact end verification")
            capture.update(read_bytes=read_bytes, page_reads=page_reads)
        else:
            raise ValueError(f"Unrecognized WAL reader output: {tag!r}")

    if not records or not capture["page_reads"]:
        raise ValueError("WAL reader did not demonstrate full tail coverage")
    return capture
