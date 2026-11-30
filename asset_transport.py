"""Verify ordered release pieces and the original archive they reconstruct."""
import hashlib
from pathlib import Path
import tempfile


def pieces(record):
    items=record.get("parts") or [record]
    names=[item["file"] for item in items]
    if any(Path(name).name!=name or name in ("",".","..") for name in names) or len(set(names))!=len(names):
        raise ValueError("Invalid release filename")
    if sum(item["bytes"] for item in items)!=record["bytes"]:
        raise ValueError("Part lengths disagree with original archive length")
    return items


def assemble(directory,record,output=None):
    total=hashlib.sha256()
    count=0
    for item in pieces(record):
        path=directory/item["file"]
        if not path.is_file() or path.stat().st_size!=item["bytes"]:
            raise ValueError(f"Missing or incorrectly sized release piece {item['file']}")
        local=hashlib.sha256()
        with path.open("rb") as source:
            while chunk:=source.read(1024**2):
                total.update(chunk)
                local.update(chunk)
                count+=len(chunk)
                if output is not None:
                    output.write(chunk)
        if local.hexdigest()!=item["sha256"]:
            raise ValueError(f"Release piece checksum differs for {item['file']}")
    if count!=record["bytes"] or total.hexdigest()!=record["sha256"]:
        raise ValueError("Reassembled archive does not match the published original digest")


def split_file(path,record,part_size=76*1024**2):
    parts=[]
    with path.open("rb") as source:
        while data:=source.read(part_size):
            name=f"{path.name}.part{len(parts)+1:03}"
            dest=path.parent/name
            with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as tmp:
                tmp.write(data)
                staging=Path(tmp.name)
            staging.replace(dest)
            parts.append({"file":name,"bytes":len(data),"sha256":hashlib.sha256(data).hexdigest()})
    result={**record,"parts":parts}
    assemble(path.parent,result)
    return parts
