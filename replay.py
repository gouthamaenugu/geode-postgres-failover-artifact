"""Check the released observations, extracted archive or its linked asset."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import urllib.request

ROOT = Path(__file__).resolve().parent
CATALOG = json.loads((ROOT / "assets.json").read_text())
REPO = "gouthamaenugu/geode-postgres-failover-artifact"


def checksum(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def run(args, directory):
    subprocess.run([sys.executable, "-B", *args], cwd=directory, check=True)


def verify_asset(name, entry, args):
    path = args.assets / entry["file"]
    if not path.is_file() and args.fetch:
        path.parent.mkdir(parents=True, exist_ok=True)
        url = f"https://github.com/{REPO}/releases/download/{args.tag}/{entry['file']}"
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
            temporary = Path(out.name)
        try:
            with urllib.request.urlopen(url,timeout=90) as resp, temporary.open("wb") as dst:
                shutil.copyfileobj(resp,dst)
            if checksum(temporary) != entry["sha256"]:
                raise ValueError("Downloaded archive hash differs")
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)
    if not path.is_file():
        raise SystemExit(f"Missing {path.name}. Supply --assets or --fetch --tag TAG.")
    if path.stat().st_size != entry["bytes"] or checksum(path) != entry["sha256"]:
        raise ValueError(f"Archive integrity failed: {name}")
    if args.check_only:
        return
    with tempfile.TemporaryDirectory(prefix="geode-artifact-") as temp:
        with tarfile.open(path) as archive:
            for member in archive:
                p=Path(member.name)
                if p.is_absolute() or ".." in p.parts or not (member.isdir() or member.isfile()):
                    raise ValueError(f"Unexpected archive member in {name}")
            archive.extractall(temp,filter="data")
        directory=Path(temp) / entry["working_dir"]
        for command in entry["commands"]:
            run(command,directory)
        if args.figures and name == "operating":
            run([str(ROOT/"scripts/generate_trace_revision.py"),str(directory/"run"),str(args.figures.resolve())],ROOT)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiments",nargs="*",help="revision, all, or experiment names from --list")
    parser.add_argument("--list",action="store_true")
    parser.add_argument("--assets",type=Path,default=ROOT/"release-assets")
    parser.add_argument("--fetch",action="store_true",help="Download missing assets from the GitHub release")
    parser.add_argument("--tag",default="v1.0.0")
    parser.add_argument("--check-only",action="store_true",help="Verify archive hashes without numerical replay")
    parser.add_argument("--figures",type=Path,help="Regenerate the operating-challenge figures with Matplotlib")
    args=parser.parse_args()
    if args.list:
        print("\n".join(["revision",*CATALOG]))
        return
    requested=args.experiments or ["revision"]
    if "all" in requested:
        requested=["revision",*CATALOG]
    for name in requested:
        if name=="revision":
            run(["scripts/audit_revision.py"],ROOT)
        elif name in CATALOG:
            verify_asset(name,CATALOG[name],args)
        else:
            parser.error(f"Unknown experiment {name}")
        print("PASS",name,flush=True)


if __name__=="__main__":
    main()
