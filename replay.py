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
from contextlib import ExitStack
from asset_transport import assemble, pieces

ROOT = Path(__file__).resolve().parent
CATALOG = json.loads((ROOT / "assets.json").read_text())
REPO = "gouthamaenugu/geode-postgres-failover-artifact"


def checksum(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def run(args, directory):
    subprocess.run([sys.executable, "-B", *args], cwd=directory, check=True)


def fetch_file(directory,item,tag):
    path=directory/item["file"]
    if path.is_file():
        return
    path.parent.mkdir(parents=True,exist_ok=True)
    url=f"https://github.com/{REPO}/releases/download/{tag}/{item['file']}"
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as out:
        temporary=Path(out.name)
    try:
        with urllib.request.urlopen(url,timeout=90) as response,temporary.open("wb") as dest:
            shutil.copyfileobj(response,dest)
        if temporary.stat().st_size!=item["bytes"] or checksum(temporary)!=item["sha256"]:
            raise ValueError(f"Downloaded release file differs: {item['file']}")
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def verify_asset(name,entry,args):
    with ExitStack() as stack:
        path=args.assets/entry["file"]
        if not path.is_file():
            items=pieces(entry)
            if args.fetch:
                for item in items:
                    fetch_file(args.assets,item,args.tag)
            if entry.get("parts"):
                work=Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="geode-reassembly-")))
                path=work/entry["file"]
                with path.open("wb") as dest:
                    assemble(args.assets,entry,dest)
            elif not path.is_file():
                raise SystemExit(f"Missing {path.name}. Supply --assets or --fetch --tag TAG.")
        verify_payload(name,entry,args,path)


def verify_payload(name,entry,args,path):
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
        adaptive=name in ("adaptive","adaptive-971")
        if adaptive or name in ("intermediate","write-window","write-window-sql4"):
            for line in (directory/"SHA256SUMS").read_text().splitlines():
                digest,filename=line.split("  ",1)
                rel=Path(filename)
                if rel.is_absolute() or ".." in rel.parts or checksum(directory/rel)!=digest:
                    raise ValueError(f"{name} internal file manifest differs")
        if name=="intermediate":
            sources=json.loads((directory/"run/design.json").read_bytes())["source_sha256"]
            for filename,expected in sources.items():
                rel=Path(filename)
                if rel.is_absolute() or ".." in rel.parts or checksum(directory/"frozen-source"/rel)!=expected:
                    raise ValueError("Intermediate source digest differs from the execution inventory")
        for command in entry["commands"]:
            run(command,directory)
        if adaptive or name=="intermediate":
            reference=json.loads((directory/"reference-score.json").read_bytes())
            actual=json.loads((directory/"replay.json").read_bytes())
            if reference!=actual:
                raise ValueError("Rebuilt cohort scores disagree with the archived reference")
        if adaptive:
            cross=[str(ROOT/"scripts/independent_adaptive_replay.py"),str(directory/"run"),
                   "--out",str(Path(temp)/"independent.json")]
            if (directory/"replay.json").is_file():
                cross.extend(["--reference",str(directory/"replay.json")])
            run(cross,ROOT)
            rebuilt=Path(temp)/"rebuilt-tables"
            run(["tabulate_adaptive.py","replay.json",str(rebuilt)],directory)
            for table in ("episodes.csv","contrasts.csv","pairs.csv"):
                if (rebuilt/table).read_bytes()!=(directory/table).read_bytes():
                    raise ValueError(f"Adaptive output differs in {table}")
            if args.reader:
                for manifest in sorted((directory/"run").glob("*/*/native*-replay/manifest.json")):
                    run(["replay_adaptive_wal.py",str(manifest.parent),str(args.reader.resolve())],directory)
        if name=="write-window-sql4" and (directory/"reference-comparison.json").is_file():
            parent=CATALOG["write-window"]
            if args.fetch:
                fetch_file(args.assets,parent,args.tag)
            path=args.assets/parent["file"]
            if not path.is_file() or path.stat().st_size!=parent["bytes"] or checksum(path)!=parent["sha256"]:
                raise ValueError("The separate SQL control also requires the original write-window release asset")
            earlier=Path(temp)/"original-write-window"
            with tarfile.open(path) as archive:
                archive.extractall(earlier,filter="data")
            original=earlier/parent["working_dir"]/"runs/three-host"
            follow=directory/"runs/sql-four-second-followup"
            result=Path(temp)/"separate-comparison.json"
            run(["compare.py",str(original),str(follow),"--output",str(result)],directory)
            if json.loads(result.read_bytes())!=json.loads((directory/"reference-comparison.json").read_bytes()):
                raise ValueError("Separate SQL controls disagree with original same-seed comparisons")
        if name=="adaptive":
            costs=Path(temp)/"adaptive-costs.json"
            run([str(ROOT/"scripts/audit_adaptive_costs.py"),str(directory/"run"),str(costs)],ROOT)
            if json.loads(costs.read_bytes())!=json.loads((ROOT/"data/adaptive-costs/reference.json").read_bytes()):
                raise ValueError("Duration prefixes, host costs or worst-case missing bounds differ")
        if args.figures and name=="adaptive":
            figures=args.figures.resolve()
            figures.mkdir(parents=True,exist_ok=True)
            run([str(ROOT/"scripts/generate_adaptive_comparison.py"),str(directory/"replay.json"),str(figures)],ROOT)
            run([str(ROOT/"scripts/generate_adaptive_curves.py"),str(directory/"run"),str(directory/"replay.json"),str(figures)],ROOT)
        if args.figures and name=="controlled-service":
            cohorts=json.loads((directory/"cohorts.json").read_bytes())
            measured=[c for c in cohorts if c["profile"]=="bandwidth" and c["scheduled"]==c["measured"]==40]
            if len(measured)!=1:
                raise ValueError("Figure requires one complete 40-episode bandwidth study")
            figures=args.figures.resolve()
            figures.mkdir(parents=True,exist_ok=True)
            run([str(ROOT/"scripts/generate_cloud_span.py"),str(directory/"runs"/measured[0]["label"]),
                 str(figures/"cloud-span.pdf")],ROOT)
        if args.figures and name=="primary":
            run([str(ROOT/"scripts/generate_primary_figure.py"),"--input",str(directory/"primary/results.json"),
                 "--output",str(args.figures.resolve()/"primary-fills.pdf")],ROOT)
        if args.figures and name == "operating":
            run([str(ROOT/"scripts/generate_trace_revision.py"),str(directory/"run"),str(args.figures.resolve())],ROOT)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiments",nargs="*",help="revision, all, or experiment names from --list")
    parser.add_argument("--list",action="store_true")
    parser.add_argument("--assets",type=Path,default=ROOT/"release-assets")
    parser.add_argument("--reader",type=Path,help="Also redecode released native WAL with the supplied PostgreSQL 18.7 reader")
    parser.add_argument("--fetch",action="store_true",help="Download missing assets from the GitHub release")
    parser.add_argument("--tag",default="v1.1.0")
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
            if args.figures:
                args.figures.mkdir(parents=True,exist_ok=True)
                run(["scripts/generate_sql_storage_figure.py",str(ROOT/"data/sql-device"),
                     str(args.figures.resolve()/"sql-storage.pdf")],ROOT)
                run(["scripts/generate_span_figure.py","--input",str(ROOT/"data/tail-span"),
                     "--output",str(args.figures.resolve()/"span-storage.pdf")],ROOT)
        elif name in CATALOG:
            verify_asset(name,CATALOG[name],args)
        else:
            parser.error(f"Unknown experiment {name}")
        print("PASS",name,flush=True)


if __name__=="__main__":
    main()
