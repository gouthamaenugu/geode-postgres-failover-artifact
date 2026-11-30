"""Separate post-cohort cold-high matched controlled-span study."""
import argparse
from dataclasses import asdict
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))

from adaptive_policy import Limits, MIB, provision, probe_cap
from cap_sensitivity import SensitivityBudget
from challenge_cold import ChallengeReader
from challenge_workload import CAP, ChallengeCompanion, lane_rate, workload
from distributed_lab import DistributedLab
from hybrid_recovery import PG_BIN, keys_for, new_run, write_json
from operating_challenge import AdaptiveBudgetView
from sensitivity_reader import instrumented_reader
from third_host_geode import RemoteGeodeCluster


class ProfileBudget(SensitivityBudget):
    def __init__(self,run,profile):
        super().__init__(run)
        self.profile=profile
        self.rate=CAP

    def _set(self, value):
        iops="500" if self.profile=="iops500" and value!="max" else "max"
        subprocess.run(["sudo","-n","tee",self.group/"io.max"],input=f"{self.device} rbps={value} riops={iops}\n",
                       text=True,capture_output=True,check=True)
        current=self.settings()["io_max"].split()
        if value!="max" and not {f"rbps={value}",f"riops={iops}"}.issubset(current):
            raise RuntimeError(f"Unsupported I/O profile {current}")
        if value=="max" and current and not {"rbps=max","riops=max"}.issubset(current):
            raise RuntimeError("Could not release episode device profile")


def probe_parent(run,budget):
    with tempfile.TemporaryDirectory(dir=run) as tmp:
        file=Path(tmp)/"probe"
        cmd=["/usr/bin/fio","--direct=1","--size=80m","--ioengine=libaio","--iodepth=32",
             "--output-format=json","--name=span-direct-probe",f"--filename={file}"]
        subprocess.run([*cmd,"--rw=write","--bs=1m","--end_fsync=1"],stdout=subprocess.DEVNULL,check=True)
        answers={}
        for active in (False,True):
            if active: budget.enable()
            before=budget.sample()
            result=json.loads(subprocess.check_output([*cmd,"--rw=randread","--bs=8k","--time_based",
                                            "--randseed=70223","--ramp_time=1","--runtime=6"]))
            after=budget.sample()
            label="capped" if active else "uncapped"
            answers[label]=dict(read=result["jobs"][0]["read"],before=before,after=after,
                                settings=budget.settings())
            write_json(run/f"fio-{label}.json",result)
            budget.disable()
        expected=500 if budget.profile=="iops500" else CAP/8192
        value=answers["capped"]["read"]["iops"]
        ok=(.80*expected<=value<=1.20*expected and
            answers["uncapped"]["read"]["iops"]>value*1.2 and
            answers["capped"]["after"]["io"].get("rbytes",0)>answers["capped"]["before"]["io"].get("rbytes",0))
        write_json(run/"parent-calibration.json",dict(pass_gate=ok,results=answers))
        if not ok: raise RuntimeError("Parent direct-read probe did not distinguish requested cap")


def schedule(profile,smoke,core_only=False):
    if smoke: return [(980,4 if profile=="bandwidth" else 16,"adaptive")]
    sizes={"bandwidth":[4,16,32,64,160],"resident16":[16],"partial16":[16],"split16":[16],"iops500":[16,160]}[profile]
    policies=("adaptive","hardened","page","demand12","demand4") if profile in {"resident16","partial16"} and not core_only else ("adaptive","hardened","page","demand12")
    rows=[]
    for k,block in enumerate({"bandwidth":[981,982],"resident16":[985,986],"partial16":[987,988],"split16":[989,990],"iops500":[983,984]}[profile]):
        for s,size in enumerate(sizes if k==0 else reversed(sizes)):
            shift=sizes.index(size)%len(policies)
            positions=(0,1,3,2,4) if len(policies)==5 else (0,1,3,2)
            order=[policies[(i+shift)%len(policies)] for i in positions]
            if k: order.reverse()
            rows.extend((block,size,arm) for arm in order)
    return rows


class SpanLab(DistributedLab):
    def __enter__(self):
        lab=super().__enter__()
        try:
            with self.connect("primary") as conn:
                conn.execute("ALTER SYSTEM SET wal_keep_size='1GB'")
                conn.execute("SELECT pg_reload_conf()")
            return lab
        except BaseException:
            self.close()
            raise


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--profile",required=True,choices=["bandwidth","resident16","partial16","iops500","split16"])
    p.add_argument("--smoke",action="store_true")
    p.add_argument("--core-only",action="store_true",help="Omit optional demand4 before launching a residency cohort")
    p.add_argument("--primary",required=True)
    p.add_argument("--winner",required=True)
    p.add_argument("--geode-project",type=Path,required=True)
    p.add_argument("--geode-host",default="study-cache")
    p.add_argument("--alias",default="study-primary")
    args=p.parse_args()
    from controlled_span_trial import trial
    run=new_run("controlled-span-service-"+args.profile+("-smoke" if args.smoke else ""))
    print("Evidence",run,flush=True)
    rows=schedule(args.profile,args.smoke,args.core_only)
    regime={"resident16":"resident-high","partial16":"partial-high","split16":"partial-high"}.get(args.profile,"cold-high")
    limits=Limits(sql_capacity_qps=200,decode_Bps=256*MIB)
    sources={}
    for folder in ["src","geode","wal_reader","span-campaign"]:
        for path in sorted((ROOT/folder).rglob("*")):
            if path.is_file() and path.suffix in [".py",".sh",".java",".c",".h",".md"]:
                label=path.relative_to(ROOT)
                dest=run/"frozen-source"/label
                dest.parent.mkdir(parents=True,exist_ok=True)
                shutil.copyfile(path,dest)
                sources[str(label)]=hashlib.sha256(dest.read_bytes()).hexdigest()
    write_json(run/"protocol.json",dict(profile=args.profile,regime=regime,core_only=args.core_only,schedule=rows,limits=asdict(limits),sources=sources,primary=args.primary,winner=args.winner))
    separate=args.profile=="split16"
    if separate:
        from split_wal import BootView, SplitBudget, SplitLab, calibrate_separate
    budget=SplitBudget(run,args.profile) if separate else ProfileBudget(run,args.profile)
    os.environ["GEODE_SCAN_DISK_STAT"]=f"/sys/block/{budget.wal_name if separate else budget.name}/stat"
    try:
        cap=provision(BootView(budget) if separate else budget,limits.scanner_Bps)
        view=AdaptiveBudgetView(budget,cap)
        binary=instrumented_reader(PG_BIN,run/"linux-read-tail")
        reader=ChallengeReader(binary)
        probe_parent(run,budget)
        if separate:
            calibrate_separate(run,budget,cap)
        else:
            try:
                budget.enable()
                write_json(run/"scanner-calibration.json",probe_cap(cap,run/"scanner-direct-probe"))
            finally:
                budget.disable()
                (run/"scanner-direct-probe").unlink(missing_ok=True)
        factory=partial(SplitLab if separate else SpanLab,primary=args.primary,winner=args.winner,
                        alias=args.alias,budget=view)
        progress=[]
        with RemoteGeodeCluster(args.geode_host,args.geode_project,run/"runtime",timeout=90) as geode:
            for epoch,(block,size,policy) in enumerate(rows,1):
                parent=run/f"span-{size}"/regime
                parent.mkdir(parents=True,exist_ok=True)
                path=parent/f"{block}-{policy}"
                os.environ["GEODE_SCAN_LOGDIR"]=str(path)
                view.scanner_group=cap.group if policy=="adaptive" else view.group
                client=ChallengeCompanion(block,view,lane_rate(regime),reader)
                protocol=workload(regime,policy)
                print(block,size,policy,flush=True)
                began=time.time()
                try:
                    metrics=trial(path,geode,reader,protocol,policy,block,epoch,keys_for("cold",protocol.resident_keys),
                          regime=regime,companion=client,lab_factory=factory,
                          scanner_cap=cap,adaptive_limits=limits,span_mib=size)
                    if metrics["wrong"] or not metrics["target_fence"] or not metrics["write_ok"]:
                        raise AssertionError("Answer, fence or write gate failed")
                except Exception as exc:
                    path.mkdir(parents=True,exist_ok=True)
                    (path/"failure.txt").write_text(traceback.format_exc())
                    progress.append(dict(block=block,size=size,policy=policy,start=began,end=time.time(),
                                         outcome="failed",reason=repr(exc)))
                    write_json(run/"status.json",progress)
                    # A failed safety check or repeated operating failures stop this
                    # paid cohort; preserve prior episodes and the failed attempts.
                    if (args.smoke or isinstance(exc,AssertionError) or
                            len(progress)>1 and progress[-2]["outcome"]=="failed"):
                        raise
                else:
                    progress.append(dict(block=block,size=size,policy=policy,start=began,end=time.time(),
                                         outcome="measured"))
                    write_json(run/"status.json",progress)
                finally:
                    client.stop_sampling.set()
                    budget.disable()
    except BaseException:
        (run/"failure.txt").write_text(traceback.format_exc())
        raise
    finally:
        budget.disable()
    print("COMPLETE",run,flush=True)


if __name__=="__main__":
    main()
