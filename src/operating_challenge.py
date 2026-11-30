"""Execute a new matched operating-envelope campaign using the fixed four-block design."""
import argparse
from dataclasses import asdict
from functools import partial
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import traceback

from third_host_geode import RemoteGeodeCluster
from adaptive_policy import Limits, MIB, provision, probe_cap
from linux_budget import controller_path
from cap_sensitivity import SensitivityBudget, calibrate
from challenge_cold import ChallengeReader
from challenge_trial import trial
from challenge_workload import CAP, REGIMES, ChallengeCompanion, lane_rate, plan, workload
from distributed_lab import DistributedLab
from hybrid_recovery import GEODE_HOME, PG_BIN, PROJECT, RecordedCluster, keys_for, new_run, write_json
from score_sensitivity import calibration_check
from sensitivity_reader import instrumented_reader


BASE = "20261130T100342062271Z"
EXTRA = ("src/score_adaptive.py","ADAPTIVE_CAMPAIGN_PROTOCOL.md","src/adaptive_campaign.py","src/third_host_geode.py","src/adaptive_policy.py","src/managed_history.py","src/challenge_trial.py","src/challenge_page.py","src/challenge_page_audit.py",
         "src/challenge_cold.py","src/challenge_cold_audit.py","scripts/verify_challenge_page.py","scripts/verify_challenge_cold.py","src/challenge_workload.py","src/operating_challenge.py","src/score_operating.py",
         "scripts/run_operating_challenge.sh","OPERATING_CHALLENGE_PROTOCOL.md","challenge-base-digests.json")
ALLOWED_UPDATES = {"src/hybrid_recovery.py","src/scale_wal.py"}


class AdaptiveBudgetView:
    """SQL backends live in one leaf. Counters and the shared cap stay on its parent."""
    def __init__(self, budget, cap):
        self.budget = budget
        self.group = controller_path()
        self.scanner_group = cap.group if cap else self.group

    def __getattr__(self, name):
        return getattr(self.budget, name)


def schedule(args):
    if args.adaptive_supplement:
        return [(971,"cold-high",p) for p in ("page","adaptive","hardened","demand12")]
    if args.adaptive_counted:
        from adaptive_campaign import schedule as campaign
        return campaign()
    if args.adaptive_smoke:
        return [(940, regime, "adaptive") for regime in REGIMES]
    return plan(args.smoke)


def freeze(run, args):
    baseline = json.loads((PROJECT/"challenge-base-digests.json").read_text())
    names = dict.fromkeys([*baseline,*EXTRA, *(["ADAPTIVE_SUPPLEMENT_PROTOCOL.md"] if args.adaptive_supplement else [])])
    hashes = {}
    for name in names:
        source, target = PROJECT/name,run/"frozen-source"/name
        target.parent.mkdir(exist_ok=True,parents=True)
        shutil.copyfile(source,target)
        hashes[name] = sha256(target.read_bytes()).hexdigest()
        if name in baseline and name not in ALLOWED_UPDATES and baseline[name] != hashes[name]:
            raise ValueError(f"Unexpected baseline change in {name}")
    write_json(run/"protocol.json", {"baseline":BASE,"baseline_exceptions":sorted(ALLOWED_UPDATES),
        "source_sha256":hashes,"smoke":args.smoke or args.adaptive_smoke,"schedule":schedule(args),"rate_Bps":CAP,
        "primary":args.primary,"winner":args.winner, "adaptive_limits":asdict(args.limits) if args.adaptive_smoke or args.adaptive_counted or args.adaptive_supplement else None,
        "supplemental_block":971 if args.adaptive_supplement else None,
        "workloads":{r:{a:asdict(workload(r,a)) for _,rr,a in schedule(args) if rr==r} for r in REGIMES}})


def main():
    p=argparse.ArgumentParser(description=__doc__)
    modes=p.add_mutually_exclusive_group(required=True)
    modes.add_argument("--smoke",action="store_true")
    modes.add_argument("--counted",action="store_true")
    modes.add_argument("--adaptive-smoke", action="store_true")
    modes.add_argument("--adaptive-counted", action="store_true")
    modes.add_argument("--adaptive-supplement", action="store_true")
    p.add_argument("--sql-capacity-qps", type=float, help="Pre-fault SQL throughput estimate")
    p.add_argument("--decode-mibps", type=float, help="Pre-fault conservative decode throughput estimate")
    p.add_argument("--primary",default="192.0.2.10")
    p.add_argument("--winner",default="192.0.2.11")
    p.add_argument("--alias",default="study-primary")
    p.add_argument("--geode-host", help="Host-key-checked SSH alias for the cache guest")
    p.add_argument("--geode-project", type=Path, help="Absolute study checkout on the cache guest")
    p.add_argument("--geode-ssh-config", type=Path)
    args=p.parse_args()
    adaptive = args.adaptive_smoke or args.adaptive_counted or args.adaptive_supplement
    if bool(args.geode_host) != bool(args.geode_project):
        p.error("--geode-host and --geode-project must be supplied together")
    if args.geode_host and not adaptive:
        p.error("Use adaptive smoke for separate-host service; the original counted protocol colocates Geode")
    if (args.adaptive_counted or args.adaptive_supplement) and not args.geode_host:
        p.error("The three-host protocol requires a separate cache host")
    args.limits = Limits(sql_capacity_qps=args.sql_capacity_qps,
                         decode_Bps=args.decode_mibps*MIB if args.decode_mibps is not None else None)
    run=new_run("adaptive-cold-supplement" if args.adaptive_supplement else "adaptive-operating-counted" if args.adaptive_counted else "adaptive-operating-smoke" if args.adaptive_smoke else
                "operating-challenge-smoke" if args.smoke else "operating-challenge")
    print("Evidence",run,flush=True)
    freeze(run,args)
    budget=SensitivityBudget(run)
    try:
        cap = None
        view = budget
        if adaptive:
            try:
                cap = provision(budget, args.limits.scanner_Bps)
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                write_json(run/"scanner-unavailable.json", {"error": str(exc)})
            view = AdaptiveBudgetView(budget, cap)
        binary=instrumented_reader(PG_BIN,run/"linux-read-tail")
        write_json(run/"calibration.json",calibrate(run,budget,binary))
        print("Calibration",calibration_check(run),flush=True)
        reader=ChallengeReader(binary)
        budget.rate=CAP
        if cap:
            tmp = run / "scanner-direct-probe"
            try:
                budget.enable()
                write_json(run/"scanner-calibration.json", probe_cap(cap,tmp))
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                cap = None
                write_json(run/"scanner-unavailable.json", {"error":str(exc)})
            finally:
                budget.disable()
                tmp.unlink(missing_ok=True)
        lab=partial(DistributedLab,primary=args.primary,winner=args.winner,alias=args.alias,budget=view)
        failures=[]
        cluster = (RemoteGeodeCluster(args.geode_host,args.geode_project,run/"runtime",
                                      ssh_config=args.geode_ssh_config,timeout=90)
                   if args.geode_host else RecordedCluster(GEODE_HOME,run/"runtime",timeout=90))
        with cluster as geode:
            for epoch,(block,regime,policy) in enumerate(schedule(args),1):
                directory=run/regime
                directory.mkdir(exist_ok=True)
                path=directory/f"{block}-{policy}"
                os.environ["GEODE_SCAN_LOGDIR"]=str(path)
                print(block,regime,policy,flush=True)
                protocol=workload(regime,policy)
                view.scanner_group = cap.group if policy == "adaptive" and cap else view.group
                client=ChallengeCompanion(block,view,lane_rate(regime),reader)
                try:
                    trial(path,geode,reader,protocol,policy,block,epoch,keys_for("cold",protocol.resident_keys),
                          regime=regime,companion=client,lab_factory=lab,
                          scanner_cap=cap, adaptive_limits=args.limits,
                          pin_no_prefix=adaptive,
                          archive_wal=block==951 and policy=="hardened")
                except Exception as exc:
                    client.stop_sampling.set()
                    budget.disable()
                    (path/"failure.txt").write_text(traceback.format_exc())
                    failures.append({"block":block,"regime":regime,"policy":policy,"problem":repr(exc)})
                    write_json(run/"failures.json",failures)
                    if args.smoke or args.adaptive_smoke:
                        raise
        if adaptive:
            episodes = []
            for block, regime, policy in schedule(args):
                episode = run / regime / f"{block}-{policy}"
                if not (episode / "metrics.json").is_file():
                    continue
                metrics = json.loads((episode / "metrics.json").read_text())
                admission = (json.loads((episode / "admission.json").read_text()) if policy=="adaptive" else
                             {"route":metrics["arm"],"reason":"assigned control"})
                episodes.append(dict(block=block,policy=policy,regime=regime, selected=admission["route"],
                                     reason=admission["reason"], **{key:metrics[key] for key in
                                     ("offered","on_time","wrong","write_ok","certified","target_fence")}))
                if metrics["wrong"] or not metrics["write_ok"] or not metrics["target_fence"]:
                    raise RuntimeError("Adaptive smoke failed exact-answer, fence, or write gate")
            write_json(run / "decision.json", {"uncounted":args.adaptive_smoke, "episodes":episodes, "failures":failures})
            return
        from score_operating import analyze
        decision=analyze(run)
        write_json(run/"decision.json",decision)
        print("Result",json.dumps(decision["overview"]),flush=True)
    except BaseException:
        (run/"failure.txt").write_text(traceback.format_exc())
        raise
    finally:
        budget.disable()


if __name__=="__main__":
    main()
