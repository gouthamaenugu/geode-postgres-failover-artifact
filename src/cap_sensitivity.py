"""Run matched cap sensitivity with Linux native proof-reader measurements."""
import argparse
from dataclasses import asdict
from functools import partial
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import traceback

from distributed_companion import FixedCompanion
from distributed_lab import DistributedLab
from distributed_trial import parameters, schedule
from hybrid_recovery import GEODE_HOME, PG_BIN, PROJECT, RecordedCluster, keys_for, new_run, trial, write_json
from linux_budget import Budget, MIB
from sensitivity_reader import instrumented_reader


CAPS = {"low": 3670016, "high": 11010048}
BASE_ID = "20261130T092305896273Z"


def plan(smoke):
    if smoke:
        return [(920, "high", "hybrid")]
    return [(int(b), cap, arm) for b, arms in schedule(False).items()
            for cap in (("low", "high") if int(b) % 2 else ("high", "low")) for arm in arms]


class SensitivityBudget(Budget):
    def sample(self):
        sample = super().sample()
        counts = (Path("/sys/block") / self.name / "stat").read_text().split()
        sample["host_device_read_bytes"] = int(counts[2]) * 512
        return sample


def calibrate(run, budget, reader):
    report = {}
    os.environ["GEODE_SCAN_DISK_STAT"] = f"/sys/block/{budget.name}/stat"
    with tempfile.TemporaryDirectory(dir=run) as tmp:
        file = Path(tmp)/"direct-file"
        common = ["/usr/bin/fio", f"--filename={file}", "--direct=1", "--size=128m",
                  "--ioengine=libaio", "--output-format=json", "--group_reporting=1"]
        subprocess.run([*common, "--name=prepare", "--rw=write", "--bs=1m", "--iodepth=8",
                        "--end_fsync=1"], stdout=subprocess.DEVNULL, check=True)
        for label in ("uncapped", *CAPS):
            try:
                if label in CAPS:
                    budget.rate = CAPS[label]
                    budget.enable()
                before = budget.sample()
                output = subprocess.check_output([*common, "--name=cap-probe", "--rw=randread",
                    "--bs=8k", "--iodepth=32", "--randseed=20261130", "--time_based",
                    "--ramp_time=1", "--runtime=6"], text=True)
                after = budget.sample()
                (run/f"fio-{label}.json").write_text(output)
                job = json.loads(output)["jobs"][0]
                if job["error"]:
                    raise RuntimeError(f"fio failed at {label}")
                report[label] = {"before": before, "after": after, "settings": budget.settings(),
                                 "achieved_Bps": job["read"]["bw_bytes"]}
            finally:
                budget.disable()

        control = Path(tmp)/"physical-counter-control"
        with control.open("wb") as out:
            out.write(os.urandom(8*MIB))
            out.flush()
            os.fsync(out.fileno())
            os.posix_fadvise(out.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        report["control"] = {}
        for mode in ("cold", "warm"):
            report["control"][mode] = json.loads(subprocess.check_output(
                [reader, "--counter-control", control], text=True))
    return report


def freeze(run, args):
    base = json.loads((PROJECT/"baseline-source-digests.json").read_text())
    additions = ["src/cap_sensitivity.py", "src/sensitivity_reader.py", "src/score_sensitivity.py",
                 "wal_reader/linux_scan_io.c", "CAP_SENSITIVITY_PROTOCOL.md", "scripts/run_cap_sensitivity.sh",
                 "scripts/replay_distributed_evidence.py", "baseline-source-digests.json"]
    hashes = {}
    for name in [*base, *additions]:
        src = PROJECT/name
        target = run/"frozen-source"/name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, target)
        hashes[name] = sha256(target.read_bytes()).hexdigest()
        if name in base and hashes[name] != base[name]:
            raise RuntimeError(f"Original benchmark changed: {name}")
    write_json(run/"protocol.json", {"base_run": BASE_ID, "source_sha256": hashes, "parameters": asdict(parameters()),
               "smoke": args.smoke, "caps_Bps": CAPS, "plan": plan(args.smoke),
               "primary": args.primary, "winner": args.winner})
    for cap in {entry[1] for entry in plan(args.smoke)}:
        folder = run/cap
        folder.mkdir()
        orders = {}
        for block, cell, arm in plan(args.smoke):
            if cell == cap:
                orders.setdefault(str(block), []).append(arm)
        write_json(folder/"protocol.json", {"orders": orders, "cap_Bps": CAPS[cap]})


def main():
    p = argparse.ArgumentParser(description=__doc__)
    group = p.add_mutually_exclusive_group(required=True)
    group.add_argument("--smoke", action="store_true")
    group.add_argument("--counted", action="store_true")
    p.add_argument("--primary", default="192.0.2.10")
    p.add_argument("--winner", default="192.0.2.11")
    p.add_argument("--alias", default="study-primary")
    args = p.parse_args()
    run = new_run("cap-sensitivity-smoke" if args.smoke else "cap-sensitivity")
    print("Evidence", run, flush=True)
    freeze(run, args)
    budget = SensitivityBudget(run)
    try:
        reader = instrumented_reader(PG_BIN, run/"linux-read-tail")
        calibration = calibrate(run, budget, reader)
        write_json(run/"calibration.json", calibration)
        from score_sensitivity import calibration_check, analyze
        print("Calibration:", calibration_check(run), flush=True)
        factory = partial(DistributedLab, primary=args.primary, winner=args.winner,
                          alias=args.alias, budget=budget)
        keys = keys_for("cold", parameters().resident_keys)
        failures = []
        with RecordedCluster(GEODE_HOME, run/"runtime", timeout=90) as geode:
            for epoch, (block, cap, arm) in enumerate(plan(args.smoke), 1):
                budget.rate = CAPS[cap]
                path = run/cap/f"{block}-{arm}"
                os.environ["GEODE_SCAN_LOGDIR"] = str(path)
                print(f"{cap} {block} {arm}", flush=True)
                try:
                    trial(path, geode, reader, parameters(), arm, block, epoch, keys,
                          companion=FixedCompanion(block, budget), lab_factory=factory)
                except Exception as error:
                    (path/"failure.txt").write_text(traceback.format_exc())
                    failures.append({"block":block, "cap":cap, "arm":arm, "error":repr(error)})
                    write_json(run/"failures.json", failures)
                    if args.smoke:
                        raise
        if failures:
            raise RuntimeError("Incomplete cells recorded in failures.json")
        decision = analyze(run)
        write_json(run/"decision.json", decision)
        print("Verdicts", decision["outcomes"], flush=True)
    except BaseException:
        (run/"failure.txt").write_text(traceback.format_exc())
        raise
    finally:
        budget.disable()


if __name__ == "__main__":
    main()
