"""Uncounted live SQL promotion and bounded native worker check, without a gateway."""
from dataclasses import replace
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from types import SimpleNamespace

from adaptive_policy import AdmittedReader, Limits, MIB, decide, disk_device, inspect_span, provision
from challenge_trial import proof_worker, receive
from linux_budget import controller_path
from managed_history_witness import history
from pg_lab import PostgresLab
from sensitivity_reader import instrumented_reader
from study import PG_BIN


def main():
    with tempfile.TemporaryDirectory(dir="/var/tmp") as folder:
        temp = Path(folder)
        parent = controller_path()
        device = disk_device(temp)
        cap = provision(SimpleNamespace(group=parent,device=device), MIB)
        subprocess.run(["sudo","-n","tee",str(parent/"io.max")],input=f"{device} rbps={10*MIB}\n",
                       text=True,capture_output=True,check=True)
        os.environ["GEODE_SCAN_LOGDIR"] = str(temp)
        os.environ["GEODE_SCAN_DISK_STAT"] = str(Path(f"/sys/dev/block/{device}").resolve()/"stat")
        binary = instrumented_reader(PG_BIN,temp/"native-reader")
        with PostgresLab(PG_BIN,temp/"pair") as lab:
            with lab.connect("primary") as conn:
                conn.execute("CREATE TABLE items(id int PRIMARY KEY, value text NOT NULL)")
                conn.execute("CREATE TABLE markers(note text)")
                conn.execute("INSERT INTO items VALUES (1,'initial')")
            staged, winner, promotion, binding, receipt, oracle = history(lab, "verified")
            limits = Limits(sql_capacity_qps=200, decode_Bps=256*MIB)
            with lab.connect("standby") as conn, conn.transaction():
                conn.execute("LOCK TABLE public.items IN SHARE MODE NOWAIT")
                from challenge_page import page_winner
                from managed_history import observe
                # This check exercises the WAL worker, not the page publication path.
                page_verified = (observe(conn,lab.standby_dir) == winner and
                                 bool(conn.execute("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE "
                                   "pid=pg_backend_pid() AND relation='items'::regclass AND mode="
                                   "'ShareLock' AND granted)").fetchone()[0]))
                decision = decide(limits,5000,8,page_verified,
                                  lambda:inspect_span(staged,winner,binding,promotion,cap,limits))
                if decision["route"] != "wal":
                    raise RuntimeError(f"Real prefix failed admission: {decision}")
                def attempt(refuse):
                    with proof_worker() as (_,pipe):
                        reader = AdmittedReader(binary,cap,decision["survey"],
                            time.monotonic_ns()+int(limits.max_scan_s*1e9),
                            winner.system_identifier,winner.wal_file)
                        if refuse:
                            reader = replace(reader, observation={**reader.observation,
                                             "start":reader.observation["start"]+1})
                        pipe.send(dict(mechanism="adaptive",reader=reader,winner=winner,
                                       staged=staged,promotion=promotion,binding=binding))
                        response = receive(pipe)
                        trace = temp/"attempts.json"
                        pipe.send(trace)
                        if receive(pipe) != "archived":
                            raise RuntimeError("Native proof archive incomplete")
                        attempts=json.loads(trace.read_text())
                    return dict(route=response["route"],complete=response["proof"]["complete"],
                                guard_timing=response["guard_timing"],
                                attempts=[dict(route=a.get("route"),error=a.get("error"),
                                    decoded_B=(a.get("capture") or {}).get("read_bytes")) for a in attempts])
                accepted = attempt(False)
                sidecars_before = sorted(temp.glob("wal-io-*.json"))
                denied = attempt(True)
                if (not accepted["complete"] or denied["complete"] or len(sidecars_before)!=1
                        or sorted(temp.glob("wal-io-*.json"))!=sidecars_before or receipt["value"]!=oracle):
                    raise RuntimeError(f"Promoted native proof controls failed: {accepted}, {denied}")
                print(json.dumps(dict(decision=decision, floor=binding["floor"], cut=binding["replay_end"],
                     prefix_files=len(staged.summaries),oracle=oracle,accepted=accepted,rejected=denied,
                     native=json.loads(sidecars_before[0].read_text()),gateway_exercised=False),indent=2))


if __name__ == "__main__":
    main()
