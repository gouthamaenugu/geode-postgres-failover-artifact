"""Exercise the real remote Geode gateway and capture owner, epoch and CPU evidence."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from matched_serving import probe_gateway
from third_host_geode import RemoteGeodeCluster


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("alias")
    parser.add_argument("remote_project",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("--ssh-config",type=Path)
    parser.add_argument("--java",default="java")
    parser.add_argument("--javac",default="javac")
    args=parser.parse_args()
    args.out.mkdir(parents=True,exist_ok=False)
    with RemoteGeodeCluster(args.alias,args.remote_project,args.out,ssh_config=args.ssh_config,
                            java=args.java,javac=args.javac) as cluster:
        first=cluster.remote_census()
        cluster.foreground=[]
        result=probe_gateway(cluster)
        epoch2={"kind":"sql-rebuild","epoch":2,"origin":"smoke","relation":"1/2/3",
                "replay_end":100,"complete":True}
        stale=cluster.query(["1"],1,"rebuilt",before_delivery=lambda:cluster.install(epoch2))
        assert stale["1"]["reason"]=="stale-epoch"
        assert not cluster.put({"1":{"value":"foreign"}},expected_epoch=1)
        after=cluster.remote_census()
        members=sorted({row["member"] for row in result["rebuild"].values() if row.get("member")})
        assert members==["member-a","member-b"]
        cpu={a["role"]:sum(a[k]-b[k] for k in ("system_ns","user_ns"))
             for a,b in zip(after["processes"],first["processes"],strict=True)}
        assert min(cpu.values())>=0 and sum(cpu.values())>0
        evidence={"uncounted":True,"scope":"one authenticated driver-to-cache connection",
                  "before":first,"after":after,"cpu_ns":cpu,"owners":members,
                  "gateway_probe":result,"late_delivery":stale,"stale_put_applied":False,
                  "owner_replies":cluster.foreground,"stdio_bytes":cluster._ipc_bytes.copy()}
        (args.out/"result.json").write_text(json.dumps(evidence,indent=2)+"\n")
        print(json.dumps({"owners":members,"cpu_ns":cpu,"result":str(args.out/"result.json")}))
if __name__=="__main__":
    main()
