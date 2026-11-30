"""Check retained Compute Engine placement snapshots around a counted split run."""

import argparse
from datetime import datetime, timedelta, timezone
import ipaddress
import json
from pathlib import Path

from audit_scale import load, require, sha256


ROLES = ("source", "driver")
DOMAINS = {"source": 1, "driver": 2}


def utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    require(parsed.utcoffset() == timedelta(0), "expected a UTC timestamp")
    return parsed


def inspect(snapshot: dict) -> dict:
    """Bind the guest endpoints to the raw provider records in one snapshot."""
    evidence = snapshot["evidence"]
    require(evidence["provider"] == "Google Compute Engine", "unexpected provider")
    observed = utc(evidence["observed_at_utc"])
    group = evidence["placement_policy"]
    policy = group["selfLink"]
    require(group["groupPlacementPolicy"]["availabilityDomainCount"] == len(ROLES),
            "wrong spread placement domain count")
    project = evidence["project"]
    zone = evidence["zone"]
    region = zone.rsplit("-", 1)[0]
    policy_link = "/projects/{}/regions/{}/resourcePolicies/{}".format(project, region, group["name"])
    require(policy.endswith(policy_link), "spread policy is outside the recorded project or region")

    bindings = {}
    for role in ROLES:
        node = snapshot[role]
        instance = evidence[f"{role}_instance"]
        scheduling = instance["resourceStatus"]["scheduling"]
        domain = int(scheduling["availabilityDomain"])
        interface = instance["networkInterfaces"][0]
        private_ip = ipaddress.ip_address(interface["networkIP"])
        expiration = utc(scheduling["terminationTimestamp"])
        created = datetime.fromisoformat(instance["creationTimestamp"])
        require(instance["zone"].endswith(f"/projects/{project}/zones/{zone}"),
                f"{role} instance is outside the recorded project or zone")
        require(domain == DOMAINS[role] and node["placement_id"] == f"{policy}#domain-{domain}"
                and node["instance_id"] == instance["id"] and node["private_ip"] == str(private_ip)
                and node["hostname"].split(".", 1)[0] == instance["name"],
                f"{role} endpoint does not bind the provider placement")
        require(instance["status"] == "RUNNING" and instance["resourcePolicies"] == [policy]
                and instance["description"] == group["description"]
                and instance["labels"]["gcr-study"] == "split"
                and instance["scheduling"]["instanceTerminationAction"] == "DELETE"
                and not instance.get("serviceAccounts")
                and any(disk.get("boot") and disk.get("autoDelete") for disk in instance["disks"])
                and private_ip.version == 4 and private_ip.is_private
                and created <= observed < expiration,
                f"{role} VM lifecycle or placement evidence is inconsistent")
        bindings[role] = {
            "hostname": node["hostname"], "instance_name": instance["name"],
            "instance_id": instance["id"], "domain": domain, "private_ip": str(private_ip),
            "machine_type": instance["machineType"], "cpu_platform": instance.get("cpuPlatform"),
            "network": interface["network"], "created": created.isoformat(),
            "termination_at": expiration.isoformat(), "run_label": instance["labels"]["gcr-run"],
        }
    for key in ("hostname", "instance_name", "instance_id", "domain", "private_ip"):
        require(len({node[key] for node in bindings.values()}) == len(ROLES), f"shared {key}")
    for key in ("machine_type", "network", "run_label", "termination_at"):
        require(len({node[key] for node in bindings.values()}) == 1, f"unmatched {key}")
    return {"observed_at": observed, "project": project, "zone": zone,
            "policy_id": group["id"], "policy_link": policy, "bindings": bindings}


def audit_placement(run: Path, before_path: Path, after_path: Path, *,
                    preserve_decision_time: bool = False) -> dict:
    protocol = load(run / "protocol.json")
    before_raw = load(before_path)
    require(not protocol["rehearsal"] and protocol["placement"] == before_raw,
            "pre-run provider snapshot must be frozen in the counted protocol")
    before, after = inspect(before_raw), inspect(load(after_path))
    for key in ("project", "zone", "policy_id", "policy_link"):
        require(before[key] == after[key], f"{key} changed across snapshots")
    cpu_platform_changes = {}
    for role in ROLES:
        old, new = before["bindings"][role], after["bindings"][role]
        require({key: val for key, val in old.items() if key != "cpu_platform"}
                == {key: val for key, val in new.items() if key != "cpu_platform"},
                f"{role} placement or lifecycle changed")
        if old["cpu_platform"] != new["cpu_platform"]:
            cpu_platform_changes[role] = [old["cpu_platform"], new["cpu_platform"]]
    require(protocol["driver_hostname"] == before["bindings"]["driver"]["hostname"],
            "recorded driver does not match provisioned guest")
    arm_rows = load(run / "episodes.json")
    require(len(arm_rows) == 64 and all(
        row["source"]["hostname"] == before["bindings"]["source"]["hostname"]
        and row["transport"] == "private-tcp" for row in arm_rows
    ), "counted episodes do not use the provisioned source and private route")

    started = datetime.strptime(run.name, "%Y%m%dT%H%M%S%fZ").replace(tzinfo=timezone.utc)
    # Each write acknowledgment is a sequential lower bound on one episode's duration.
    earliest_end = started + timedelta(seconds=sum(row["write_ack_s"] for row in arm_rows))
    require(before["observed_at"] <= started and earliest_end < after["observed_at"] + timedelta(seconds=1),
            "placement timestamps cannot bracket the counted episodes")
    decision = run / "decision.json"
    require(decision.is_file(), "no counted decision artifact")
    end = None
    if preserve_decision_time:
        end = datetime.fromtimestamp(decision.stat().st_mtime, timezone.utc)
        require(earliest_end <= end < after["observed_at"] + timedelta(seconds=1),
                "preserved decision modification timestamp falls outside the placement snapshots")
    return {
        "provider": "Google Compute Engine", "project": before["project"], "zone": before["zone"],
        "before": {"sha256": sha256(before_path), "observed_at_utc": before["observed_at"].isoformat()},
        "after": {"sha256": sha256(after_path), "observed_at_utc": after["observed_at"].isoformat()},
        "counted_run_started_utc": started.isoformat(),
        "counted_decision_mtime_utc": end.isoformat() if end else None,
        "decision_sha256": sha256(decision),
        "placements": before["bindings"], "policy_id": before["policy_id"],
        "reported_cpu_platform_changes": cpu_platform_changes,
        "scope": "Retained provider snapshots and episode endpoint bindings checked. No continuous host telemetry.",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--before", type=Path, required=True)
    parser.add_argument("--after", type=Path, required=True)
    parser.add_argument("--decision-mtime-preserved", action="store_true",
                        help="Bind the snapshots to the decision timestamp preserved by artifact transfer")
    args = parser.parse_args()
    result = audit_placement(args.run, args.before, args.after,
                             preserve_decision_time=args.decision_mtime_preserved)
    destination = args.run / "independent-placement-audit.json"
    destination.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(f"Verified retained placement snapshots. {destination}")


if __name__ == "__main__":
    main()
