"""A distinct, optional winner topology using the already attached boot device."""
from pathlib import Path
import os
import shutil
import subprocess
import tempfile

from adaptive_policy import disk_device,probe_cap
from linux_budget import read_map
from study import write_json
from campaign import ProfileBudget,SpanLab,probe_parent


class SplitBudget(ProfileBudget):
    def __init__(self,run,profile):
        super().__init__(run,profile)
        self.wal_device=disk_device(Path("/var/tmp"))
        self.wal_name=(Path("/sys/dev/block")/self.wal_device).resolve(strict=True).name
        if self.device==self.wal_device:
            raise ValueError("No physically distinct WAL disk")

    def _set(self,value):
        super()._set(value)
        subprocess.run(["sudo","-n","tee",self.group/"io.max"],text=True,
                       input=f"{self.wal_device} rbps={value}\n",capture_output=True,check=True)
        current=read_map(self.group/"io.max").get(self.wal_device,"")
        if value!="max" and f"rbps={value}" not in current.split():
            raise RuntimeError("Kernel rejected the independent WAL device cap")

    def settings(self):
        return {**super().settings(),"wal_device":self.wal_device,"wal_name":self.wal_name,
                "wal_io_max":read_map(self.group/"io.max").get(self.wal_device,"")}

    def sample(self):
        base=super().sample()
        base["wal_io"]={k:int(v) for k,v in (r.split("=") for r in
                           read_map(self.group/"io.stat").get(self.wal_device,"").split())}
        base["wal_host_read_B"]=int((Path("/sys/block")/self.wal_name/"stat").read_text().split()[2])*512
        return base


class BootView:
    def __init__(self,budget):
        self.budget=budget
        self.device=budget.wal_device
        self.group=budget.group
        self.profile=budget.profile

    def __getattr__(self,name):
        return getattr(self.budget,name)

    def sample(self):
        raw=self.budget.sample()
        return {**raw,"io":raw["wal_io"],"host_device_read_bytes":raw["wal_host_read_B"]}

    def settings(self):
        raw=self.budget.settings()
        return {**raw,"device":self.device,"name":self.budget.wal_name,"io_max":raw["wal_io_max"]}


def calibrate_separate(run,budget,cap):
    with tempfile.TemporaryDirectory(dir="/var/tmp",prefix="geode-wal-probe-") as scratch:
        probe=Path(scratch)
        view=BootView(budget)
        probe_parent(probe,view)
        dest=run/"boot-probe"
        dest.mkdir()
        for label in ("parent-calibration.json","fio-capped.json","fio-uncapped.json"):
            shutil.copyfile(probe/label,dest/label)
        try:
            budget.enable()
            write_json(run/"scanner-calibration.json",probe_cap(cap,probe/"decoder-direct-test"))
        finally:
            budget.disable()


class SplitLab(SpanLab):
    """Copy the clean base backup's WAL into a private boot-disk mount before startup."""
    mount_dir=None
    boot_root=None

    def _start(self,role):
        if role=="standby" and self.mount_dir is None:
            wal=self.standby_dir/"pg_wal"
            self.boot_root=Path(tempfile.mkdtemp(dir="/var/tmp",prefix="geode-standby-wal-"))
            copy=self.boot_root/"wal"
            shutil.copytree(wal,copy)
            if disk_device(copy)==disk_device(wal):
                raise RuntimeError("Cannot bind WAL onto the data device")
            subprocess.run(["sudo","-n","mount","--bind",str(copy),str(wal)],check=True)
            self.mount_dir=wal
            if disk_device(wal)!=self.budget.wal_device or disk_device(self.standby_dir)!=self.budget.device:
                raise RuntimeError("Bound winner directories differ from budget device assignments")
            self.topology["separate_wal"]={"data_device":disk_device(self.standby_dir),
                "wal_device":disk_device(wal),"data_st_dev":self.standby_dir.stat().st_dev,
                "wal_st_dev":wal.stat().st_dev,"bind_st_ino":wal.stat().st_ino,
                "original_boot_st_ino":copy.stat().st_ino,"wal_directory_is_symlink":wal.is_symlink()}
        return super()._start(role)

    def close(self):
        super().close()
        if self.mount_dir is not None:
            subprocess.run(["sudo","-n","umount",str(self.mount_dir)],check=True)
            self.mount_dir=None
        if self.boot_root is not None:
            if self.boot_root.parent!=Path("/var/tmp") or not self.boot_root.name.startswith("geode-standby-wal-"):
                raise RuntimeError("Unexpected owned boot directory")
            shutil.rmtree(self.boot_root)
            self.boot_root=None
