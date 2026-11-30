"""A fixed four-lane open-loop SQL workload sharing the winner's I/O budget."""
from concurrent.futures import ThreadPoolExecutor
import time

from companion_workload import Companion, COMPANION_SQL, WORKERS, request_keys
from linux_budget import controller_path


OPEN = 2.0
CLOSE = 7.0
PER_LANE_HZ = 128
PER_LANE = int((CLOSE - OPEN) * PER_LANE_HZ)


class FixedCompanion(Companion):
    def __init__(self, block, budget):
        super().__init__(block)
        self.budget = budget

    def prepare(self, lab, winner, resources):
        super().prepare(lab, winner, resources)
        self.monitor = resources.enter_context(ThreadPoolExecutor(max_workers=1))
        self.membership = {str(pid): str(controller_path(pid)) for pid in
                           [winner.info.backend_pid, *self.backend_pids]}
        if set(self.membership.values()) != {str(self.budget.group)}:
            raise RuntimeError("Winner SQL backends escaped benchmark cgroup")

    def start(self, started):
        self.origin = started
        self.monitor_future = self.monitor.submit(self._sample, started)
        super().start(started)

    def _sample(self, started):
        observations = []
        while True:
            record = self.budget.sample()
            observations.append(record)
            if record["time_s"] >= started + CLOSE:
                return observations
            time.sleep(.05)

    def _read(self, conn, worker, started):
        requests = []
        for i in range(PER_LANE):
            arrival = OPEN + i / PER_LANE_HZ
            wait = started + arrival - time.perf_counter()
            if wait > 0:
                time.sleep(wait)
            keys = request_keys(self.block, worker, i)
            dispatched = time.perf_counter() - started
            if dispatched >= CLOSE:
                break
            count, id_sum, size = conn.execute(COMPANION_SQL, (keys,)).fetchone()
            requests.append({"number": i, "arrival": arrival, "start": dispatched,
                             "end": time.perf_counter() - started, "count": count,
                             "sum": id_sum, "bytes": size})
        return {"worker": worker, "backend_pid": self.backend_pids[worker], "offered": PER_LANE,
                "requests": requests, "undispatched": PER_LANE - len(requests)}

    def finish(self):
        result = super().finish()
        result.update(clock_origin=self.origin, resource_points=self.monitor_future.result(),
                      member_groups=self.membership, resource_after_service=self.budget.sample(),
                      settings=self.budget.settings())
        self.budget.disable()
        return result
