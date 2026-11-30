"""Fixed serving and companion schedules for the operating-envelope comparison."""
from dataclasses import replace
from threading import Event
import time

from companion_workload import Companion, COMPANION_SQL, request_keys
from distributed_companion import FixedCompanion, OPEN, CLOSE
from distributed_trial import parameters


REGIMES = ("resident-high", "cold-high", "cold-spare")
COLD_ARMS = ("hardened", "page", "demand12", "demand4")
CAP = 11_010_048


def workload(regime, policy):
    return replace(parameters(), offers_per_second=200 if regime == "cold-spare" else 5000,
                   batch_hold_s=.004 if policy == "demand4" else .012)


def lane_rate(regime):
    return 1 if regime == "cold-spare" else 128


def plan(smoke=False):
    if smoke:
        return [(930,r,a) for r,a in (("resident-high","hardened"),("resident-high","trusted"),
                ("cold-high","page"),("cold-high","hardened"),("cold-spare","demand12"),("cold-spare","demand4"))]
    order = []
    resident = ("trusted","hardened","page","demand12")
    regimes = ((0,1,2),(2,1,0),(1,2,0),(0,2,1))
    for i, block in enumerate(range(931,935)):
        for pos in regimes[i]:
            regime = REGIMES[pos]
            variants = resident if pos==0 else COLD_ARMS
            arms = [variants[(j+i+pos)%4] for j in (0,1,3,2)]
            order.extend((block,regime,arm) for arm in arms)
    return order


class ChallengeCompanion(FixedCompanion):
    def __init__(self, block, budget, rate, reader):
        super().__init__(block,budget)
        self.rate = rate
        self.reader = reader
        self.worker_pid = None
        self.stop_sampling = Event()

    def _sample(self, started):
        from challenge_cold import native_sample
        observations = []
        while True:
            row = self.budget.sample()
            row["native"] = native_sample(self.worker_pid,self.reader,
                                          getattr(self.budget,"scanner_group",self.budget.group))
            observations.append(row)
            if self.stop_sampling.is_set():
                return observations
            self.stop_sampling.wait(.05)

    def _read(self, conn, worker, started):
        requests = []
        offers = int((CLOSE-OPEN)*self.rate)
        for i in range(offers):
            arrival = OPEN + i/self.rate
            wait = started + arrival - time.perf_counter()
            if wait > 0:
                time.sleep(wait)
            keys = request_keys(self.block,worker,i)
            dispatch = time.perf_counter()-started
            if dispatch >= CLOSE:
                break
            count, key_sum, size = conn.execute(COMPANION_SQL,(keys,)).fetchone()
            requests.append({"number":i,"arrival":arrival,"start":dispatch,"end":time.perf_counter()-started,
                             "count":count,"sum":key_sum,"bytes":size})
        return {"worker":worker,"backend_pid":self.backend_pids[worker],"offered":offers,
                "requests":requests,"undispatched":offers-len(requests)}

    def finish(self):
        result = Companion.finish(self)
        self.stop_sampling.set()
        result.update(clock_origin=self.origin,resource_points=self.monitor_future.result(),
                      member_groups=self.membership,resource_after_service=self.budget.sample(),
                      settings=self.budget.settings(),lane_rate=self.rate)
        self.budget.disable()
        return result
