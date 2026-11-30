"""Disjoint historical and held-out Geode traces and a frozen cost forecast."""

from collections import Counter
import random

from evidence import receipt_on_cut
from pilot import Offer
from pressure_controls import rank_hot_keys


WORKLOADS = ("stable", "shift")
ARMS = ("summary", "hot", "bulk", "demand")
# Four-arm Williams design balances order and first-order carry-over.
BASE_ORDER = (0, 1, 3, 2)
ORDERS = tuple(
    tuple(ARMS[(index + offset) % len(ARMS)] for index in BASE_ORDER)
    for offset in range(len(ARMS))
) * 2
HISTORY_SEEDS = (82111, 82157, 82201, 82223)
HOLDOUT_SEED = 74_900
FORECAST_SKIP_S = 0.25
BULK_REQUESTS = 484
REQUESTS_PER_FALLBACK = 4.65


def trace_keys(p, workload: str, seed: int, *, historical: bool) -> list[str]:
    allocator = random.Random(6107)
    population = [str(key) for key in range(1, p.resident_keys + 1)]
    allocator.shuffle(population)
    hot = population[:128]
    if workload == "shift" and not historical:
        hot = hot[:64] + population[128:192]
    hot_set = set(hot)
    cold = [key for key in population if key not in hot_set]
    rng = random.Random(seed)
    rng.shuffle(cold)
    cold_iter = iter(cold)
    if workload == "stable":
        hot_fraction = 0.90
    else:
        hot_fraction = 0.25 if historical else 0.20
    count = round(p.offers_per_second * p.duration_s)
    return [rng.choice(hot) if rng.random() < hot_fraction else next(cold_iter) for _ in range(count)]


def offered(p, workload: str, block: int) -> list[Offer]:
    keys = trace_keys(p, workload, HOLDOUT_SEED + block, historical=False)
    return [Offer(key, number / p.offers_per_second) for number, key in enumerate(keys)]


def _historical_prefetch_cost(trace: list[str], staged: list[str], batch_size: int) -> int:
    seen = set(staged)
    requests = len(seen)
    batches = int(bool(seen))
    for start in range(0, len(trace), batch_size):
        new = set(trace[start:start + batch_size]) - seen
        if new:
            batches += 1
            requests += len(new)
            seen.update(new)
    return requests + 8 * batches


def train(p, workload: str) -> tuple[dict, list[list[str]]]:
    history = [trace_keys(p, workload, seed, historical=True) for seed in HISTORY_SEEDS]
    rank = rank_hot_keys(history, resident_keys=p.resident_keys)
    batch_size = round(p.batch_hold_s * p.offers_per_second)
    costs = {}
    for size in (32, 64, 128, 256, 512):
        costs[size] = sum(_historical_prefetch_cost(trace, rank[:size], batch_size) for trace in history)
    size = min(costs, key=lambda k: (costs[k], k))
    counts = Counter(key for trace in history for key in trace)
    return {
        "history_seeds": HISTORY_SEEDS,
        "keys": rank[:size],
        "frontier_size": size,
        "costs": costs,
        "prefetched_training_share": sum(counts[key] for key in rank[:size]) / sum(counts.values()),
    }, history


def forecast(p, proof: dict, receipts: dict[str, dict], history: list[list[str]]) -> dict:
    compatible = {
        key for key, receipt in receipts.items()
        if proof["complete"] and receipt_on_cut(receipt, proof)
        and proof["changed"].get(str(receipt["block"]), 0) <= receipt["lo"]
    }
    # Estimate demand after the common readiness period observed in prior
    # experiments. Held-out keys and completion times are absent from this call.
    skip = round(FORECAST_SKIP_S * p.offers_per_second)
    misses = [len(set(trace[skip:]) - compatible) for trace in history]
    mean = sum(misses) / len(misses)
    estimate = mean * REQUESTS_PER_FALLBACK
    return {
        "trained_fallback_unique": misses,
        "forecast_fallback_keys": mean,
        "forecast_buffer_requests": estimate,
        "bulk_buffer_reference": BULK_REQUESTS,
        "predict_less_than_bulk": estimate < BULK_REQUESTS,
    }
