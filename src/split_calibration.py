"""Calibrate native companion queries on the exact PostgreSQL host."""

from dataclasses import asdict
import os
import platform
from pathlib import Path
import statistics

from pg_lab import PostgresLab
from pressure_calibration import DEADLINE_S, DURATION_S, WORKERS
from pressure_load import CompanionLoad, PressureSpec, seed_pressure_relation, write_pressure_csv
from study import PG_BIN, new_run, write_json


WORK_UNITS = 16_384
MIN_ONTIME = 0.70
MAX_ONTIME = 0.96


def _cores() -> int:
    count = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else (os.cpu_count() or 1)
    if count < 2:
        raise ValueError("The split pressure fixture needs at least two available CPUs")
    return count


def calibrate(run: Path) -> None:
    cores = _cores()
    shape = {"burst_high_s": 0.24, "burst_low_s": 0.16}
    floor = min(4000, round(375 * cores))
    nominal = round(10750 * cores / 12)
    rates = sorted({round(nominal * scale) for scale in (0.50, 0.70, 0.85, 0.95, 1.00, 1.10, 1.30, 1.55, 1.70, 1.85, 2.00, 2.25, 2.50)})
    observations = []
    min_cpu = 0.55 * cores
    selected = None
    selected_rows = []
    with PostgresLab(PG_BIN, run / "runtime") as lab:
        def connect():
            return lab.connect("primary")

        with connect() as conn:
            seed_pressure_relation(conn, WORK_UNITS)

        def observe(rate, label):
            spec = PressureSpec(
                rate, DURATION_S, DEADLINE_S, WORKERS, WORK_UNITS,
                **(shape | {"low_offers_per_second": floor} if label != "light" else {}),
            )
            rows, metrics = CompanionLoad(connect, spec).start().finish()
            raw = run / f"{len(observations) + 1:02d}-{label}-{rate}.csv"
            write_pressure_csv(raw, rows)
            result = {
                "settings": asdict(spec), "purpose": label, "offers_file": raw.name,
                "fraction": metrics["on_time"] / metrics["offered"],
                "cpu_per_scheduled_second": metrics["sampled_cpu_ns"] / 1e9 / spec.duration_s,
                **metrics,
            }
            observations.append(result)
            write_json(run / "runs.json", observations)
            print(f"{raw.stem} ontime={result['fraction']:.3f} "
                  f"cpu/s={result['cpu_per_scheduled_second']:.2f}", flush=True)
            return result

        def eligible(row):
            return (
                MIN_ONTIME <= row["fraction"] <= MAX_ONTIME
                and row["cpu_per_scheduled_second"] >= min_cpu
                and row["measured_cpu_sessions"] == WORKERS and not row["wrong"]
            )

        light = [observe(min(1000, floor), "light") for _ in range(2)]
        if all(r["fraction"] >= 0.98 and not r["wrong"] for r in light):
            low = None
            for rate in rates:
                probe = observe(rate, "sweep")
                if eligible(probe):
                    selected_rows = [observe(rate, "confirm") for _ in range(2)]
                    if all(eligible(row) for row in selected_rows):
                        selected = probe["settings"]
                        break
                if probe["fraction"] > MAX_ONTIME:
                    low = rate
                elif probe["fraction"] < MIN_ONTIME and low is not None:
                    high = rate
                    for _ in range(5):
                        rate = (low + high) // 2
                        refined = observe(rate, "refine")
                        if eligible(refined):
                            selected_rows = [observe(rate, "confirm") for _ in range(2)]
                            if all(eligible(row) for row in selected_rows):
                                selected = refined["settings"]
                                break
                        if refined["fraction"] < MIN_ONTIME:
                            high = rate
                        else:
                            low = rate
                    break

    write_json(run / "calibration.json", {
        "selected": selected, "attempts": len(observations), "source_available_cpus": cores,
        "source_hostname": platform.node(), "source_platform": platform.platform(),
        "min_cpu_per_scheduled_second": min_cpu, "light_floor": 0.98,
        "target_fraction": [MIN_ONTIME, MAX_ONTIME],
        "required_confirmations": 2,
        "confirm_average_ontime": statistics.mean(row["fraction"] for row in selected_rows)
        if selected else None,
    })


if __name__ == "__main__":
    out = new_run("split-calibration")
    print(f"Calibration directory: {out}", flush=True)
    calibrate(out)
