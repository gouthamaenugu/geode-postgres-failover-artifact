"""Select a controls-only SQL pressure point before opening held-out traces."""

from dataclasses import asdict
from pathlib import Path
import statistics

from pg_lab import PostgresLab
from pressure_load import CompanionLoad, PressureSpec, seed_pressure_relation, write_pressure_csv
from study import PG_BIN, write_json


RATES = (1000, 2000, 4000, 8000, 12000, 16000)
WORK_UNITS = (4096, 16384)
KNEE_RATES = (9800, 9850, 9900, 9950, 10000, 10050)
BURST_RATES = (10_500, 11_500, 12_500, 13_500, 14_500)
FINE_BURST_RATES = (10_750, 11_000, 11_250)
BURST_SHAPE = {"burst_high_s": 0.24, "burst_low_s": 0.16, "low_offers_per_second": 4_500}
DURATION_S = 1.6
DEADLINE_S = 0.035
WORKERS = 12
MIN_CORES = 4
LOW_ONTIME = 0.70
HIGH_ONTIME = 0.98


def calibrate(root: Path, *, refine_knee: bool = False, burst: bool = False, fine_burst: bool = False) -> PressureSpec | None:
    root.mkdir(exist_ok=False)
    runs = []
    selected = None
    max_ontime = 0.96 if refine_knee or burst else HIGH_ONTIME

    with PostgresLab(PG_BIN, root / "runtime") as lab:
        def connect():
            return lab.connect("primary")

        with connect() as conn:
            seed_pressure_relation(conn, max(WORK_UNITS))

        def observe(rate, units, purpose):
            shape = BURST_SHAPE if burst and purpose != "light" else {}
            spec = PressureSpec(rate, DURATION_S, DEADLINE_S, WORKERS, units, **shape)
            observations, metrics = CompanionLoad(connect, spec).start().finish()
            raw = root / f"{len(runs) + 1:02d}-{purpose}-{units}-{rate}.csv"
            write_pressure_csv(raw, observations)
            result = {
                "settings": asdict(spec), "purpose": purpose, "offers_file": raw.name,
                "fraction": metrics["on_time"] / metrics["offered"],
                "average_cpu_cores": metrics["sampled_cpu_ns"] / 1e9 / spec.duration_s,
                **metrics,
            }
            runs.append(result)
            write_json(root / "runs.json", runs)
            print(f"cal {purpose} units={units} rate={rate} on_time={result['fraction']:.3f} "
                  f"pg_cores={result['average_cpu_cores']:.2f}", flush=True)
            return result

        work_sizes = WORK_UNITS[-1:] if refine_knee or burst else WORK_UNITS
        if burst:
            rates = FINE_BURST_RATES if fine_burst else BURST_RATES
        else:
            rates = KNEE_RATES if refine_knee else RATES
        for units in work_sizes:
            probes = []
            for rate in rates:
                probe = observe(rate, units, "sweep")
                probes.append(probe)
                if not (refine_knee or burst) and rate > RATES[0] and probe["fraction"] <= max_ontime:
                    break

            if not (refine_knee or burst) and probes[-1]["fraction"] < LOW_ONTIME and len(probes) >= 2:
                low = probes[-2]["settings"]["offers_per_second"]
                high = probes[-1]["settings"]["offers_per_second"]
                for _ in range(4):
                    rate = (low + high) // 2
                    probe = observe(rate, units, "refine")
                    probes.append(probe)
                    if probe["fraction"] < LOW_ONTIME:
                        high = rate
                    elif probe["fraction"] > max_ontime:
                        low = rate
                    else:
                        break

            for probe in probes:
                if not (LOW_ONTIME <= probe["fraction"] <= max_ontime
                        and probe["average_cpu_cores"] >= MIN_CORES and not probe["wrong"]):
                    continue
                rate = probe["settings"]["offers_per_second"]
                light = min(rate // 2, RATES[0])
                low_load = [observe(light, units, "light") for _ in range(2)]
                high_load = [observe(rate, units, "confirm") for _ in range(2)]
                if (statistics.mean(row["fraction"] for row in low_load) >= HIGH_ONTIME
                        and LOW_ONTIME <= statistics.mean(row["fraction"] for row in high_load) <= max_ontime
                        and statistics.mean(row["average_cpu_cores"] for row in high_load) >= MIN_CORES
                        and all(row["measured_cpu_sessions"] == WORKERS and not row["wrong"]
                                for row in (*low_load, *high_load))):
                    selected = PressureSpec(**probe["settings"])
                    break
            if selected is not None:
                break

    write_json(root / "calibration.json", {
        "selected": asdict(selected) if selected else None, "attempts": len(runs),
        "light_fraction_min": HIGH_ONTIME, "target_fraction_min": LOW_ONTIME,
        "target_fraction_max": max_ontime, "refine_knee": refine_knee, "burst": burst, "fine_burst": fine_burst, "minimum_backend_cpu_cores": MIN_CORES,
    })
    return selected


if __name__ == "__main__":
    import argparse
    from study import new_run

    parser = argparse.ArgumentParser(description=__doc__)
    switches = parser.add_mutually_exclusive_group()
    switches.add_argument("--refine-knee", action="store_true")
    switches.add_argument("--burst", action="store_true")
    parser.add_argument("--fine-burst", action="store_true")
    args = parser.parse_args()
    if args.fine_burst and not args.burst:
        parser.error("--fine-burst requires --burst")
    run = new_run("pressure-calibration")
    print(f"Calibration path: {run}", flush=True)
    result = calibrate(run / "controls-only", refine_knee=args.refine_knee,
                       burst=args.burst, fine_burst=args.fine_burst)
    print("Selected:", asdict(result) if result else None, flush=True)
