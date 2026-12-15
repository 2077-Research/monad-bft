"""Run serial whole-primary cuts and report verified failover timings."""

import argparse
import json
from pathlib import Path
from statistics import median
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ENDPOINTS = ("cut_to_verified_takeover_ms", "cut_to_first_verified_recovery_ms")


def summarize(attempts, windows):
    summary = []
    for stall_ms in windows:
        group = [attempt for attempt in attempts if attempt["stall_ms"] == stall_ms]
        timings = [attempt["timing"] for attempt in group if "timing" in attempt]
        row = {"stall_ms": stall_ms, "passed": len(timings), "attempted": len(group)}
        for endpoint in ENDPOINTS:
            samples = [timing[endpoint] for timing in timings]
            row[endpoint] = {
                "median": median(samples), "min": min(samples), "max": max(samples),
            } if samples else None
        summary.append(row)
    return summary


def run(args):
    manifest = json.loads((HERE / "manifest.json").read_text())
    args.output.mkdir(parents=True)
    attempts = []
    for trial in range(1, args.trials + 1):
        for stall_ms in args.stall_ms:
            name = f"{stall_ms}-{trial}"
            output = args.output / name
            command = [sys.executable, HERE / "loopback.py", output, "--batch", "4",
                       "--cut", "--stall-ms", str(stall_ms)]
            if args.reference:
                command.append("--reference")
            with (args.output / f"{name}.log").open("x") as log:
                result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT)
            attempt = {"trial": trial, "stall_ms": stall_ms, "exit_code": result.returncode}
            if result.returncode == 0:
                attempt["timing"] = json.loads((output / "timing.json").read_text())
            attempts.append(attempt)
            print(f"{name} {'passed' if result.returncode == 0 else 'failed'}", flush=True)

    report = {"manifest": manifest, "attempts": attempts,
              "summary": summarize(attempts, args.stall_ms)}
    (args.output / "sweep.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--reference", action="store_true")
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--stall-ms", type=int, nargs="+", default=[12000, 8000, 4000, 2000, 1000])
    args = parser.parse_args()
    if args.trials <= 0 or min(args.stall_ms) <= 0 or len(set(args.stall_ms)) != len(args.stall_ms):
        parser.error("use a positive trial count and distinct positive stall windows")
    run(args)
