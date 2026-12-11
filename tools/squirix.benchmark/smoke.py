"""Exercise the installed benchmark CLI against local native and RESP listeners."""

import argparse
import re
import subprocess
import time


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def run_workload(tool, endpoint, workload, *options):
    result = subprocess.run(
        [tool, endpoint, "benchmark-smoke", workload, *options],
        capture_output=True, text=True, timeout=20,
    )
    require(result.returncode == 0, f"{endpoint} {workload} failed: {result.stderr}")
    match = re.fullmatch(
        rf"{workload}: (\d+) operations, (\d+\.\d+) ops/s, p50 (\d+\.\d+) ms, p99 (\d+\.\d+) ms",
        result.stdout.strip(),
    )
    require(match is not None, f"Invalid result for {endpoint}: {result.stdout}")
    count, throughput, p50, p99 = match.groups()
    require(float(throughput) > 0, f"Expected positive throughput: {result.stdout}")
    require(float(p99) >= float(p50), f"Expected p99 to be at least p50: {result.stdout}")
    return int(count)


def fixed_count_excludes_warmup(tool, endpoint):
    started = time.monotonic()
    operations = run_workload(tool, endpoint, "get", "37", "4", "--warmup", "1")
    require(operations == 37, f"Expected 37 measured reads, got {operations}")
    require(time.monotonic() - started >= 1, "The one-second warmup ended early")


def timed_run_completes_after_warmup(tool, endpoint):
    started = time.monotonic()
    operations = run_workload(tool, endpoint, "set", "--duration", "1", "--warmup", "1", "--concurrency", "4")
    require(operations > 0, "Expected completed writes in the timed phase")
    require(time.monotonic() - started >= 2, "The two one-second phases ended early")


def rejects_conflicting_measurement_modes(tool, endpoint):
    result = subprocess.run(
        [tool, endpoint, "benchmark-smoke", "get", "37", "--duration", "1"],
        capture_output=True, text=True, timeout=20,
    )
    require(result.returncode == 2 and "Usage:" in result.stderr, "Expected argument validation error")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tool")
    parser.add_argument("native_endpoint")
    parser.add_argument("resp_endpoint")
    args = parser.parse_args()
    for protocol, endpoint in (("native", args.native_endpoint), ("resp", args.resp_endpoint)):
        for test in (fixed_count_excludes_warmup, timed_run_completes_after_warmup, rejects_conflicting_measurement_modes):
            test(args.tool, endpoint)
            print(f"PASS {protocol} {test.__name__}")


if __name__ == "__main__":
    main()
