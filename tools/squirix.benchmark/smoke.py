"""Exercise the installed benchmark CLI against local native and RESP listeners."""

import argparse
import json
import math
from pathlib import Path
import re
import subprocess
import tempfile
import time


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def invoke(tool, endpoint, workload, *options):
    return subprocess.run(
        [tool, endpoint, "benchmark-smoke", workload, *options],
        capture_output=True, text=True, timeout=20,
    )


def run_workload(tool, endpoint, workload, *options):
    result = invoke(tool, endpoint, workload, *options)
    require(result.returncode == 0, f"{endpoint} {workload} failed: {result.stderr}")
    require(not result.stderr, f"Unexpected diagnostics: {result.stderr}")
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
    result = invoke(tool, endpoint, "get", "37", "--duration", "1", "--format", "json")
    require(result.returncode == 2 and "Usage:" in result.stderr and not result.stdout, "Expected diagnostics only on stderr")


def explicit_text_uses_the_default_layout(tool, endpoint):
    require(run_workload(tool, endpoint, "set", "7", "4", "--format", "text") == 7, "Expected seven measured writes")


def parse_json_report(tool, endpoint, workload, *options):
    result = invoke(tool, endpoint, workload, *options, "--format", "json")
    require(result.returncode == 0 and not result.stderr, f"Expected a clean JSON result: {result.stderr}")
    report = json.loads(result.stdout)
    scheme = endpoint.split(":", 1)[0].lower()
    require(report["schemaVersion"] == 1, "Expected schema version 1")
    require(report["protocol"] == ("resp" if scheme in ("redis", "rediss") else "sdk"), "Wrong protocol")
    require(report["tls"] is (scheme in ("https", "rediss")), "Wrong TLS flag")
    require(report["workload"] == workload and report["concurrency"] == 4, "Wrong workload or worker count")
    elapsed, operations = report["elapsedSeconds"], report["operations"]
    require(elapsed > 0 and operations > 0, "Expected measured work and elapsed time")
    require(math.isclose(report["opsPerSecond"], operations / elapsed), "Throughput does not match the counters")
    require(0 <= report["p50Ms"] <= report["p99Ms"], "Expected ordered latency percentiles")
    print(f"JSON {report['protocol']} {workload}: {result.stdout.strip()}")
    return report


def json_reports_fixed_operation_count(tool, endpoint):
    report = parse_json_report(tool, endpoint, "get", "37", "4", "--warmup", "1")
    require(report["operations"] == report["requestedOperations"] == 37, "Expected exactly 37 measured reads")
    require(report["warmupSeconds"] == 1 and report["durationSeconds"] is None, "Incorrect fixed-run settings")


def json_reports_timed_run(tool, endpoint):
    report = parse_json_report(tool, endpoint, "set", "--duration", "1", "--concurrency", "4")
    require(report["durationSeconds"] == 1 and report["elapsedSeconds"] >= 1, "Expected at least one measured second")
    require(report["requestedOperations"] is None and report["warmupSeconds"] == 0, "Incorrect timed-run settings")


def rejects_invalid_format(tool, endpoint):
    result = invoke(tool, endpoint, "get", "--format", "csv")
    require(result.returncode == 2 and "--format text" in result.stderr and not result.stdout, "Expected format error on stderr")


def writes_selected_format_to_file(tool, endpoint):
    with tempfile.TemporaryDirectory(prefix="squirix-bench-output-") as directory:
        output_dir = Path(directory)
        json_path = output_dir / "benchmark report.json"
        result = invoke(tool, endpoint, "get", "37", "4", "--format", "json", "--output", str(json_path))
        require(result.returncode == 0 and not result.stdout and not result.stderr, f"JSON file output failed: {result.stderr}")
        report = json.loads(json_path.read_text(encoding="utf-8"))
        require(report["schemaVersion"] == 1 and report["operations"] == 37, "Incorrect report in the JSON file")

        text_path = output_dir / "report.txt"
        result = invoke(tool, endpoint, "set", "7", "4", "--output", str(text_path))
        require(result.returncode == 0 and not result.stdout and not result.stderr, f"Text file output failed: {result.stderr}")
        require(text_path.read_text(encoding="utf-8").startswith("set: 7 operations, "), "Incorrect report in the text file")
        require(sorted(path.name for path in output_dir.iterdir()) == [json_path.name, text_path.name], "Found a temporary report file")


def preserves_an_existing_file(tool, endpoint):
    with tempfile.TemporaryDirectory(prefix="squirix-bench-output-") as directory:
        output_dir = Path(directory)
        report_path = output_dir / "existing.json"
        report_path.write_text("Existing report\n", encoding="utf-8")
        result = invoke(tool, endpoint, "get", "1", "1", "--format", "json", "--output", str(report_path))
        require(result.returncode == 1 and not result.stdout and report_path.name in result.stderr, "Expected a file error on stderr")
        require(report_path.read_text(encoding="utf-8") == "Existing report\n", "The existing report was modified")
        require(list(output_dir.iterdir()) == [report_path], "Found an incomplete report file")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tool")
    parser.add_argument("native_endpoint")
    parser.add_argument("resp_endpoint")
    args = parser.parse_args()
    for protocol, endpoint in (("native", args.native_endpoint), ("resp", args.resp_endpoint)):
        for test in (fixed_count_excludes_warmup, timed_run_completes_after_warmup, rejects_conflicting_measurement_modes,
                     explicit_text_uses_the_default_layout, json_reports_fixed_operation_count, json_reports_timed_run, rejects_invalid_format,
                     writes_selected_format_to_file, preserves_an_existing_file):
            test(args.tool, endpoint)
            print(f"PASS {protocol} {test.__name__}")


if __name__ == "__main__":
    main()
