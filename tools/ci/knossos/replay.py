"""Offline Knossos replay. A zero exit requires all controls and every real register to agree."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from controls import controls
from history import convert, edn, require

HERE = Path(__file__).resolve().parent


def digest(data):
    return hashlib.sha256(data).hexdigest()


def new_report():
    return dict(knossos="0.3.15", clojure="1.12.4", verdict="BLOCKED")


def replay(args, report):
    raw = args.history.read_bytes()
    report["inputSha256"] = digest(raw)
    run_checker(args, report, [("input.history.json", raw)])


def run_checker(args, report, inputs, extra=()):
    output = args.output
    histories = []
    expected = []
    cases = []
    manifest = []

    def add(name, data, valid, control=False):
        with (output / name).open("xb") as file:
            file.write(data)
        converted = convert(data)
        require(converted and (not control or len(converted) == 1), "missing register or ambiguous control")
        manifest.append(dict(path=name, sha256=digest(data), expected=valid))
        for item in converted:
            cases.append(dict(path=name, key=item["key"], namespace=item["namespace"], events=len(item["events"])))
            expected.append(valid)
        histories.extend(converted)

    for name, valid, data in controls():
        add(name + ".control.json", data, valid, control=True)
    require(inputs or extra, "no real histories")
    for name, raw in inputs:
        add(name, raw, True)

    for name, raw, registers, valid in extra:
        require(registers, "no cases for " + name)
        with (output / name).open("xb") as file:
            file.write(raw)
        manifest.append(dict(path=name, sha256=digest(raw), expected=valid))
        for item in registers:
            cases.append(dict(path=name, key=item["key"], namespace=item["namespace"], events=len(item["events"])))
            expected.append(valid)
            histories.append(item)

    encoded = json.dumps(manifest, indent=2).encode()
    (output / "cases.json").write_bytes(encoded)
    report["manifestSha256"] = digest(encoded)
    events = output / "events.edn"
    events.write_bytes(edn(histories).encode("utf-8"))
    report.update(eventsSha256=digest(events.read_bytes()), cases=cases)

    # The job supplies a previously resolved classpath. No package manager runs during replay.
    cp = args.classpath_file.read_text(encoding="utf-8").strip()
    jars = [Path(entry) for entry in cp.split(os.pathsep)]
    require(all(jar.is_file() and jar.suffix == ".jar" for jar in jars), "expected an offline JAR classpath")
    for name in ("knossos", "clojure"):
        package = f"{name}-{report[name]}.jar"
        require([jar.name for jar in jars if jar.name.startswith(name + "-")] == [package],
                "missing or ambiguous dependency " + package)
    report["dependencies"] = [{"jar": jar.name, "sha256": digest(jar.read_bytes())} for jar in jars]
    with (output / "knossos.out").open("wb") as log, (output / "knossos.err").open("wb") as err:
        subprocess.run(["java", "-Dfile.encoding=UTF-8", "-cp", cp, "clojure.main",
                        str(HERE / "check.clj"), str(events)], stdout=log, stderr=err,
                       timeout=args.timeout, check=True)
    lines = [line for line in (output / "knossos.out").read_text(encoding="utf-8").splitlines()
             if line.startswith("KNOSSOS ")]
    require(len(lines) == len(cases), "missing or extra verdicts")
    for i, (line, case, valid) in enumerate(zip(lines, cases, expected)):
        case["expected"] = "PASS" if valid else "REJECT"
        case["actual"] = line
        require(line == f"KNOSSOS {i} {case['expected']}", f"unexpected verdict for input {i}")
    report["verdict"] = "PASS"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("history", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--classpath-file", type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    report = new_report()
    try:
        require(args.timeout > 0, "timeout must be positive")
        replay(args, report)
    except (OSError, ValueError, TypeError, subprocess.SubprocessError) as failure:
        report["error"] = str(failure)
        print(failure, file=sys.stderr)
        return 1
    finally:
        (args.output / "report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
