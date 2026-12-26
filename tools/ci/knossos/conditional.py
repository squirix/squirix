"""Replay the exact parallel-client or versioned histories, including refusals."""

import argparse
import json
from pathlib import Path
import subprocess
import sys

from history import integer, require, unique_fields
from replay import new_report, run_checker


def events_for(call, identity):
    cmd, result = call["command"], call["result"]
    outcomes = {"GET": ("value",), "SET": ("ack",), "ADD": ("ack", "exists"),
                "CAS": ("ack", "exists", "unknown"), "DELETE": ("ack",)}
    require(cmd in outcomes and (result == "refused" or result in outcomes[cmd]), "unexpected response")
    start, end = call["invoked"], call["completed"]
    require(integer(start) and integer(end) and 0 < start < end, "bad operation interval")
    status = {"refused": "fail", "unknown": "info"}.get(result, "ok")
    if result != "refused" and cmd != "DELETE":
        require(isinstance(call["value"], str), "missing value")
    if cmd == "CAS":
        require(call.get("expected"), "missing CAS token")
    value = [cmd, identity, call.get("value"), call.get("expected"), result, call.get("token")]
    # A transport attempt is a distinct process even when its logical ID is reused.
    fields = dict(process=start, attempt=start, f="conditional", value=value)
    return [dict(fields, time=start, type="invoke"), dict(fields, time=end, type=status)]


def convert(raw, versioned=False):
    rows = [json.loads(line, object_pairs_hook=unique_fields) for line in raw.splitlines()]
    require(rows, "no rows")
    if versioned:
        require(len(rows) == 1, "duplicate version history")
        witness = rows[0]
        require(witness["replicas"] in (3, 5) and witness["checkpoint"] > 0
                and witness["afterRestart"] > witness["beforeRestart"] > 0, "missing snapshot or restart")
    else:
        require([r["phase"] for r in rows[-2:]] == ["cold-restart", "verified-cold-restart"],
                "missing cold readback")
    registers = {}
    positions = set()
    previous = 0
    for row in rows:
        stop = row["position"]
        require(integer(stop) and stop > previous, "invalid boundary")
        positions.add(stop)
        for call in row["clients"]:
            key = call["cache"], call["key"]
            identity = call["operation"] if versioned else str(call["invoked"])
            require(isinstance(identity, str) and identity and all(key), "missing identity")
            if versioned and call["command"] == "GET":
                require(call.get("token"), "missing observed version")
            events = events_for(call, identity)
            for event in events:
                t = event["time"]
                require(previous < t < stop and t not in positions, "duplicate or misplaced event")
                positions.add(t)
            registers.setdefault(key, []).extend(events)
        previous = stop
    require(registers and len(positions) == previous, "missing event")
    if versioned:
        require(len(registers) == 1, "mixed version history")
        verify_schedule(rows[0]["clients"])
    return [dict(namespace=cache, key=key, conditional=True, initial=None,
                 events=sorted(events, key=lambda e: e["time"])) for (cache, key), events in registers.items()]


def verify_schedule(calls):
    calls = sorted(calls, key=lambda c: c["invoked"])
    lost = [c for c in calls if c["result"] == "unknown"]
    require(len(lost) == 1, "missing lost response")
    first = lost[0]
    retries = [c for c in calls if c["operation"] == first["operation"] and c["result"] == "ack"]
    require(len(retries) == 2 and retries[0]["invoked"] > first["completed"], "missing retry")
    require(any(c["command"] == "GET" and first["invoked"] < c["invoked"] < c["completed"] < first["completed"]
                and c["value"] == first["value"] for c in calls), "missing committed read during response loss")
    seen = set()
    for call in calls:
        if call["operation"] != first["operation"]:
            require(call["operation"] not in seen, "reused operation identity")
        seen.add(call["operation"])
    for item in retries:
        require(all(item[k] == first[k] for k in ("command", "expected", "value")), "changed retry")
    for cmd in ("ADD", "CAS"):
        require(any(a["command"] == b["command"] == cmd and a["operation"] != b["operation"]
                    and a["invoked"] < b["completed"] and b["invoked"] < a["completed"]
                    and a.get("expected") == b.get("expected") and a["result"] == "ack"
                    and b["result"] == "exists" for a in calls for b in calls), "missing race " + cmd)
    deletes = [i for i, c in enumerate(calls) if c["command"] == "DELETE"]
    require(len(deletes) == 1 and deletes[0] > 0, "missing deletion")
    before = calls[deletes[0] - 1]
    after = calls[deletes[0] + 1:]
    require(before["command"] == "GET" and [c["command"] for c in after] == ["ADD", "ADD", "CAS", "GET"]
            and before["value"] == after[0]["value"] == after[1]["value"] == after[-1]["value"]
            and after[2]["expected"] == before["token"] and after[2]["result"] == "exists"
            and after[-1]["token"] != before["token"], "missing recreation witness")


def controls():
    write = ["SET", "s", "a", None, "ack", None]
    read = ["GET", "g", "a", None, "value", "v1"]
    cas = ["CAS", "u", "b", "v1", "ack", None]
    after = ["GET", "r", "b", None, "value", "v2"]
    delete = ["DELETE", "d", None, None, "ack", None]
    for name, valid, tail in (
        ("lost-retry", True, [[*cas[:4], "unknown", None], after, cas, after]),
        ("stale", False, [cas, read]),
        ("double-win", False, [cas, ["CAS", "other", "c", "v1", "ack", None]]),
        ("duplicate-effect", False, [cas, after, cas, [*after[:5], "v3"]]),
        ("resurrection", False, [delete, read]),
        ("reused-token", False, [delete, ["SET", "s2", "a", None, "ack", None], read]),
        ("duplicate-create", False, [["ADD", "other", "c", None, "ack", None]]),
    ):
        events = []
        for i, (cmd, op, value, expected, result, token) in enumerate([write, read, *tail]):
            events.extend(events_for(dict(command=cmd, invoked=i*2+1, completed=i*2+2,
                                          value=value, expected=expected, result=result, token=token), op))
        cases = [dict(namespace="control", key=name, conditional=True, initial=None, events=events)]
        yield name + ".json", json.dumps(cases).encode(), cases, valid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--versioned", action="store_true")
    parser.add_argument("--classpath-file", type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    args.output = args.root / "conditional-replay"
    args.output.mkdir(exist_ok=False)
    report = new_report()
    try:
        paths = sorted(args.root.glob("versioned-rf*.jsonl" if args.versioned else "parallel-*.jsonl"))
        require(len(paths) == (2 if args.versioned else 13), "incomplete input set")
        if args.versioned:
            require([p.name for p in paths] == ["versioned-rf3.jsonl", "versioned-rf5.jsonl"], "wrong RF set")
        extra = list(controls())
        for path in paths:
            raw = path.read_bytes()
            if args.versioned:
                require(path.name == f'versioned-rf{json.loads(raw)["replicas"]}.jsonl', "mismatched replica count")
            extra.append((path.name, raw, convert(raw, args.versioned), True))
        run_checker(args, report, [], extra)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        report["error"] = str(error)
        print(error, file=sys.stderr)
        return 1
    finally:
        (args.output / "report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
