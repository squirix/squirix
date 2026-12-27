"""Reconcile the nightly schedule with full histories and run one offline Knossos JVM."""

import argparse
import json
from pathlib import Path
from random import Random
import re
import subprocess
import sys
from uuid import UUID

from history import require, unique_fields
from replay import digest, new_report, run_checker

EXITS = {"graceful-stop", "kill"}
FAULTS = ("graceful-stop", "kill", "pause", "partition", "bridge", "one-way", "latency", "clock", "disk-full")
SCENARIOS = {"run": "chaos", "leader-exit": "leader-exit", "dns-loss": "leader-dns-loss"}


def parse(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_fields)


def seeded_plan(seed, replicas, scenario):
    # ChaosSchedule preserves the original integer-seeded Python shuffle. Even exit-only
    # runs consume the permutations of skipped faults before selecting the next one.
    generator = Random(seed)
    kinds = list(FAULTS)
    generator.shuffle(kinds)
    steps = []
    for kind in kinds:
        nodes = list(range(replicas))
        generator.shuffle(nodes)
        if scenario == "chaos" or kind in EXITS:
            steps.append(dict(kind=kind, nodes=nodes))
    return steps


def schedule(run, replicas, revision, scenario):
    require(run["commit"] == revision and run["scenario"] == scenario and
            type(run["replicas"]) is int and run["replicas"] == replicas and type(run["seed"]) is int,
            f"{scenario}: revision, scenario, replicas or seed mismatch")
    require(run.get("manifest_version") == 2 and run.get("initial_groups") == replicas,
            f"{scenario}: expected a range manifest and one initial group per founder")
    plan = run["schedule"]
    required = set(FAULTS) if scenario == "chaos" else EXITS
    require(len(plan) == len(required) and {item["kind"] for item in plan} == required,
            f"{scenario}: incomplete fault plan")
    require(plan == seeded_plan(run["seed"], replicas, scenario),
            f"{scenario}: recorded schedule does not match seed {run['seed']}")
    events = run["events"]
    phases = ("fault-start", "fault-active", "fault-window", "healed")
    milestones = ("register-writers-stopped", "all-nodes-stopped", "register-checkpoint-captured",
                  "full-cluster-restart", "register-readback-complete", "recovered-nodes-stopped",
                  "register-effects-captured", "audit-restart", "passed")
    observed = [e for e in events if e["event"] in phases + milestones + ("founders-ready",)]
    require([e["event"] for e in observed] == ["founders-ready"] + list(phases) * len(plan) + list(milestones)
            and events[-1]["event"] == "passed" and not any(e["event"] == "failed" for e in events),
            f"{scenario}: missing fault, recovery or completion event")
    for i, step in enumerate(plan):
        nodes = step["nodes"]
        kind = step["kind"]
        require(all(type(n) is int for n in nodes) and sorted(nodes) == list(range(replicas)),
                f"{scenario}: invalid node order at step {i}")
        # TargetLeaderAsync moves the observed leader to the front for these three faults.
        start = 1 + len(phases) * i
        for event in observed[start:start+len(phases)]:
            target = nodes
            if kind in EXITS or kind == "pause":
                leader = event["leader_before"]["node"]
                require(type(leader) is int and leader in nodes, "invalid leader before fault")
                target = [leader] + [n for n in nodes if n != leader]
            require(event["kind"] == kind and event["nodes"] == target == observed[start]["nodes"]
                    and all(type(n) is int for n in event["nodes"]),
                    f"{scenario}: observed fault differs from schedule at step {i}")
    return plan


def attempts(path, history):
    rows = parse(path.with_name(path.name + ".attempts.json").read_bytes())
    require(isinstance(rows, list) and len(rows) == len(history["writes"]), "missing SET attempt records")
    for write, record in zip(history["writes"], rows):
        key, value, start, end, ack, (client, operation, _, _, result) = write
        calls = record["Attempts"]
        require((record["Client"], record["Operation"], record["Key"], record["Value"]) ==
                (str(UUID(client)), operation, key, value),
                "SET identity or payload changed")
        require(isinstance(calls, list) and type(record["Count"]) is int and
                record["Count"] == len(calls) and (not ack or calls), "missing SET attempts")
        previous = start
        for number, call in enumerate(calls, 1):
            require(type(call["Number"]) is int and call["Number"] == number and
                    (call["Cache"], call["Operation"], call["Key"]) == (history["namespace"], operation, key)
                    and call["Endpoint"] and type(call["Asking"]) is bool, "invalid SET route or identity")
            require(type(call["Start"]) is int and type(call["End"]) is int and
                    previous <= call["Start"] <= call["End"] <= end, "invalid SET interval")
            previous = call["End"]
            outcome = call["Outcome"]
            require(outcome in ("ok", "fail", "info", "unsent") and
                    (outcome == "ok") == (ack and number == len(calls)) and
                    (outcome == "ok") == (call["Error"] is None) and
                    not (outcome == "info" and result == "fail"), "inconsistent SET outcome")
    return rows


def check_effects(history, records, effects, groups=None):
    pending = {row[-1][1]: (row, record["Attempts"]) for row, record in zip(history["writes"], records)}
    require(len(pending) == len(history["writes"]), "duplicate register mutation identity")
    positions = set()
    for effect in effects:
        position = effect["Group"], effect["Index"]
        require(position not in positions and type(position[1]) is int and position[1] > 0 and
                type(effect["Term"]) is int and effect["Term"] > 0, "invalid committed position")
        positions.add(position)
        operation = effect["Operation"]
        require(operation in pending, "unknown or repeated committed SET")
        row, calls = pending.pop(operation)
        # ReplicaOutcomeCodec.Applied contains the success flag and zero bytes of previous value.
        require(row[-1][4] != "fail" and (effect["Key"], effect["Value"]) == (row[0], row[1]) and
                type(effect["Value"]) is int and effect["Receipt"] == "0100000000", "wrong committed SET or receipt")
        eligible = [call for call in calls if call["Outcome"] in ("ok", "info")]
        if groups is None:
            require(any(call["Group"] == effect["Group"] and call["Term"] == effect["Term"] for call in eligible),
                    "no matching SET attempt on committed leader")
        else:
            # Forwarded calls have no direct leader hint. Verify the stable range's actual group instead.
            require(eligible and groups[row[0]] == effect["Group"], "wrong process register owner")
    require(all(not row[4] for row, _ in pending.values()), "missing acknowledged SET")


def handoff(folder, replicas):
    prefix = folder / f"{replicas}-replicas-handoff"
    path = prefix.with_suffix(".history.json")
    raw = path.read_bytes()
    history = parse(raw)
    before_path = prefix.with_suffix(".before-restart.history.json")
    before = parse(before_path.read_bytes())
    records = attempts(path, history)
    check_effects(history, records, parse(prefix.with_suffix(".effects.json").read_bytes()))
    require(attempts(before_path, before) == records[:len(before["writes"])],
            "pre-restart SET attempts diverged")
    restart = parse(prefix.with_suffix(".restart.json").read_bytes())
    fault = parse(prefix.with_suffix(".fault.json").read_bytes())
    require(restart["startedNodes"] == replicas + 1 and restart["seedless"] is True and
            history["namespace"] == "dynamic-history" and history["keys"] == [fault["movingKey"], fault["stationaryKey"]],
            f"RF{replicas}: wrong handoff history or restart")
    require(before["scope"] == "prefix" and all(before[k] == history[k] for k in ("version", "namespace", "keys", "initial"))
            and before["failedReads"] == len(before["failedReadCalls"]), "invalid pre-restart capture")
    require((restart["movingGroup"], restart["movingEpoch"]) == (fault["targetGroup"], fault["targetEpoch"]),
            f"RF{replicas}: restored range differs from the published target")
    # The observer and the restart probe run in the same process on the same Stopwatch clock.
    times = [restart[name] for name in ("stoppingAt", "stoppedAt", "startingAt", "startedAt", "verifiedAt")]
    require(all(type(t) is int for t in times) and times == sorted(times),
            f"RF{replicas}: invalid restart chronology")
    count = 0
    for table in ("writes", "reads", "failedReadCalls"):
        rows = before[table]
        require(rows == history[table][:len(rows)] and all(row[-1][3] <= before["eventCount"] for row in rows),
                "pre-restart operations diverged")
        start = 2 if table == "writes" else 1
        require(all(row[start] <= row[start + 1] <= restart["stoppingAt"] for row in rows),
                f"RF{replicas}: operation crosses the shutdown boundary")
        require(all(restart["startedAt"] <= row[start] <= row[start + 1] <= restart["verifiedAt"]
                    for row in history[table][len(rows):]),
                f"RF{replicas}: operation outside the recovery window")
        count += len(rows)
    require(count * 2 == before["eventCount"] > 0, "incomplete pre-restart capture")
    for key in history["keys"]:
        for table in ("writes", "reads"):
            require(any(row[0] == key and row[-1][4] == "ok" for row in before[table]), "missing pre-restart progress")
        reads = [row for row in history["reads"] if row[0] == key and row[-1][2] > before["eventCount"]]
        writes = [row for row in history["writes"] if row[0] == key and row[-1][2] > before["eventCount"]]
        require(len(reads) == 2 and reads[0][3] > 0 and len(writes) == 1 and writes[0][4] is True
                and reads[0][-1][3] < writes[0][-1][2] and writes[0][-1][3] < reads[1][-1][2]
                and reads[1][3] == writes[0][1], "missing post-restart read, overwrite or readback")
    return path, raw


def check_committed_order(history, positions):
    # Only valid for keys that stay in one Raft group. Each SET has a unique
    # positive value. A read belongs after that SET and before the next one.
    ranks = {}
    events = []
    for key, value, _, _, ack, stamp in history["writes"]:
        if stamp[1] not in positions:
            continue
        require((key, value) not in ranks, "ambiguous committed register value")
        rank = 2 * positions[stamp[1]]
        ranks[key, value] = rank
        events.append((stamp[2], key, rank, False))
        # An unknown response does not bound the time of application.
        if ack:
            events.append((stamp[3], key, rank, True))
    for key, _, _, value, stamp in history["reads"]:
        require(value == 0 or (key, value) in ranks, "read has no committed effect")
        rank = 1 if value == 0 else ranks[key, value] + 1
        events.extend(((stamp[2], key, rank, False), (stamp[3], key, rank, True)))
    completed = {}
    for _, key, rank, response in sorted(events):
        if response:
            completed[key] = max(completed.get(key, 0), rank)
        else:
            require(rank >= completed.get(key, 0), "observer history contradicts committed Raft order")


def check_contenders(history, target, recovered):
    writers = set()
    acknowledged = set()
    latest = {}
    values = set()
    overlap = False
    rows = sorted((row for row in history["writes"] if row[0] == target), key=lambda row: row[-1][2])
    for row in rows:
        client, _, start, end, _ = row[-1]
        writers.add(client)
        require(len(writers) <= 2 and row[1] not in values, "unexpected writer or duplicate target value")
        values.add(row[1])
        require(latest.get(client, 0) < start, "one writer issued concurrent calls")
        if any(stop > start for stop in latest.values()):
            overlap = True
        latest[client] = end
        if row[4] and start > recovered:
            acknowledged.add(client)
    require(overlap and acknowledged == writers, "missing competing calls or recovery of both writers")


def collect(root, replicas, revision, report, expected_seed):
    require(re.fullmatch("[0-9a-f]{40}", revision), "expected full revision SHA")
    report.update(revision=revision, replicas=replicas, schedules={}, plans={}, clusters={})
    inputs = []
    exits = None
    for folder, scenario in SCENARIOS.items():
        base = root / folder
        raw = (base / "run.json").read_bytes()
        run = parse(raw)
        plan = schedule(run, replicas, revision, scenario)
        require(type(expected_seed) is int and run["seed"] == expected_seed, "wrong requested campaign seed")
        cluster = UUID(run["cluster_id"]).hex
        require(cluster != "0" * 32 and cluster not in report["clusters"].values(), "reused chaos cluster")
        report["clusters"][folder] = cluster
        report["plans"][folder] = digest(json.dumps(plan, sort_keys=True, separators=(",", ":")).encode())
        report["schedules"][folder] = digest(raw)
        if exits is None:
            exits = [step for step in plan if step["kind"] in EXITS]
            report["seed"] = run["seed"]
        else:
            require(plan == exits and run["seed"] == report["seed"], f"{scenario}: inconsistent replay seed or exit schedule")
        control = base / "control"
        paths = [control / f"{i}.history.json" for i in range(len(plan))]
        require(set(control.rglob("*.history.json")) == set(paths), f"{scenario}: missing or unexpected history")
        manifest = parse((control / "register-groups.json").read_bytes())
        groups = manifest["groups"]
        effects = parse((control / "register-effects.json").read_bytes())
        checkpoint = parse((control / "register-checkpoint.json").read_bytes())
        def position(row):
            return row["Group"], row["Index"]

        limits = {}
        for row in checkpoint:
            limits[row["Group"]] = max(limits.get(row["Group"], 0), row["Index"])
        prefix = [row for row in effects if row["Index"] <= limits.get(row["Group"], 0)]
        require(checkpoint and sorted(checkpoint, key=position) == sorted(prefix, key=position),
                f"{scenario}: changed committed register checkpoint")
        windows = [event["window"] for event in run["events"] if event["event"] == "fault-window"]
        writes, records, declared, histories = [], [], set(), []
        for index, path in enumerate(paths):
            raw = path.read_bytes()
            history = parse(raw)
            histories.append(history)
            records.extend(attempts(path, history))
            writes.extend(history["writes"])
            declared.update(history["keys"])
            keys = history["keys"]
            require(history["namespace"] == "process-chaos" and len(keys) == replicas and
                    all(key.startswith(f"step-{index}-{i}:") for i, key in enumerate(keys)),
                    f"{scenario}: unexpected register set at step {index}")
            window = windows[index]
            partition = window.get("partition")
            if plan[index]["kind"] == "partition":
                order = plan[index]["nodes"]
                isolated = order[:replicas // 2]
                require(isinstance(partition, dict) and partition["Key"] == keys[0]
                        and type(partition["Majority"]) is int and partition["Majority"] == order[-1]
                        and partition["Minority"] == isolated and all(type(n) is int for n in partition["Minority"])
                        and all(type(partition[field]) is int and partition[field] == 1 for field in ("Written", "Retained")),
                        "wrong partition probes or missing majority readback")
                recovery = parse((control / "partition-recovery.json").read_bytes())
                require(recovery["partitionKey"] == keys[0] and len(recovery["readback"]) == replicas
                        and all(type(n) is int and n == 1 for n in recovery["readback"]),
                        "missing majority value after cold restart")
                refusals = partition["Refusals"]
                require(len(refusals) == len(isolated) and all(isinstance(pair, list) and len(pair) == 2 and
                        all(status in ("Unavailable", "FailedPrecondition") for status in pair) for pair in refusals),
                        "missing explicit minority read or write refusal")
            else:
                require(partition is None, "unexpected partition evidence")
            recovered = parse((control / f"{index}.recovered").read_bytes())
            active, closing = window["active"], window["closing"]
            require(all(type(n) is int for n in (active, closing, recovered))
                    and 0 < active <= closing <= recovered < history["eventCount"],
                    f"{scenario}: invalid fault window at step {index}")
            # Ordinals count observed endpoints. A pending call may span the whole window.
            require(any(row[0] == keys[0] and row[-1][2] <= closing and row[-1][3] > active
                        for table in ("writes", "reads", "failedReadCalls") for row in history[table]),
                    f"{scenario}: no operation on target register during fault at step {index}")
            require({row[0] for row in history["writes"] if row[4] and row[-1][2] > recovered} == set(keys),
                    f"{scenario}: missing acknowledged writes after recovery at step {index}")
            check_contenders(history, keys[0], recovered)
            # VerifyRestartAsync visits every endpoint and reads every key on a new cache handle.
            # A final workload read cannot stand in for a missing recovery read.
            tail = history["reads"][-replicas * replicas:]
            last_write = max(row[-1][3] for row in history["writes"])
            readers = set()
            for offset in range(0, replicas * replicas, replicas):
                group = tail[offset:offset + replicas]
                require([row[0] for row in group] == keys and all(row[-1][2] > last_write for row in group)
                        and len({row[-1][0] for row in group}) == 1, f"{scenario}: incomplete readback at step {index}")
                readers.add(group[0][-1][0])
            prior = {row[-1][0] for row in history["reads"][:-replicas * replicas]}
            require(len(readers) == replicas and prior and readers.isdisjoint(prior),
                    f"{scenario}: missing fresh post-restart readers at step {index}")
            inputs.append((f"{folder}-{path.name}", raw))
        require(set(groups) == declared and len(set(groups.values())) == replicas and all(groups.values()),
                "incomplete process group map")
        if scenario == "leader-dns-loss":
            probe = manifest["probe"]
            require(probe.startswith(f"step-{len(plan)+1}-0:") and probe not in declared, "invalid DNS probe key")
            effects = [effect for effect in effects if effect["Key"] != probe]
        check_effects({"writes": writes}, records, effects, groups)
        positions = {effect["Operation"]: effect["Index"] for effect in effects}
        for history in histories:
            check_committed_order(history, positions)
    if replicas == 3:
        folder = root / "dynamic-handoff"
        meta = parse((folder / "revision.json").read_bytes())
        require(meta["tested"] == revision and meta["runtime"] == "linux" and
                meta["workload"] == "dynamic-correctness-rf3-rf5", "wrong handoff revision or workload")
        expected = {f"{rf}-replicas-handoff{suffix}.history.json" for rf in (3, 5) for suffix in ("", ".before-restart")}
        require({p.relative_to(folder).as_posix() for p in folder.rglob("*.history.json")} == expected,
                "missing or unexpected handoff history")
        for rf in (3, 5):
            path, raw = handoff(folder, rf)
            inputs.append((path.name, raw))
    else:
        require(not any((root / "dynamic-handoff").rglob("*.history.json")), "unexpected handoff in RF5-only job")
    require(len({digest(raw) for _, raw in inputs}) == len(inputs), "a real history was reused")
    return inputs


def geometry_revision(root, revision, report):
    # The hosting job archives TestResults/revision.json alongside dynamic-histories.
    raw = (root.resolve().parent / "revision.json").read_bytes()
    meta = parse(raw)
    require(re.fullmatch("[0-9a-f]{40}", revision) and meta["tested"] == revision
            and meta["schedules"] == "fixed-regression", "wrong geometry revision or schedule")
    report.update(revision=revision, workload="geometry", revisionFileSha256=digest(raw))


def geometry(root, replicas):
    prefix = root / f"geometry-rf{replicas}"
    path = prefix.with_suffix(".history.json")
    raw = path.read_bytes()
    history = parse(raw)
    records = attempts(path, history)
    effects = parse(prefix.with_suffix(".effects.json").read_bytes())
    check_effects(history, records, effects)
    positions = {effect["Operation"]: effect["Index"] for effect in effects}
    check_committed_order(history, positions)
    keys = history["keys"]
    require(history["namespace"] == "geometry-history" and history["scope"] == "complete"
            and len(keys) == len(set(keys)) == 2, "wrong geometry registers")
    split, merge = [parse(prefix.with_suffix(f".{action}.json").read_bytes()) for action in ("split", "merge")]
    owner = UUID(split["Owner"]).hex
    require(split["Owner"] == merge["Owner"] and split["boundary"] == merge["boundary"]
            and split["Attempt"] != merge["Attempt"] and split["successors"] == merge["parents"]
            and len(set(split["successors"])) == 2 and len(split["parents"]) == len(merge["successors"]) == 1
            and len(set(split["parents"] + split["successors"] + merge["successors"])) == 4
            and split["Released"] < merge["Reservation"] and split["cleanup"]["Index"] < merge["fence"]["Index"]
            and split["verified"] == merge["active"] and merge["verified"] == history["eventCount"]
            and all(effect["Group"] == owner for effect in effects), "disconnected geometry transitions")
    for action, step in (("split", split), ("merge", merge)):
        active, completed, verified = step["active"], step["completed"], step["verified"]
        fence, applied, cleanup = (step[k]["Index"] for k in ("fence", "applied", "cleanup"))
        require(step["operation"] == action and step["replicas"] == replicas and step["keys"] == keys
                and 0 < step["Reservation"] < step["Decision"] < step["Published"] < step["Released"]
                and 0 < fence < applied < cleanup and 0 < active < step["releasing"] <= completed < verified,
                "wrong geometry schedule")
        require(all(not fence <= index <= cleanup for index in positions.values()), "SET committed inside geometry fence")
        for key in keys:
            writes = [row for row in history["writes"] if row[0] == key]
            reads = [row for row in history["reads"] if row[0] == key]
            require(any(row[4] and row[-1][3] <= active and positions[row[-1][1]] < fence for row in writes),
                    "missing pre-fence acknowledgement")
            for calls in (writes, reads + [row for row in history["failedReadCalls"] if row[0] == key]):
                require(any(active < row[-1][2] <= step["releasing"] and row[-1][3] <= completed for row in calls),
                        "missing call during geometry fence")
            for row in writes:
                if row[-1][2] > active and row[-1][1] in positions:
                    require(positions[row[-1][1]] > cleanup, "late SET before geometry release")
            require(any(row[4] and completed < row[-1][2] and row[-1][3] < read[-1][2] and
                        read[-1][3] <= verified and read[3] == row[1] for row in writes for read in reads),
                    "missing acknowledged geometry recovery and readback")
    return path.name, raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--replicas", type=int, choices=(3, 5))
    selection.add_argument("--geometry", action="store_true")
    parser.add_argument("--seed", type=int)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--classpath-file", type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--output", type=Path, help="Fresh replay directory outside the archived input")
    args = parser.parse_args()
    if args.output is None:
        args.output = args.root / "knossos"
    elif args.output.resolve().is_relative_to(args.root.resolve()):
        parser.error("choose a replay directory outside the archived input")
    args.output.mkdir(exist_ok=False)
    report = new_report()
    try:
        require(args.timeout > 0, "timeout must be positive")
        if args.geometry:
            geometry_revision(args.root, args.revision, report)
            inputs = [geometry(args.root, rf) for rf in (3, 5)]
        else:
            inputs = collect(args.root, args.replicas, args.revision, report, args.seed)
        run_checker(args, report, inputs)
    except (OSError, ValueError, TypeError, KeyError, IndexError, subprocess.SubprocessError) as failure:
        report["error"] = str(failure)
        print(failure, file=sys.stderr)
        return 1
    finally:
        (args.output / "report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
