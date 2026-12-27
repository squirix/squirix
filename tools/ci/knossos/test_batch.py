import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from uuid import UUID

from replay import digest, new_report, run_checker
from run_batch import check_committed_order, check_contenders, collect, geometry, geometry_revision, main, seeded_plan, EXITS, SCENARIOS

SHA = "a" * 40


def save(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(content), encoding="utf-8")
    if path.name.endswith(".history.json"):
        records = []
        for key, value, start, end, _, (client, operation, _, _, _) in content["writes"]:
            call = dict(Number=1, Cache=content["namespace"], Key=key, Operation=operation, Endpoint="localhost:1",
                        Asking=False, Group="group", Term=1, Start=start, End=end, Outcome="ok", Error=None)
            records.append(dict(Client=str(UUID(client)), Operation=operation, Key=key, Value=value, Count=1, Attempts=[call]))
        save(path.with_name(path.name + ".attempts.json"), records)


def register(keys, namespace):
    return dict(version=2, namespace=namespace, keys=keys, initial=0, scope="complete",
                writes=[], reads=[], failedReadCalls=[], failedReads=0, eventCount=0)


def add(history, key, identity, client, write=False, value=1):
    n = history["eventCount"] + 1
    history["eventCount"] += 2
    stamp = [f"{client:032x}", f"018f643aa15d7000aadb{identity:04x}{n:08x}", n, n+1, "ok"]
    if write:
        history["writes"].append([key, value, n, n+1, True, stamp])
    else:
        history["reads"].append([key, n, n+1, value, stamp])


def fixture(root, replicas):
    for index, (folder, scenario) in enumerate(SCENARIOS.items(), 1):
        nodes = list(range(replicas))
        plan = seeded_plan(1478, replicas, scenario)
        events = [dict(event="founders-ready")]
        effects, groups = [], {}
        for step, item in enumerate(plan):
            for phase in ("fault-start", "fault-active", "fault-window", "healed"):
                event = dict(item, event=phase)
                if item["kind"] in EXITS or item["kind"] == "pause":
                    event.update(leader_before={"node": 1}, nodes=[1] + [n for n in item["nodes"] if n != 1])
                if phase == "fault-window":
                    event["window"] = dict(active=4*replicas, closing=4*replicas+4)
                    if item["kind"] == "partition":
                        minority = item["nodes"][:replicas // 2]
                        save(root / folder / "control/partition-recovery.json",
                             dict(partitionKey=f"step-{step}-0:{{key}}", readback=[1] * replicas))
                        event["window"]["partition"] = dict(Key=f"step-{step}-0:{{key}}", Majority=item["nodes"][-1],
                            Minority=minority, Refusals=[["Unavailable", "FailedPrecondition"] for _ in minority],
                            Written=1, Retained=1)
                events.append(event)
            keys = [f"step-{step}-{i}:{{key}}" for i in nodes]
            identity = index * 10 + step
            history = register(keys, "process-chaos")
            for key in keys:
                add(history, key, identity, 1, write=True)
                add(history, key, identity, 10)
            add(history, keys[0], identity, 1, write=True, value=3)
            add(history, keys[0], identity, 11, write=True, value=2)
            first, second = history["writes"][-2:]
            first[3] = first[-1][3] = second[3]
            second[2] = second[-1][2] = first[2]+1
            second[3] = second[-1][3] = first[2]+2
            save(root / folder / "control" / f"{step}.recovered", history["eventCount"])
            add(history, keys[0], identity, 11, write=True, value=4)
            for key in keys:
                add(history, key, identity, 1, write=True, value=5 if key == keys[0] else 2)
            for i in nodes:
                for key in keys:
                    add(history, key, identity, i+2, value=5 if key == keys[0] else 2)
            save(root / folder / "control" / f"{step}.history.json", history)
            for i, row in enumerate(history["writes"]):
                groups[row[0]] = f"group-{keys.index(row[0])}"
                effects.append(dict(Group=groups[row[0]], Index=step*100+i+1, Term=1, Operation=row[-1][1],
                                    Key=row[0], Value=row[1], Receipt="0100000000"))
        save(root / folder / "control/register-groups.json", dict(groups=groups, probe=f"step-{len(plan)+1}-0:probe"))
        save(root / folder / "control/register-effects.json", effects)
        save(root / folder / "control/register-checkpoint.json", effects[:-1])
        events.extend(dict(event=name) for name in (
            "register-writers-stopped", "all-nodes-stopped", "register-checkpoint-captured",
            "full-cluster-restart", "register-readback-complete", "recovered-nodes-stopped",
            "register-effects-captured", "audit-restart", "passed"))
        save(root / folder / "run.json", dict(seed=1478, cluster_id=str(UUID(int=index)), commit=SHA, replicas=replicas, manifest_version=2, initial_groups=replicas,
                                             scenario=scenario, schedule=plan, events=events))
    if replicas == 3:
        folder = root / "dynamic-handoff"
        save(folder / "revision.json", dict(tested=SHA, runtime="linux", workload="dynamic-correctness-rf3-rf5"))
        for rf in (3, 5):
            name = f"{rf}-replicas-handoff"
            keys = ["moving", "stationary"]
            save(folder / (name + ".restart.json"), dict(seedless=True, startedNodes=rf+1,
                movingGroup="target", movingEpoch=2, stoppingAt=8, stoppedAt=8, startingAt=9, startedAt=9, verifiedAt=20))
            save(folder / (name + ".fault.json"), dict(movingKey=keys[0], stationaryKey=keys[1],
                targetGroup="target", targetEpoch=2))
            history = register(keys, "dynamic-history")
            for key in keys:
                add(history, key, rf, 1, write=True)
                add(history, key, rf, 2)
            save(folder / (name + ".before-restart.history.json"), dict(history, scope="prefix"))
            for key in keys:
                add(history, key, rf, 2)
                add(history, key, rf, 1, write=True, value=2)
                add(history, key, rf, 2, value=2)
            save(folder / (name + ".history.json"), history)
            save(folder / (name + ".effects.json"), [
                dict(Group="group", Index=i, Term=1, Operation=row[-1][1], Key=row[0], Value=row[1], Receipt="0100000000")
                for i, row in enumerate(history["writes"], 1)
            ])


class BatchTests(unittest.TestCase):
    def test_seed_replay_and_run_identity(self):
        # Independent golden vectors from tools/chaos/test-runner.cs.
        plans = [seeded_plan(1478, rf, "chaos") for rf in (3, 5)]
        for plan in plans:
            self.assertEqual(["bridge", "clock", "partition", "kill", "graceful-stop", "latency", "one-way",
                              "disk-full", "pause"], [step["kind"] for step in plan])
        self.assertEqual([[2, 0, 1], [1, 0, 2]], [s["nodes"] for s in plans[0][3:5]])
        self.assertEqual([[3, 2, 1, 4, 0], [2, 3, 4, 1, 0]], [s["nodes"] for s in plans[1][3:5]])
        with TemporaryDirectory() as temp:
            root = Path(temp)
            fixture(root, 5)
            with self.assertRaisesRegex(ValueError, "wrong requested"):
                collect(root, 5, SHA, new_report(), 1285140768)
            path = root / "run/run.json"
            run = json.loads(path.read_bytes())
            run["schedule"][0]["nodes"].reverse()
            for event in run["events"][1:5]:
                event["nodes"] = run["schedule"][0]["nodes"]
            save(path, run)
            with self.assertRaisesRegex(ValueError, "does not match seed"):
                collect(root, 5, SHA, new_report(), 1478)

    def test_partition_requires_each_minority_refusal_and_majority_progress(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            fixture(root, 5)
            path = root / "run/run.json"
            raw = path.read_bytes()
            for change in (lambda p: p.clear(), lambda p: p.update(Retained=0),
                           lambda p: p["Refusals"].pop(), lambda p: p["Refusals"][1].pop(),
                           lambda p: p["Minority"].reverse(), lambda p: p["Refusals"][0].__setitem__(0, "DeadlineExceeded")):
                run = json.loads(raw)
                window = next(event["window"] for event in run["events"]
                              if event["event"] == "fault-window" and event["kind"] == "partition")
                change(window["partition"])
                save(path, run)
                with self.assertRaises((KeyError, ValueError)):
                    collect(root, 5, SHA, new_report(), 1478)

    def test_geometry_replay_requires_the_captured_revision_and_schedule(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / "dynamic-histories"
            root.mkdir()
            marker = root.parent / "revision.json"
            with self.assertRaises(FileNotFoundError):
                geometry_revision(root, SHA, new_report())
            for tested, schedule in [("b" * 40, "fixed-regression"), (SHA, "unrelated")]:
                save(marker, dict(tested=tested, schedules=schedule))
                with self.assertRaisesRegex(ValueError, "wrong geometry revision or schedule"):
                    geometry_revision(root, SHA, new_report())
            save(marker, dict(tested=SHA, schedules="fixed-regression"))
            report = new_report()
            geometry_revision(root, SHA, report)
            self.assertEqual(SHA, report["revision"])
            self.assertEqual(digest(marker.read_bytes()), report["revisionFileSha256"])

    def test_offline_replay_preserves_archived_verdict(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / "archive"
            fixture(root, 5)
            original = root / "knossos" / "report.json"
            save(original, dict(verdict="BLOCKED"))
            prior = original.read_bytes()
            output = Path(temp) / "replay"
            argv = ["run_batch.py", "--root", str(root), "--replicas", "5", "--revision", SHA,
                    "--seed", "1478", "--classpath-file", str(root / "missing"), "--output", str(output)]
            with patch("sys.argv", argv), patch("sys.stderr"):
                self.assertEqual(1, main())
                self.assertTrue((output / "cases.json").is_file())
                self.assertEqual("BLOCKED", json.loads((output / "report.json").read_bytes())["verdict"])
                with self.assertRaises(FileExistsError):
                    main()
                argv[-1] = str(root / "nested")
                with self.assertRaises(SystemExit):
                    main()
            self.assertEqual(prior, original.read_bytes())
            self.assertFalse((root / "nested").exists())

    def test_geometry_requires_both_boundaries_and_exact_effects(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            prefix = root / "geometry-rf3"
            keys = ["left", "right"]
            history = register(keys, "geometry-history")
            for value in range(1, 6):
                for key in keys:
                    add(history, key, 3, 1, write=True, value=value)
                    add(history, key, 3, 2, value=value)
            save(prefix.with_suffix(".history.json"), history)
            owner = UUID(int=42)
            attempts = prefix.with_suffix(".history.json.attempts.json")
            calls = json.loads(attempts.read_bytes())
            for row in calls:
                row["Attempts"][0]["Group"] = owner.hex
            save(attempts, calls)
            indices = [1, 2, 6, 7, 8, 9, 13, 14, 15, 16]
            effects = [dict(Group=owner.hex, Index=i, Term=1, Operation=row[-1][1], Key=row[0],
                            Value=row[1], Receipt="0100000000") for i, row in zip(indices, history["writes"])]
            split = dict(operation="split", replicas=3, Owner=str(owner), boundary=11, keys=keys,
                         Attempt="a", parents=["p"], successors=["l", "r"], active=8, releasing=16, completed=16,
                         verified=24, Reservation=1, Decision=2, Published=3, Released=4,
                         fence=dict(Index=3), applied=dict(Index=4), cleanup=dict(Index=5))
            merge = dict(split, operation="merge", Attempt="b", parents=["l", "r"], successors=["m"],
                         active=24, releasing=32, completed=32, verified=40,
                         Reservation=5, Decision=6, Published=7, Released=8,
                         fence=dict(Index=10), applied=dict(Index=11), cleanup=dict(Index=12))
            save(prefix.with_suffix(".split.json"), split)
            save(prefix.with_suffix(".merge.json"), merge)
            save(prefix.with_suffix(".effects.json"), effects)
            self.assertEqual("geometry-rf3.history.json", geometry(root, 3)[0])
            for invalid in (dict(merge, parents=["r", "l"]), dict(merge, releasing=26),
                            dict(merge, verified=38), dict(merge, Attempt="a")):
                save(prefix.with_suffix(".merge.json"), invalid)
                with self.assertRaises(ValueError):
                    geometry(root, 3)
            save(prefix.with_suffix(".merge.json"), merge)
            effects[2]["Index"] = 4
            save(prefix.with_suffix(".effects.json"), effects)
            with self.assertRaisesRegex(ValueError, "inside geometry fence"):
                geometry(root, 3)

    def test_observed_winner_must_match_committed_order(self):
        history = register(["k"], "process-chaos")
        add(history, "k", 1, 1, write=True, value=1)
        add(history, "k", 1, 2, write=True, value=2)
        add(history, "k", 1, 3, value=1)
        first, second = history["writes"]
        first[3] = first[-1][3] = 4
        second[2] = second[-1][2] = 2
        second[3] = second[-1][3] = 3
        a, b = first[-1][1], second[-1][1]
        check_committed_order(history, {b: 5, a: 8})
        with self.assertRaisesRegex(ValueError, "committed Raft order"):
            check_committed_order(history, {a: 5, b: 8})
        first[4], first[-1][4] = False, "info"
        with self.assertRaisesRegex(ValueError, "no committed effect"):
            check_committed_order(history, {b: 5})

    def test_late_commit_after_timeout_is_legal(self):
        history = register(["k"], "process-chaos")
        add(history, "k", 1, 1, write=True, value=1)
        add(history, "k", 1, 2, write=True, value=2)
        add(history, "k", 1, 3, value=2)
        add(history, "k", 1, 3, value=1)
        first, second = history["writes"]
        positions = {second[-1][1]: 5, first[-1][1]: 8}
        with self.assertRaisesRegex(ValueError, "committed Raft order"):
            check_committed_order(history, positions)
        first[4], first[-1][4] = False, "info"
        check_committed_order(history, positions)

    def test_distinct_sequential_writers_do_not_prove_contention(self):
        history = register(["key"], "process-chaos")
        for value in range(1, 5):
            add(history, "key", 1, 1 + value % 2, write=True, value=value)
        with self.assertRaisesRegex(ValueError, "missing competing calls"):
            check_contenders(history, "key", 4)

    def test_manifest_precedes_jvm_and_contains_every_raw_case_once(self):
        for replicas, total in [(3, 22), (5, 20)]:
            with self.subTest(replicas=replicas), TemporaryDirectory() as temp:
                root = Path(temp)
                fixture(root, replicas)
                report = new_report()
                inputs = collect(root, replicas, SHA, report, 1478)
                output = root / "knossos"
                output.mkdir()
                args = SimpleNamespace(output=output, classpath_file=root / "missing")
                with self.assertRaises(FileNotFoundError):
                    run_checker(args, report, inputs)
                self.assertEqual("BLOCKED", report["verdict"])
                raw = (output / "cases.json").read_bytes()
                self.assertEqual(digest(raw), report["manifestSha256"])
                cases = json.loads(raw)
                self.assertEqual(total, len(cases))
                self.assertEqual(total, len({case["path"] for case in cases}))
                self.assertEqual({"stale.control.json", "lost.control.json", "refusal-applied.control.json"},
                                 {case["path"] for case in cases if not case["expected"]})
                self.assertEqual(set(inputs), {(c["path"], (output / c["path"]).read_bytes()) for c in cases
                                               if c["path"].endswith(".history.json")})
                for case in cases:
                    self.assertEqual(digest((output / case["path"]).read_bytes()), case["sha256"])

    def test_corrupt_or_incomplete_evidence_is_blocked(self):
        for filename, change in [
            ("run/run.json", lambda r: r["schedule"].pop()),
            ("leader-exit/run.json", lambda r: r["events"].pop()),
            ("dns-loss/run.json", lambda r: r.update(scenario="leader-exit")),
            ("dns-loss/run.json", lambda r: r.update(seed=0)),
            ("dns-loss/run.json", lambda r: r.update(cluster_id=str(UUID(int=1)))),
            ("run/run.json", lambda r: r.update(commit="b" * 40)),
            ("run/run.json", lambda r: r.update(manifest_version=1)),
            ("run/run.json", lambda r: r.update(initial_groups=1)),
            ("run/run.json", lambda r: r["events"].pop(0)),
            ("run/run.json", lambda r: r["events"].pop(-3)),
            ("run/run.json", lambda r: r["events"][1].update(nodes=[1, 1, 2])),
            ("run/run.json", lambda r: r["events"][3]["window"].update(closing=12)),
            ("run/run.json", lambda r: r["events"][3]["window"].update(active=4, closing=8)),
            ("run/run.json", lambda r: r["events"][3]["window"].update(closing=17)),
            ("run/control/1.history.json", lambda r: r["writes"][5].__setitem__(4, False)),
            ("run/control/1.history.json", lambda r: r["writes"][4][-1].__setitem__(0, f"{1:032x}")),
            ("run/control/1.history.json", lambda r: r["writes"][4][-1].__setitem__(2, 16)),
            ("run/control/1.history.json", lambda r: r["reads"].pop()),
            ("run/control/partition-recovery.json", lambda r: r["readback"].pop()),
            ("run/control/partition-recovery.json", lambda r: r["readback"].__setitem__(1, 0)),
            ("dynamic-handoff/5-replicas-handoff.before-restart.history.json", lambda r: r["writes"][0].__setitem__(1, 42)),
            ("dynamic-handoff/3-replicas-handoff.history.json", lambda r: r["reads"].pop()),
            ("dynamic-handoff/3-replicas-handoff.restart.json", lambda r: r.update(startedAt=10)),
            ("dynamic-handoff/5-replicas-handoff.restart.json", lambda r: r.update(stoppingAt=7)),
            ("dynamic-handoff/3-replicas-handoff.restart.json", lambda r: r.update(verifiedAt=19)),
            ("dynamic-handoff/5-replicas-handoff.restart.json", lambda r: r.update(movingEpoch=1)),
            ("dynamic-handoff/3-replicas-handoff.restart.json", lambda r: r.update(movingGroup="source")),
        ]:
            with self.subTest(filename=filename), TemporaryDirectory() as temp:
                root = Path(temp)
                fixture(root, 3)
                path = root / filename
                data = json.loads(path.read_bytes())
                change(data)
                save(path, data)
                with self.assertRaises(ValueError):
                    collect(root, 3, SHA, new_report(), 1478)

    def test_recovery_requires_readback_and_preserves_checkpoint(self):
        for rf in (3, 5):
            with TemporaryDirectory() as temp:
                root = Path(temp)
                fixture(root, rf)
                collect(root, rf, SHA, new_report(), 1478)
                path = root / "run/control/register-checkpoint.json"
                rows = json.loads(path.read_bytes())
                rows[0]["Term"] += 1
                save(path, rows)
                with self.assertRaisesRegex(ValueError, "changed committed register checkpoint"):
                    collect(root, rf, SHA, new_report(), 1478)
                rows[0]["Term"] -= 1
                save(path, rows)
                path = root / "run/run.json"
                run = json.loads(path.read_bytes())
                run["events"] = [e for e in run["events"] if e["event"] != "register-readback-complete"]
                save(path, run)
                with self.assertRaisesRegex(ValueError, "missing fault"):
                    collect(root, rf, SHA, new_report(), 1478)

    def test_process_effects_require_one_commit_on_the_expected_group(self):
        for change in (lambda rows: rows.pop(), lambda rows: rows.append(dict(rows[0], Index=100)),
                       lambda rows: rows[0].update(Group="foreign"), lambda rows: rows[0].update(Receipt="")):
            with TemporaryDirectory() as temp:
                root = Path(temp)
                fixture(root, 5)
                path = root / "leader-exit/control/register-effects.json"
                rows = json.loads(path.read_bytes())
                change(rows)
                save(path, rows)
                with self.assertRaises(ValueError):
                    collect(root, 5, SHA, new_report(), 1478)

    def test_effect_corruption_blocks_batch(self):
        for change in (lambda rows: rows.pop(), lambda rows: rows.append(dict(rows[0], Index=100)),
                       lambda rows: rows[0].update(Term=2), lambda rows: rows[0].update(Value=99),
                       lambda rows: rows[0].update(Receipt="0000000000")):
            with TemporaryDirectory() as temp:
                root = Path(temp)
                fixture(root, 3)
                path = root / "dynamic-handoff/3-replicas-handoff.effects.json"
                rows = json.loads(path.read_bytes())
                change(rows)
                save(path, rows)
                with self.assertRaises(ValueError):
                    collect(root, 3, SHA, new_report(), 1478)

    def test_attempt_corruption_blocks_batch(self):
        for change in (lambda rows: rows.pop(), lambda rows: rows[0]["Attempts"].clear(),
                       lambda rows: rows[0].update(Value=100), lambda rows: rows[0]["Attempts"][0].update(Number=2),
                       lambda rows: rows[0]["Attempts"][0].update(Operation="0" * 32),
                       lambda rows: rows[0]["Attempts"][0].update(Outcome="info", Error="Unavailable")):
            with TemporaryDirectory() as temp:
                root = Path(temp)
                fixture(root, 3)
                path = root / "run/control/0.history.json.attempts.json"
                rows = json.loads(path.read_bytes())
                change(rows)
                save(path, rows)
                with self.assertRaises(ValueError):
                    collect(root, 3, SHA, new_report(), 1478)

    def test_missing_or_extra_input_blocks_batch(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            fixture(root, 5)
            folder = root / "run" / "control"
            extra = folder / "9.history.json"
            extra.write_bytes((folder / "0.history.json").read_bytes())
            with self.assertRaises(ValueError):
                collect(root, 5, SHA, new_report(), 1478)
            extra.unlink()
            (folder / "0.history.json").unlink()
            with self.assertRaises(ValueError):
                collect(root, 5, SHA, new_report(), 1478)


if __name__ == "__main__":
    unittest.main()
