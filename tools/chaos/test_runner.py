"""Deterministic controls for the process nemesis schedule and network topology."""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from run import Cluster, CommandFailed, FAULTS, command, find_disk_write_failure, main, parse_leader, schedule


class ScheduleTests(unittest.TestCase):
    def testUnknownCommitRequiresItsOwnDiskCause(self):
        operation = "0123456789abcdef0123456789abcdef"
        unknown = f"System.InvalidOperationException: COMMIT_OUTCOME_UNKNOWN: operation '{operation}'."
        disk = (" ---> Squirix.Server.Storage.Replication.GroupLogAppendUnconfirmedException: unconfirmed"
                " ---> System.IO.IOException: No space left on device : '/data/replication/grp-6E31/group.log.0'")
        event = {"EventId": 4006, "Category": "Squirix.Server.Node.Services.ReplicaGroupCommitter",
                 "Exception": unknown + disk}
        evidence = find_disk_write_failure(json.dumps(event), "n1")
        self.assertEqual(evidence, {"group": "n1", "operation_id": operation, "exception": unknown + disk})
        causes = (unknown + " ---> quorum timed out", unknown + disk.replace("grp-6E31", "grp-6E30"),
                  "Grpc.Core.RpcException: Unavailable", "Grpc.Core.RpcException: DeadlineExceeded")
        for cause in causes:
            with self.subTest(cause=cause):
                self.assertIsNone(find_disk_write_failure(json.dumps({**event, "Exception": cause}), "n1"))
        separate_events = json.dumps({**event, "Exception": unknown}) + "\n" + json.dumps({**event, "EventId": 4077, "Exception": disk})
        self.assertIsNone(find_disk_write_failure(separate_events, "n1"))

    def testDiskFaultRequiresExhaustedBlocks(self):
        for available in ("0", "1", "239"):
            with self.subTest(available=available), tempfile.TemporaryDirectory() as directory:
                cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
                with patch.object(cluster, "execute", side_effect=["No space left on device", available]), \
                        patch.object(cluster, "record") as record:
                    if available == "0":
                        cluster.fault({"kind": "disk-full", "nodes": [1, 2, 0]})
                        record.assert_called_once_with("fault-active", kind="disk-full", nodes=[1, 2, 0])
                    else:
                        with self.assertRaisesRegex(RuntimeError, "available blocks"):
                            cluster.fault({"kind": "disk-full", "nodes": [1, 2, 0]})
                        record.assert_not_called()

    def testDiskFaultRequiresNoSpaceError(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            with patch.object(cluster, "execute", return_value="Permission denied"), \
                    patch.object(cluster, "record") as record:
                with self.assertRaisesRegex(RuntimeError, "Disk full was not observed"):
                    cluster.fault({"kind": "disk-full", "nodes": [1, 2, 0]})
                record.assert_not_called()

    def testCutResolvesAddressAgainAfterRestart(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            cluster.ips = ["10.0.0.1", "10.0.0.2", "10.0.0.3"]
            with patch("run.command", side_effect=["10.0.0.2\n", "10.0.0.9\n"]) as inspect, \
                    patch.object(cluster, "execute") as execute:
                cluster.cut(0, 1)
                cluster.cut(0, 1)
            self.assertEqual(inspect.call_count, 2)
            self.assertTrue(all(call.args[-1] == cluster.nodes[1] for call in inspect.call_args_list))
            self.assertEqual([call.args for call in execute.call_args_list], [
                (0, "iptables", "-A", "OUTPUT", "-d", address, "-p", "tcp", "--dport", "5001", "-j", "DROP")
                for address in ("10.0.0.2", "10.0.0.9")])

    def testLocalLinuxStorageReachesClusterSetup(self):
        for filesystem in ("ext2/ext3", "xfs", "overlayfs"):
            with self.subTest(filesystem=filesystem), tempfile.TemporaryDirectory() as directory:
                cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=5, seed=1478, image="test"))
                with patch("run.command", side_effect=[filesystem, "image-id"]), patch.object(cluster, "record"), \
                        patch.object(cluster, "certificates", side_effect=RuntimeError("setup reached")) as certificates, \
                        self.assertRaisesRegex(RuntimeError, "setup reached"):
                    cluster.start()
                certificates.assert_called_once_with()

    def testHostSharedStorageIsRejectedBeforeAllocatingCluster(self):
        for filesystem in ("9p", "drvfs", "cifs", "smb2", "virtiofs"):
            with self.subTest(filesystem=filesystem), tempfile.TemporaryDirectory() as directory:
                cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=5, seed=1478))
                with patch("run.command", return_value=filesystem) as execute, \
                        self.assertRaisesRegex(RuntimeError, "requires local Linux storage"):
                    cluster.start()
                execute.assert_called_once_with("stat", "-f", "-c", "%T", cluster.root)
                self.assertEqual(cluster.created, [])
                self.assertEqual(cluster.mounted, [])

    def testRecoveryRequiresEveryEndpoint(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            def poll(predicate, seconds, description):
                self.assertEqual(seconds, 90)
                self.assertFalse(predicate())
                self.assertTrue(predicate())
            with patch("run.wait_until", side_effect=poll), patch.object(cluster, "client_alive"), \
                    patch.object(cluster, "http", side_effect=["Healthy", RuntimeError("starting"), "Healthy", "Healthy"]) as http, \
                    patch.object(cluster, "record") as record:
                cluster.await_recovery()
            self.assertEqual([call.args[0] for call in http.call_args_list], [0, 1, 2, 1])
            record.assert_called_once_with("endpoints-recovered")

    def testClusterRestartWaitsForRegisterWriters(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1, fault_seconds=15))
            cluster.plan = [{"kind": "clock", "nodes": [0, 1, 2]}]
            control = cluster.root / "control"
            control.mkdir()
            (control / "0.ready").touch()
            writers_stopped = control / "register-writers-stopped"
            restarted = control / "cluster-restarted"

            def poll(predicate, seconds, description):
                if description == "client did not signal register-writers-stopped":
                    self.assertTrue((control / "0.done").exists())
                    self.assertFalse(predicate())
                    writers_stopped.touch()
                self.assertTrue(predicate())

            def docker(*args):
                if args[:2] == ("docker", "restart"):
                    self.assertTrue(writers_stopped.exists(), "restart must wait for the client to finish writing")
                    self.assertFalse(restarted.exists())
                    return ""
                self.assertEqual(args[:2], ("docker", "inspect"))
                return "true"

            with patch("run.wait_until", side_effect=poll), patch("run.time.sleep"), \
                    patch("run.command", side_effect=docker) as execute, patch.object(cluster, "start"), \
                    patch.object(cluster, "client_alive"), patch.object(cluster, "fault"), patch.object(cluster, "heal"), \
                    patch.object(cluster, "record"), patch.object(cluster, "await_recovery"), \
                    patch.object(cluster, "await_ready") as ready, patch.object(cluster, "finish_client"):
                ready.side_effect = lambda: self.assertFalse(restarted.exists())
                cluster.run()

            self.assertEqual([call.args for call in execute.call_args_list if call.args[:2] == ("docker", "restart")],
                             [("docker", "restart", *cluster.nodes)])
            ready.assert_called_once_with()
            self.assertTrue(restarted.exists())

    def testUnavailableFollowerDoesNotHideLeader(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            metrics = ('squirix_replication_leader_authority{group="n0"} 1\n'
                       'squirix_replication_term{group="n0"} 7\n')
            with patch.object(cluster, "http", side_effect=[RuntimeError("recovering"), "Healthy", metrics]), \
                    patch.object(cluster, "record") as record:
                self.assertEqual(cluster.leader(excluded=1), {"node": 2, "term": 7, "group": "n0"})
            record.assert_called_once_with("diagnostic-unavailable", node=0, message="recovering")

    def testCleanupContinuesAfterInspectionAndLogFailures(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            first, second = cluster.nodes[:2]
            cluster.created.extend((first, second))
            cluster.network_created = True
            cluster.mounted.extend((cluster.root / "first-data", cluster.root / "second-data"))

            def docker(*args):
                if args[1] == "ps":
                    if second in args[-1]:
                        raise CommandFailed("docker", "timeout", "inspection failed")
                    return "container-id"
                if args[1] == "logs" and args[-1] == first:
                    raise CommandFailed("docker", "timeout", "log collection failed")
                if args[1] == "network":
                    raise CommandFailed("docker", 1, "network removal failed")
                return "node log"

            with patch("run.command", side_effect=docker) as execute, patch("run.privileged") as privileged:
                with self.assertRaisesRegex(RuntimeError, "Cleanup failed") as failure:
                    cluster.close()

            self.assertEqual([call.args for call in execute.call_args_list if call.args[:2] == ("docker", "rm")],
                             [("docker", "rm", "-f", "-v", second), ("docker", "rm", "-f", "-v", first)])
            execute.assert_any_call("docker", "network", "rm", cluster.name)
            self.assertEqual([call.args for call in privileged.call_args_list],
                             [("umount", cluster.mounted[1]), ("umount", cluster.mounted[0])])
            self.assertEqual((cluster.root / f"{second}.log").read_text(encoding="utf-8"), "node log")
            for detail in ("inspection failed", "log collection failed", "network removal failed"):
                self.assertIn(detail, str(failure.exception))

    def testCleanupFailureIsReportedWithoutMaskingScenarioFailure(self):
        for scenario_failed in (False, True):
            with self.subTest(scenario_failed=scenario_failed), tempfile.TemporaryDirectory() as directory:
                cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1,
                                                  scenario="leader-exit", image="test", commit="test", fault_seconds=15))
                cluster.started = 0
                scenario_error = TimeoutError("leader replacement timed out") if scenario_failed else None
                cleanup_error = RuntimeError("Cleanup failed: network removal failed")
                argv = ["run.py", "--replicas", "3", "--scenario", "leader-exit", "--output", str(cluster.root), "--commit", "test"]
                expected = scenario_error if scenario_failed else cleanup_error

                with patch("run.Cluster", return_value=cluster), patch("run.sys.argv", argv), patch("run.signal.signal"), \
                        patch("builtins.print") as report, patch.object(cluster, "run", side_effect=scenario_error), \
                        patch.object(cluster, "close", side_effect=cleanup_error):
                    with self.assertRaises(type(expected)) as failure:
                        main()

                self.assertIs(failure.exception, expected)
                events = json.loads((cluster.root / "run.json").read_text(encoding="utf-8"))["events"]
                self.assertEqual([(event["event"], event["message"]) for event in events],
                                 ([("failed", str(scenario_error))] if scenario_failed else []) +
                                 [("cleanup-failed", str(cleanup_error))])
                if scenario_failed:
                    report.assert_any_call(str(cleanup_error), file=sys.stderr)

    def testAbortLetsClientFlushBeforeCleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            (cluster.root / "control").mkdir()
            cluster.created.append(cluster.client)
            def poll(predicate, seconds, description):
                self.assertEqual((cluster.root / "control/abort").read_text(), "abort")
                self.assertFalse(predicate())
                self.assertTrue(predicate())
            with patch("run.wait_until", side_effect=poll), patch("run.command", side_effect=["true", "false"]):
                cluster.abort_client()

    def testLeaderScrapeRefreshesReadiness(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            metrics = ('squirix_replication_leader_authority{group="n0"} 1\n'
                       'squirix_replication_term{group="n0"} 7\n')
            with patch.object(cluster, "http", side_effect=["Unhealthy", metrics, "Healthy", ""]) as http:
                self.assertEqual(cluster.leader(excluded=1), {"node": 0, "term": 7, "group": "n0"})
            self.assertEqual([call.args for call in http.call_args_list], [
                (0, "/health/ready", (200, 503)), (0, "/metrics", (200,)),
                (2, "/health/ready", (200, 503)), (2, "/metrics", (200,))])

    def testDiagnosticFailureCannotBecomeObservation(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            for response in ("certificate verify failed", "HTTP/1.1 401 Unauthorized\r\n", ""):
                with patch("run.command", return_value=response), self.assertRaises(RuntimeError):
                    cluster.http(0, "/metrics", (200,))

    def testPauseTargetsObservedLeaderWithoutChangingPlan(self):
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1)
            cluster = Cluster(args)
            planned = {"kind": "pause", "nodes": [0, 2, 1]}
            with patch.object(cluster, "leader", return_value={"node": 1, "term": 5, "group": "n0"}):
                actual = cluster.target_leader(planned)
            self.assertEqual(actual["nodes"], [1, 0, 2])
            self.assertEqual(planned["nodes"], [0, 2, 1])
            self.assertEqual(actual["leader_before"]["term"], 5)

    def testReplacementMustAdvanceTermBeforeResume(self):
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1)
            cluster = Cluster(args)
            cluster.started = 0
            before = {"node": 1, "term": 5, "group": "n0"}
            after = {"node": 2, "term": 6, "group": "n0"}
            def poll(predicate, seconds, description, *, started_at):
                self.assertFalse(predicate())
                self.assertTrue(predicate())
                return started_at + 1
            with patch.object(cluster, "leader", side_effect=[{**after, "term": 5}, after]) as leader, \
                    patch("run.wait_until", side_effect=poll), patch.object(cluster, "record") as record:
                cluster.await_replacement({"kind": "pause", "nodes": [1, 0, 2], "leader_before": before}, 0)
            self.assertEqual([call.kwargs["excluded"] for call in leader.call_args_list], [1, 1])
            record.assert_called_once_with("leader-replaced-before-resume", before=before, after=after)

    def testReplacementDeadlineStartsBeforeStoppingLeader(self):
        cases = ((20, 29.999, True), (20, 30, False), (20, 30.001, False), (30, None, False))
        for stop_completed, observed, accepted in cases:
            with self.subTest(stop_completed=stop_completed, observed=observed), tempfile.TemporaryDirectory() as directory:
                cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1, fault_seconds=15))
                cluster.started = 100
                before = {"node": 1, "term": 5, "group": "n0"}
                after = {"node": 2, "term": 6, "group": "n0"}
                step = {"kind": "graceful-stop", "nodes": [1, 0, 2], "leader_before": before}
                cluster.plan = [step]
                control = cluster.root / "control"
                control.mkdir()
                (control / "0.ready").touch()
                now = 100

                def stop(_step):
                    nonlocal now
                    now = 100 + stop_completed

                def observe(**_options):
                    nonlocal now
                    self.assertIsNotNone(observed, "no poll may start if stopping consumed the entire deadline")
                    now = 100 + observed
                    return after

                def record_event(event, **_details):
                    nonlocal now
                    if event == "leader-replaced-before-resume":
                        now += 1

                with patch.object(cluster, "start"), patch.object(cluster, "client_alive"), \
                        patch.object(cluster, "target_leader", return_value=step), patch.object(cluster, "fault", side_effect=stop), \
                        patch.object(cluster, "leader", side_effect=observe) as leader, \
                        patch.object(cluster, "record", side_effect=record_event) as record, \
                        patch.object(cluster, "heal", side_effect=RuntimeError("reached heal")) as heal, \
                        patch("run.time.monotonic", side_effect=lambda: now), patch("run.time.sleep"):
                    if accepted:
                        with self.assertRaisesRegex(RuntimeError, "reached heal"):
                            cluster.run()
                        heal.assert_called_once_with(step)
                        record.assert_any_call("leader-replaced-before-resume", before=before, after=after)
                        timing = next(call.kwargs for call in record.call_args_list if call.args == ("replacement-observed",))
                        self.assertAlmostEqual(timing["elapsed_ms"], observed * 1000)
                    else:
                        with self.assertRaisesRegex(TimeoutError, "higher-term leader"):
                            cluster.run()
                        heal.assert_not_called()
                        self.assertNotIn("leader-replaced-before-resume", [call.args[0] for call in record.call_args_list])

                self.assertEqual(leader.call_count, 0 if observed is None else 1)

    def testReplacementTimeoutRecordsSurvivorObservations(self):
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1,
                                   image="test", commit="test", fault_seconds=15)
            cluster = Cluster(args)
            cluster.started = 0
            before = {"node": 1, "term": 5, "group": "n0"}
            readiness = "HTTP/1.1 503 Service Unavailable"
            role = 'squirix_replication_role{node="n0",group="n0"} 3'
            metrics = role + '\n' + 'squirix_replication_term{group="n1"} 8'

            def expire(predicate, seconds, description, *, started_at):
                self.assertEqual(seconds, 30)
                self.assertEqual(started_at, 0)
                for _ in range(6):
                    self.assertFalse(predicate())
                raise TimeoutError(description)

            replies = [readiness, metrics, RuntimeError("offline")] * 6
            with patch.object(cluster, "http", side_effect=replies) as http, \
                    patch("run.wait_until", side_effect=expire), \
                    patch("run.time.monotonic", side_effect=range(13)):
                with self.assertRaises(TimeoutError):
                    cluster.await_replacement({"kind": "pause", "nodes": [1, 0, 2], "leader_before": before}, 0)

            self.assertEqual([call.args[0] for call in http.call_args_list], [0, 0, 2] * 6)
            evidence = cluster.events[-1]
            self.assertEqual(evidence["event"], "leader-replacement-timeout")
            self.assertEqual(evidence["before"], before)
            self.assertEqual([poll["elapsed"] for poll in evidence["polls"]], [2, 4, 6, 8, 10])
            self.assertEqual(evidence["polls"][-1]["observations"], [
                {"node": 0, "readiness": readiness, "metrics": [role], "leader_term": None},
                {"node": 2, "error": "offline"},
            ])

    def testNightlyLeaderExitPairsStopAndKill(self):
        for replicas in (3, 5):
            for scenario in ("leader-exit", "leader-dns-loss"):
                with self.subTest(replicas=replicas, scenario=scenario), tempfile.TemporaryDirectory() as directory:
                    args = SimpleNamespace(output=Path(directory) / "run", replicas=replicas, seed=1, scenario=scenario)
                    cluster = Cluster(args)
                    self.assertCountEqual([step["kind"] for step in cluster.plan], ["graceful-stop", "kill"])
                    self.assertEqual(cluster.plan, [s for s in schedule(1, replicas) if s["kind"] in ("kill", "graceful-stop")])

    def testDnsLossKillWaitsForClientBeforeHealing(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1,
                                              scenario="leader-dns-loss", fault_seconds=15))
            control = cluster.root / "control"
            control.mkdir()
            kill_index = next(index for index, step in enumerate(cluster.plan) if step["kind"] == "kill")
            for index in range(len(cluster.plan)):
                (control / f"{index}.ready").touch()
            request = control / f"{kill_index}.probe-start"
            ack = control / f"{kill_index}.probe-done"
            active = None

            def fault(step):
                nonlocal active
                active = step

            def docker(*args):
                if args[:3] == ("docker", "network", "inspect"):
                    containers = {str(index): {"Name": node} for index, node in enumerate(cluster.nodes)
                                  if index != active["nodes"][0]}
                    return json.dumps([{"Containers": containers}])
                return "true"

            def await_client(name):
                if name == ack.name:
                    self.assertEqual(active["kind"], "kill")
                    self.assertTrue(request.exists())
                    self.assertFalse((control / f"{kill_index}.done").exists())
                    ack.touch()
                else:
                    self.assertEqual(name, "register-writers-stopped")

            def heal(step):
                if step["kind"] == "kill":
                    self.assertTrue(ack.exists(), "the killed leader must stay down until the client succeeds")
                else:
                    index = next(index for index, planned in enumerate(cluster.plan) if planned["kind"] == step["kind"])
                    self.assertFalse((control / f"{index}.probe-start").exists())

            with patch("run.command", side_effect=docker), patch("run.time.sleep"), patch.object(cluster, "start"), \
                    patch.object(cluster, "client_alive"), patch.object(cluster, "target_leader", side_effect=lambda step: step), \
                    patch.object(cluster, "fault", side_effect=fault), patch.object(cluster, "heal", side_effect=heal), \
                    patch.object(cluster, "await_replacement"), patch.object(cluster, "transfer_witnesses", return_value=[]), \
                    patch.object(cluster, "record") as record, patch.object(cluster, "wait_for_control", side_effect=await_client), \
                    patch.object(cluster, "await_recovery"), patch.object(cluster, "await_ready"), patch.object(cluster, "finish_client"):
                cluster.run()

            evidence = [call for call in record.call_args_list if call.args == ("client-recovered-before-heal",)]
            self.assertEqual(len(evidence), 1)
            self.assertEqual(evidence[0].kwargs["kind"], "kill")

    def testKillRejectsTransferWitnessFromSourceTerm(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            step = {"kind": "kill", "nodes": [2, 0, 1], "leader_before": {"group": "n0", "term": 7}}
            event = "Processed leadership transfer for group n0 from term "
            with patch("run.command", side_effect=[event + "70", ""]):
                self.assertEqual(cluster.transfer_witnesses(step), [])
            with patch("run.command", side_effect=[event + "7", ""]):
                with self.assertRaisesRegex(RuntimeError, "Unexpected transfer"):
                    cluster.transfer_witnesses(step)

    def testGracefulStopRequiresOneTransferWitness(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            step = {"kind": "graceful-stop", "nodes": [2, 0, 1], "leader_before": {"group": "n0", "term": 7}}
            event = "Processed leadership transfer for group n0 from term 7"
            with patch("run.command", return_value=""), patch("run.time.monotonic", side_effect=[0, 5]):
                with self.assertRaisesRegex(TimeoutError, "No transfer campaign"):
                    cluster.transfer_witnesses(step)
            with patch("run.command", side_effect=[event, event]), self.assertRaisesRegex(RuntimeError, "Unexpected transfer"):
                cluster.transfer_witnesses(step)
            with patch("run.command", side_effect=["", "", "", event]), patch("run.time.sleep"):
                self.assertEqual(cluster.transfer_witnesses(step), [1])

    def testGracefulStopRejectsForcedTermination(self):
        with tempfile.TemporaryDirectory() as directory:
            cluster = Cluster(SimpleNamespace(output=Path(directory) / "run", replicas=3, seed=1))
            step = {"kind": "graceful-stop", "nodes": [2, 0, 1]}
            with patch("run.command", side_effect=["", "137"]) as docker, patch.object(cluster, "record") as record:
                with self.assertRaisesRegex(RuntimeError, "exit code 137"):
                    cluster.fault(step)
                self.assertEqual(docker.call_args_list[0].args, ("docker", "stop", "--signal", "TERM", "--timeout", "20", cluster.nodes[2]))
                record.assert_not_called()

    def testLeaderObservationRequiresAuthorityAndTerm(self):
        metrics = ('squirix_replication_leader_authority{node="n2",group="n0"} 1\n'
                   'squirix_replication_term{group="n0",node="n2"} 7\n')
        self.assertEqual(parse_leader(metrics, "n0"), 7)
        self.assertIsNone(parse_leader(metrics, "n1"))
        self.assertIsNone(parse_leader(metrics.replace('} 1', '} 0'), "n0"))
        self.assertIsNone(parse_leader(metrics.splitlines()[0], "n0"))

    def testFailureDoesNotExposeSecretArguments(self):
        with patch("run.subprocess.run", return_value=SimpleNamespace(returncode=125, stdout="cannot start")):
            with self.assertRaises(CommandFailed) as caught:
                command("docker", "run", "-e", "SIGNING_KEY=private-value")
        self.assertEqual(str(caught.exception), "docker failed with exit code 125: cannot start")
        self.assertNotIn("private-value", str(caught.exception))

    def testSeedReplaysEveryFaultAndVictim(self):
        for replicas in (3, 5):
            first = schedule(1478, replicas)
            self.assertEqual(first, schedule(1478, replicas))
            self.assertNotEqual(first, schedule(1479, replicas))
            self.assertCountEqual([step["kind"] for step in first], FAULTS)
            for step in first:
                self.assertCountEqual(step["nodes"], range(replicas))

    def testPartitionCutsBothDirectionsAndBridgeRemains(self):
        for replicas in (3, 5):
            for kind in ("partition", "bridge", "one-way"):
                with tempfile.TemporaryDirectory() as directory:
                    args = SimpleNamespace(output=Path(directory) / "run", replicas=replicas, seed=1)
                    cluster = Cluster(args)
                    with patch.object(cluster, "cut") as cut, patch.object(cluster, "record"):
                        cluster.fault({"kind": kind, "nodes": list(range(replicas))})
                    minority = set(range(replicas // 2))
                    majority = set(range(replicas // 2, replicas))
                    if kind == "bridge":
                        majority.remove(replicas // 2)
                    expected = {(a, b) for a in minority for b in majority}
                    if kind != "one-way":
                        expected |= {(b, a) for a in minority for b in majority}
                    self.assertEqual({call.args for call in cut.call_args_list}, expected)
                    self.assertEqual(cut.call_count, len(expected))


if __name__ == "__main__":
    unittest.main()
