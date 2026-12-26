import json
import unittest

from conditional import convert, controls


def sample():
    calls = []

    def op(command, name, value, result="ack", expected=None, token=None):
        start = 2 * len(calls) + 1
        calls.append(dict(cache="cache", key="key", operation=name, invoked=start, completed=start+1,
                          command=command, value=value, expected=expected, token=token, result=result))

    op("SET", "seed", "a")
    op("GET", "read0", "a", "value", token="t0")
    op("CAS", "update", "b", "unknown", "t0")
    op("GET", "read1", "b", "value", token="t1")
    calls[2]["completed"], calls[3]["invoked"], calls[3]["completed"] = 8, 6, 7
    op("CAS", "update", "b", "ack", "t0")
    op("CAS", "update", "b", "ack", "t0")
    op("CAS", "left", "c", "ack", "t1")
    op("CAS", "right", "d", "exists", "t1")
    calls[6]["completed"], calls[7]["invoked"] = 15, 14
    op("GET", "read2", "c", "value", token="t2")
    op("DELETE", "remove", None)
    op("ADD", "create1", "c")
    op("ADD", "create2", "c", "exists")
    calls[10]["completed"], calls[11]["invoked"] = 23, 22
    op("CAS", "stale", "e", "exists", "t2")
    op("GET", "read3", "c", "value", token="t3")
    return dict(clients=calls, position=2*len(calls)+1, replicas=3, checkpoint=17, beforeRestart=2, afterRestart=3)


class ConditionalHistoryTests(unittest.TestCase):
    def test_retry_preserves_each_attempt(self):
        row = sample()
        case, = convert(json.dumps(row), True)
        events = case["events"]
        self.assertEqual(list(range(1, row["position"])), [e["time"] for e in events])
        retry = [e for e in events if e["value"][1] == "update"]
        self.assertEqual(["invoke", "info", "invoke", "ok", "invoke", "ok"], [e["type"] for e in retry])
        self.assertEqual(3, len({e["process"] for e in retry}))

    def test_rejects_lost_identity_token_attempt_or_overlap(self):
        for index, field, value in ((4, "operation", "changed"), (5, "expected", "t1"), (1, "token", None),
                                    (3, "invoked", 5), (11, "operation", "create1"), (13, "token", "t2")):
            with self.subTest(field=field, value=value):
                row = sample()
                row["clients"][index][field] = value
                with self.assertRaises(ValueError):
                    convert(json.dumps(row), True)
        row = sample()
        row["clients"][6]["completed"], row["clients"][7]["invoked"] = 14, 15
        with self.assertRaisesRegex(ValueError, "missing race"):
            convert(json.dumps(row), True)
        row = sample()
        row["clients"].pop(4)
        with self.assertRaisesRegex(ValueError, "missing event"):
            convert(json.dumps(row), True)

    def test_parallel_replay_keeps_keys_and_refusals(self):
        calls = sample()["clients"][:2]
        calls[1].update(cache="other", result="refused")
        rows = [dict(phase="cold-restart", clients=calls, position=5),
                dict(phase="verified-cold-restart", clients=[], position=6)]
        raw = "\n".join(map(json.dumps, rows))
        first, second = convert(raw)
        self.assertNotEqual(first["namespace"], second["namespace"])
        self.assertEqual("fail", second["events"][1]["type"])
        with self.assertRaises(ValueError):
            convert(json.dumps(rows[0]))

    def test_requires_restart_evidence(self):
        for field in ("afterRestart", "checkpoint"):
            row = sample()
            row[field] = 0
            with self.assertRaisesRegex(ValueError, "missing snapshot or restart"):
                convert(json.dumps(row), True)

    def test_negative_controls_are_present(self):
        rejected = {name for name, _, _, valid in controls() if not valid}
        self.assertEqual({"stale.json", "double-win.json", "duplicate-effect.json", "resurrection.json",
                          "reused-token.json", "duplicate-create.json"}, rejected)
