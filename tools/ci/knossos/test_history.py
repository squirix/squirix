import json
import unittest

from controls import controls
from history import convert, edn


class RegisterConversion(unittest.TestCase):
    def test_every_control_preserves_every_event(self):
        for name, _, raw in controls():
            with self.subTest(name=name):
                result, = convert(raw)
                count = json.loads(raw)["eventCount"]
                self.assertEqual(list(range(1, count + 1)), [event["time"] for event in result["events"]])
                self.assertEqual(count, edn([result]).count(":operation "))

    def test_info_does_not_close_the_register_or_reuse_a_process(self):
        raw = next(data for name, _, data in controls() if name == "unknown-late")
        history, = convert(raw)
        events = history["events"]
        self.assertEqual("info", events[3]["type"])
        self.assertEqual(events[2]["operation"], events[3]["operation"])
        self.assertEqual(events[0]["process"], events[2]["process"])
        self.assertEqual(events[2]["client"], events[4]["client"])
        self.assertNotEqual(events[2]["process"], events[4]["process"])
        self.assertEqual(2, events[7]["value"])

    def test_omissions_ambiguity_and_lossy_values_block_replay(self):
        raw = next(data for name, _, data in controls() if name == "unknown-late")
        for change in (
            lambda h: h.update(scope="prefix"),
            lambda h: h.update(scope="aborted"),
            lambda h: h.update(version=1),
            lambda h: h["reads"].pop(),
            lambda h: h["keys"].append("missing"),
            lambda h: h["writes"][0].__setitem__(1, True),
            lambda h: h["writes"][0][5].__setitem__(4, "info"),
            lambda h: h["writes"][0][5].__setitem__(1, h["writes"][1][5][1]),
            lambda h: h["writes"][0][5].__setitem__(3, 3),
            lambda h: h["writes"][0].__setitem__(3, 27),
        ):
            history = json.loads(raw)
            change(history)
            with self.assertRaises(ValueError):
                convert(json.dumps(history).encode())

    def test_unordered_clock_ties_use_recorded_sequence(self):
        raw = next(data for name, _, data in controls() if name == "overlap")
        history = json.loads(raw)
        history["writes"][0][2:4] = [1, 1]
        history["reads"][0][1:3] = [1, 1]
        single, = convert(json.dumps(history).encode())
        self.assertEqual(["invoke", "invoke", "ok", "ok"], [event["type"] for event in single["events"]])


if __name__ == "__main__":
    unittest.main()
