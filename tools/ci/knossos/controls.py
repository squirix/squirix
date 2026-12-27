"""Deterministic input histories shared by the two independent replay jobs."""

import json


def controls():
    def register(rows):
        history = dict(version=2, namespace="control", initial=0, keys=["k"], scope="complete",
                       failedReads=0, failedReadCalls=[], writes=[], reads=[], eventCount=2 * len(rows))
        for i, (kind, value, start, end, outcome) in enumerate(rows, 1):
            op = f"018f643aa15d7000aadb{i:012x}"
            stamp = [f"{1 if kind == 'w' else 2:032x}", op, start, end, outcome]
            if kind == "w":
                history["writes"].append(["k", value, start, end, outcome == "ok", stamp])
            elif outcome == "ok":
                history["reads"].append(["k", start, end, value, stamp])
            else:
                history["failedReads"] += 1
                history["failedReadCalls"].append(["k", start, end, stamp])
        return json.dumps(history, separators=(",", ":")).encode()

    first = ("w", 1, 1, 2, "ok")
    timeout = ("w", 2, 3, 4, "info")
    next_write = ("w", 3, 5, 6, "ok")
    yield "overlap", True, register([("w", 1, 1, 4, "ok"), ("r", 0, 2, 3, "ok")])
    yield "unknown-omitted", True, register([first, timeout, next_write, ("r", 3, 7, 8, "ok")])
    yield "unknown-late", True, register([first, timeout, next_write, ("r", 2, 7, 8, "ok")])
    yield "refused", True, register([first, ("w", 2, 3, 4, "fail"), ("r", None, 5, 6, "fail"), ("r", 1, 7, 8, "ok")])
    yield "refusal-applied", False, register([first, ("w", 2, 3, 4, "fail"), ("r", 2, 5, 6, "ok")])
    yield "stale", False, register([first, ("w", 2, 3, 4, "ok"), ("r", 1, 5, 6, "ok")])
    yield "lost", False, register([first, ("r", 1, 3, 4, "ok"), ("r", 0, 5, 6, "ok")])
