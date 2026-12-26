"""Translate the complete v2 register artifact without reading a Squirix verdict."""

import json
import re


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, f"duplicate JSON field {key}")
        result[key] = value
    return result


def integer(value):
    return type(value) is int and 0 <= value < 2**63


def identifier(value):
    return isinstance(value, str) and value != "0" * 32 and re.fullmatch("[a-f0-9]{32}", value)


def convert(data):
    root = json.loads(data.decode("utf-8"), object_pairs_hook=unique_fields)
    require(type(root) is dict and set(root) == {
        "version", "namespace", "keys", "initial", "scope", "eventCount",
        "failedReads", "failedReadCalls", "writes", "reads"
    }, "missing or unexpected history fields")
    require(integer(root["version"]) and root["version"] == 2 and root["scope"] == "complete",
            "only complete version-two histories are eligible")
    require(integer(root["initial"]) and root["initial"] == 0, "register must start absent")
    require(isinstance(root["namespace"], str) and root["namespace"], "missing namespace")
    keys = root["keys"]
    require(isinstance(keys, list) and keys and all(isinstance(k, str) and k for k in keys)
            and len(set(keys)) == len(keys), "missing or duplicate register")
    require(all(type(root[k]) is list for k in ("writes", "reads", "failedReadCalls")), "invalid rows")
    require(integer(root["failedReads"]) and root["failedReads"] == len(root["failedReadCalls"]),
            "incomplete failed reads")
    calls = {key: [] for key in keys}
    order = {}
    operations = set()
    for table in ("writes", "reads", "failedReadCalls"):
        for row in root[table]:
            require(type(row) is list, "invalid operation")
            write = table == "writes"
            if write:
                key, value, start, end, ack, stamp = row
                require(type(ack) is bool and integer(value) and value > 0, "invalid write")
                expected = ("ok",) if ack else ("fail", "info")
            elif table == "reads":
                key, start, end, value, stamp = row
                require(integer(value), "invalid read")
                expected = ("ok",)
            else:
                key, start, end, stamp = row
                value = None
                expected = ("fail",)
            require(type(stamp) is list and key in calls, "undeclared key or invalid stamp")
            client, op, invoke, response, result = stamp
            require(identifier(client) and identifier(op) and op not in operations, "missing or reused identity")
            require(not write or (op[12] == "7" and op[16] in "89ab"), "missing durable write ID")
            operations.add(op)
            require(result in expected, "outcome contradicts operation")
            require(integer(start) and integer(end) and start <= end, "invalid observer interval")
            require(integer(invoke) and integer(response) and 0 < invoke < response
                    and invoke not in order and response not in order, "invalid observer order")
            order[invoke], order[response] = start, end
            calls[key].append((invoke, response, client, op, "write" if write else "read", value, result))
    require(integer(root["eventCount"]) and root["eventCount"] == len(order)
            and sorted(order) == list(range(1, len(order) + 1)), "missing observer events")
    require([order[i] for i in sorted(order)] == sorted(order.values()), "inconsistent observer order")

    histories = []
    for key, rows in calls.items():
        events = []
        processes = {}
        last = {}
        for invoke, response, client, op, function, value, result in sorted(rows):
            require(last.get(client, 0) < invoke, "overlapping calls for one register process")
            last[client] = response
            # Concurrent keys are independent registers. A timed-out mutation stays pending
            # for this checker, so the next invocation must have a new process.
            process = processes.setdefault(client, invoke)
            if result == "info":
                del processes[client]
            fields = dict(process=process, client=client, operation=op, f=function)
            events.append(dict(fields, time=invoke, type="invoke", value=value if function == "write" else None))
            events.append(dict(fields, time=response, type=result, value=value))
        for function in ("read", "write"):
            require(any(e["f"] == function and e["type"] == "ok" for e in events),
                    f"no successful {function} for declared register")
        histories.append(dict(namespace=root["namespace"], key=key, initial=root["initial"],
                              events=sorted(events, key=lambda event: event["time"])))
    return histories


def edn(histories):
    # Only the two whitelisted enum fields are keywords. All user strings remain quoted.
    def encode(value, field=None):
        if isinstance(value, list):
            return "[" + "\n".join(encode(item) for item in value) + "]"
        if isinstance(value, dict):
            return "{" + " ".join(":" + key + " " + encode(item, key) for key, item in value.items()) + "}"
        if value is None:
            return "nil"
        if field in ("f", "type"):
            return ":" + value
        return json.dumps(value, ensure_ascii=False)

    return encode(histories)
