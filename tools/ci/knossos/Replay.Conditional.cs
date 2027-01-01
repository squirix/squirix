using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using static Squirix.Tools.Evidence;

namespace Squirix.Tools;

/// <content>Conditional validation for recorded histories.</content>
internal static partial class Replay
{
    internal static JsonArray Conditional(string[] lines, bool versioned, int rf)
    {
        var registers = new Dictionary<(string Cache, string Key), SortedDictionary<long, JsonObject>>();
        var positions = new HashSet<long>();
        var rows = Array.ConvertAll(lines, static line => Parse(Encoding.UTF8.GetBytes(line)));
        if (versioned)
        {
            Require(
                rows.Length == 1 && rows[0].Number("replicas") == rf && rows[0].Number("checkpoint") > 0 &&
                    rows[0].Number("afterRestart") > rows[0].Number("beforeRestart") && rows[0].Number("beforeRestart") > 0,
                "Missing snapshot or restart");
            VerifySchedule(rows[0].Rows("clients"));
        }
        else
        {
            Require(rows.Length >= 2 && Same(rows[^2].Text("phase"), "cold-restart") && Same(rows[^1].Text("phase"), "verified-cold-restart"), "Missing cold readback");
        }

        long previous = 0;
        foreach (var row in rows)
        {
            var stop = row.Number("position");
            Require(stop > previous && positions.Add(stop), "Invalid boundary");
            foreach (var call in row.Rows("clients"))
            {
                var key = (call.Text("cache"), call.Text("key"));
                var start = call.Number("invoked");
                var end = call.Number("completed");
                Require(previous < start && start < end && end < stop && positions.Add(start) && positions.Add(end), "Invalid call interval");
                var identity = versioned ? call.Text("operation") : start.ToString(CultureInfo.InvariantCulture);
                if (versioned && Same(call.Text("command"), "GET"))
                    _ = call.Text("token");

                if (!registers.TryGetValue(key, out var events))
                {
                    events = [];
                    registers.Add(key, events);
                }

                AddConditional(events, call, identity);
            }

            previous = stop;
        }

        Require(positions.Count == previous && registers.Count > 0 && (!versioned || registers.Count == 1), "Incomplete event history");
        var result = new JsonArray();
        foreach (var ((cache, key), events) in registers)
            Append(result, new JsonObject { ["namespace"] = cache, ["key"] = key, ["conditional"] = true, ["initial"] = null, ["events"] = new JsonArray([.. events.Values]) });

        return result;
    }

    private static string? Optional(JsonElement call, string field) => call.TryGetProperty(field, out var item) ? item.GetString() : null;

    private static void AddConditional(SortedDictionary<long, JsonObject> events, JsonElement call, string identity)
    {
        var command = call.Text("command");
        var result = call.Text("result");
        var valid = command switch
        {
            "GET" => Same(result, "value"),
            "DELETE" or "SET" => Same(result, "ack"),
            "ADD" => Same(result, "ack") || Same(result, "exists"),
            "CAS" => Same(result, "ack") || Same(result, "exists") || Same(result, "unknown"),
            _ => throw new InvalidDataException(command),
        };
        Require(valid || Same(result, "refused"), "Unexpected response");
        var value = Optional(call, "value");
        var expected = Optional(call, "expected");
        Require(Same(result, "refused") || Same(command, "DELETE") || value != null, "Missing value");
        Require(!Same(command, "CAS") || !string.IsNullOrEmpty(expected), "Missing CAS token");
        var start = call.Number("invoked");
        var status = result switch { "refused" => "fail", "unknown" => "info", _ => "ok" };
        foreach (var time in new[] { start, call.Number("completed") })
        {
            events.Add(time, new JsonObject
            {
                ["process"] = start,
                ["attempt"] = start,
                ["f"] = "conditional",
                ["value"] = new JsonArray(command, identity, value, expected, result, Optional(call, "token")),
                ["time"] = time,
                ["type"] = time == start ? "invoke" : status,
            });
        }
    }

    private static void VerifySchedule(JsonElement[] calls)
    {
        Array.Sort(calls, static (a, b) => a.Number("invoked").CompareTo(b.Number("invoked")));
        var first = default(JsonElement);
        var lost = 0;
        foreach (var call in calls)
        {
            if (Same(call.Text("result"), "unknown"))
            {
                first = call;
                lost++;
            }
        }

        Require(lost == 1, "Missing lost response");
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var retries = 0;
        var observed = false;
        var deleted = -1;
        var races = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < calls.Length; i++)
        {
            var call = calls[i];
            var cmd = call.Text("command");
            var id = call.Text("operation");
            if (!Same(id, first.Text("operation")))
            {
                Require(seen.Add(id), "Reused operation");
            }
            else if (Same(call.Text("result"), "ack"))
            {
                retries++;
                Require(
                    call.Number("invoked") > first.Number("completed") && Same(cmd, first.Text("command")) &&
                        Same(call.Text("expected"), first.Text("expected")) && Same(call.Text("value"), first.Text("value")),
                    "Changed retry");
            }

            observed |= Same(cmd, "GET") && first.Number("invoked") < call.Number("invoked") &&
                call.Number("completed") < first.Number("completed") && Same(call.Text("value"), first.Text("value"));
            if (Same(cmd, "DELETE"))
            {
                Require(deleted == -1, "Duplicate deletion");
                deleted = i;
            }

            if (!(Same(cmd, "ADD") || Same(cmd, "CAS")) || !Same(call.Text("result"), "ack"))
                continue;

            foreach (var other in calls)
            {
                if (Same(other.Text("command"), cmd) && !Same(other.Text("operation"), id) && Same(other.Text("result"), "exists") &&
                    call.Number("invoked") < other.Number("completed") && other.Number("invoked") < call.Number("completed") &&
                    Same(Optional(call, "expected"), Optional(other, "expected")))
                    _ = races.Add(cmd);
            }
        }

        Require(observed && retries == 2 && races.Count == 2 && deleted > 0 && deleted == calls.Length - 5, "Missing retry, read, race or deletion");
        var before = calls[deleted - 1];
        Require(
            Same(before.Text("command"), "GET") && Same(calls[^4].Text("command"), "ADD") &&
                Same(calls[^3].Text("command"), "ADD") && Same(calls[^2].Text("command"), "CAS") && Same(calls[^1].Text("command"), "GET") &&
                Same(before.Text("value"), calls[^4].Text("value")) && Same(before.Text("value"), calls[^3].Text("value")) &&
                Same(before.Text("value"), calls[^1].Text("value")) && Same(calls[^2].Text("expected"), before.Text("token")) &&
                Same(calls[^2].Text("result"), "exists") && !Same(calls[^1].Text("token"), before.Text("token")),
            "Missing recreation witness");
    }
}
