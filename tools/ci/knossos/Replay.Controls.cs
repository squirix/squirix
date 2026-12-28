using System.Collections.Generic;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using static Squirix.Tools.Evidence;

namespace Squirix.Tools;

/// <content>Controls validation for recorded histories.</content>
internal static partial class Replay
{
    internal static IEnumerable<Input> Controls()
    {
        yield return Register("overlap", true, [(true, 1, 1, 4, "ok"), (false, 0, 2, 3, "ok")]);
        yield return Register("unknown-omitted", true, [(true, 1, 1, 2, "ok"), (true, 2, 3, 4, "info"), (true, 3, 5, 6, "ok"), (false, 3, 7, 8, "ok")]);
        yield return Register("unknown-late", true, [(true, 1, 1, 2, "ok"), (true, 2, 3, 4, "info"), (true, 3, 5, 6, "ok"), (false, 2, 7, 8, "ok")]);
        yield return Register("refused", true, [(true, 1, 1, 2, "ok"), (true, 2, 3, 4, "fail"), (false, null, 5, 6, "fail"), (false, 1, 7, 8, "ok")]);
        yield return Register("refusal-applied", false, [(true, 1, 1, 2, "ok"), (true, 2, 3, 4, "fail"), (false, 2, 5, 6, "ok")]);
        yield return Register("stale", false, [(true, 1, 1, 2, "ok"), (true, 2, 3, 4, "ok"), (false, 1, 5, 6, "ok")]);
        yield return Register("lost", false, [(true, 1, 1, 2, "ok"), (false, 1, 3, 4, "ok"), (false, 0, 5, 6, "ok")]);
    }

    internal static IEnumerable<Input> ConditionalControls()
    {
        yield return ConditionalControl("lost-retry", true, [("CAS", "u", "b", "v1", "unknown", null), ("GET", "r", "b", null, "value", "v2"), ("CAS", "u", "b", "v1", "ack", null), ("GET", "r", "b", null, "value", "v2")]);
        yield return ConditionalControl("stale", false, [("CAS", "u", "b", "v1", "ack", null), ("GET", "g", "a", null, "value", "v1")]);
        yield return ConditionalControl("double-win", false, [("CAS", "u", "b", "v1", "ack", null), ("CAS", "other", "c", "v1", "ack", null)]);
        yield return ConditionalControl("duplicate-effect", false, [("CAS", "u", "b", "v1", "ack", null), ("GET", "r", "b", null, "value", "v2"), ("CAS", "u", "b", "v1", "ack", null), ("GET", "r", "b", null, "value", "v3")]);
        yield return ConditionalControl("resurrection", false, [("DELETE", "d", null, null, "ack", null), ("GET", "g", "a", null, "value", "v1")]);
        yield return ConditionalControl("reused-token", false, [("DELETE", "d", null, null, "ack", null), ("SET", "s2", "a", null, "ack", null), ("GET", "g", "a", null, "value", "v1")]);
        yield return ConditionalControl("duplicate-create", false, [("ADD", "other", "c", null, "ack", null)]);
    }

    private static Input Register(string name, bool valid, (bool Write, int? Value, int Start, int End, string Result)[] rows)
    {
        var writes = new JsonArray();
        var reads = new JsonArray();
        var failed = new JsonArray();
        var i = 0;
        foreach (var (write, value, start, end, result) in rows)
        {
            var stamp = new JsonArray($"{(write ? 1 : 2):x32}", $"018f643aa15d7000aadb{++i:x12}", start, end, result);
            if (write)
                Append(writes, new JsonArray("k", value, start, end, Same(result, "ok"), stamp));
            else if (Same(result, "ok"))
                Append(reads, new JsonArray("k", start, end, value, stamp));
            else
                Append(failed, new JsonArray("k", start, end, stamp));
        }

        var history = new JsonObject
        {
            ["version"] = 2,
            ["namespace"] = "control",
            ["keys"] = new JsonArray("k"),
            ["scope"] = "complete",
            ["initial"] = 0,
            ["writes"] = writes,
            ["reads"] = reads,
            ["failedReads"] = failed.Count,
            ["failedReadCalls"] = failed,
            ["eventCount"] = 2 * rows.Length,
        };
        return new Input(name + ".control.json", Encoding.UTF8.GetBytes(history.ToJsonString()), valid);
    }

    private static Input ConditionalControl(string name, bool valid, (string Command, string Id, string? Value, string? Expected, string Result, string? Token)[] tail)
    {
        var events = new SortedDictionary<long, JsonObject>();
        (string Command, string Id, string? Value, string? Expected, string Result, string? Token)[] calls =
        [
            ("SET", "s", "a", null, "ack", null),
            ("GET", "g", "a", null, "value", "v1"),
            .. tail,
        ];
        foreach (var (command, id, value, expected, result, token) in calls)
        {
            var item = new JsonObject
            {
                ["command"] = command,
                ["value"] = value,
                ["expected"] = expected,
                ["result"] = result,
                ["token"] = token,
                ["invoked"] = events.Count + 1,
                ["completed"] = events.Count + 2,
            };
            AddConditional(events, JsonElement.Parse(item.ToJsonString()), id);
        }

        var history = new JsonArray(new JsonObject { ["namespace"] = "control", ["key"] = name, ["conditional"] = true, ["initial"] = null, ["events"] = new JsonArray([.. events.Values]) });
        return new Input(name + ".json", Encoding.UTF8.GetBytes(history.ToJsonString()), valid, history);
    }
}
