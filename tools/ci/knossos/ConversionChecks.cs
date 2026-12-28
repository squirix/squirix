using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Text.Json.Nodes;
using static Squirix.Tools.Evidence;
using static Squirix.Tools.SampleHistory;

namespace Squirix.Tools;

/// <summary>Checks operation identities, clock ties, races and committed order independently of Java.</summary>
internal static class ConversionChecks
{
    internal static void Verify()
    {
        foreach (var input in Replay.Controls())
        {
            var history = Parse(input.Bytes);
            var registers = Replay.ConvertHistory(history);
            var events = registers[0]!["events"]!.AsArray();
            Require(registers.Count == 1 && history.Number("eventCount") == events.Count, input.Name);
            CheckSequence(events);
            Require(Replay.Edn(registers).Split(":operation ").Length == events.Count + 1, input.Name);
            if (Same(input.Name, "unknown-late.control.json"))
            {
                Require(Same(events[3]!["type"]!.GetValue<string>(), "info"), input.Name);
                Require(JsonNode.DeepEquals(events[2]!["operation"], events[3]!["operation"]), input.Name);
                Require(JsonNode.DeepEquals(events[0]!["process"], events[2]!["process"]), input.Name);
                Require(JsonNode.DeepEquals(events[2]!["client"], events[4]!["client"]), input.Name);
                Require(!JsonNode.DeepEquals(events[2]!["process"], events[4]!["process"]), input.Name);
                Require(Same(events[7]!["value"]!.ToString(), "2"), input.Name);
                InvalidRegisters(JsonNode.Parse(input.Bytes)!);
            }

            if (Same(input.Name, "overlap.control.json"))
            {
                var tie = JsonNode.Parse(input.Bytes)!;
                tie["writes"]![0]![2] = 1;
                tie["writes"]![0]![3] = 1;
                tie["reads"]![0]![1] = 1;
                tie["reads"]![0]![2] = 1;
                var ordered = Replay.ConvertHistory(Element(tie))[0]!["events"]!.AsArray();
                Require(Same(Types(ordered), "invoke invoke ok ok"), "Incorrect order for clock ties");
            }
        }

        Versioned();
        CommittedOrder();
    }

    private static JsonElement Element(JsonNode node) => JsonElement.Parse(node.ToJsonString());

    private static string Types(JsonArray events)
    {
        var result = new List<string>();
        foreach (var item in events)
            result.Add(item!["type"]!.GetValue<string>());
        return string.Join(' ', result);
    }

    private static void CheckSequence(JsonArray events)
    {
        for (var i = 0; i < events.Count; i++)
            Require(Element(events[i]!).Number("time") == i + 1, "Event lost or out of order");
    }

    private static void InvalidRegisters(JsonNode input)
    {
        Action<JsonNode>[] changes =
        [
            static r => r["scope"] = "prefix",
            static r => r["scope"] = "aborted",
            static r => r["version"] = 1,
            static r => r["reads"]!.AsArray().RemoveAt(0),
            static r => Push(r["keys"]!.AsArray(), "missing"),
            static r => r["writes"]![0]![1] = true,
            static r => r["writes"]![0]![5]![4] = "info",
            static r => r["writes"]![0]![5]![1] = r["writes"]![1]![5]![1]!.DeepClone(),
            static r => r["writes"]![0]![5]![3] = 3,
            static r => r["writes"]![0]![3] = 27,
        ];
        foreach (var change in changes)
            Reject(input, change, static row => Replay.ConvertHistory(Element(row)));
    }

    private static void Reject(JsonNode input, Action<JsonNode> change, Action<JsonNode> validate)
    {
        var copy = input.DeepClone();
        change(copy);
        try
        {
            validate(copy);
        }
        catch (Exception error) when (error is InvalidDataException or InvalidOperationException or KeyNotFoundException)
        {
            return;
        }

        throw new InvalidDataException($"Accepted invalid evidence {copy}");
    }

    private static JsonObject Sample()
    {
        var calls = new JsonArray();
        Add((1, 2), "SET", "seed", "a", "ack", null, null);
        Add((3, 4), "GET", "read0", "a", "value", null, "t0");
        Add((5, 8), "CAS", "update", "b", "unknown", "t0", null);
        Add((6, 7), "GET", "read1", "b", "value", null, "t1");
        Add((9, 10), "CAS", "update", "b", "ack", "t0", null);
        Add((11, 12), "CAS", "update", "b", "ack", "t0", null);
        Add((13, 15), "CAS", "left", "c", "ack", "t1", null);
        Add((14, 16), "CAS", "right", "d", "exists", "t1", null);
        Add((17, 18), "GET", "read2", "c", "value", null, "t2");
        Add((19, 20), "DELETE", "remove", null, "ack", null, null);
        Add((21, 23), "ADD", "create1", "c", "ack", null, null);
        Add((22, 24), "ADD", "create2", "c", "exists", null, null);
        Add((25, 26), "CAS", "stale", "e", "exists", "t2", null);
        Add((27, 28), "GET", "read3", "c", "value", null, "t3");
        return new JsonObject { ["clients"] = calls, ["position"] = 29, ["replicas"] = 3, ["checkpoint"] = 17, ["beforeRestart"] = 2, ["afterRestart"] = 3 };

        void Add((int Start, int End) times, string command, string name, string? value, string result, string? expected, string? token)
        {
            Push(calls, new JsonObject
            {
                ["cache"] = "cache",
                ["key"] = "key",
                ["operation"] = name,
                ["invoked"] = times.Start,
                ["completed"] = times.End,
                ["command"] = command,
                ["value"] = value,
                ["expected"] = expected,
                ["token"] = token,
                ["result"] = result,
            });
        }
    }

    private static void Versioned()
    {
        var row = Sample();
        var registers = Replay.Conditional([row.ToJsonString()], true, 3);
        var events = registers[0]!["events"]!.AsArray();
        Require(registers.Count == 1 && events.Count == 28, "Lost versioned events");
        CheckSequence(events);
        var processes = new HashSet<long>();
        var attempts = new JsonArray();
        foreach (var item in events)
        {
            if (Same(item!["value"]![1]!.GetValue<string>(), "update"))
            {
                _ = processes.Add(Element(item).Number("process"));
                attempts.Add(item.DeepClone());
            }
        }

        Require(processes.Count == 3 && Same(Types(attempts), "invoke info invoke ok invoke ok"), "Retry lost");
        Action<JsonNode>[] changes =
        [
            static r => r["clients"]![4]!["operation"] = "changed",
            static r => r["clients"]![5]!["expected"] = "t1",
            static r => r["clients"]![1]!["token"] = null,
            static r => r["clients"]![3]!["invoked"] = 5,
            static r => r["clients"]![11]!["operation"] = "create1",
            static r => r["clients"]![13]!["token"] = "t2",
            static r =>
            {
                r["clients"]![6]!["completed"] = 14;
                r["clients"]![7]!["invoked"] = 15;
            },
            static r => r["clients"]!.AsArray().RemoveAt(4),
            static r => r["afterRestart"] = 0,
            static r => r["checkpoint"] = 0,
        ];
        foreach (var change in changes)
            Reject(row, change, static r => Replay.Conditional([r.ToJsonString()], true, 3));

        var invalid = new HashSet<string>(StringComparer.Ordinal);
        foreach (var input in Replay.ConditionalControls())
        {
            if (!input.Expected)
                _ = invalid.Add(input.Name);
        }

        Require(invalid.SetEquals(["stale.json", "double-win.json", "duplicate-effect.json", "resurrection.json", "reused-token.json", "duplicate-create.json"]), "Missing negative controls");
        var calls = new JsonArray(row["clients"]![0]!.DeepClone(), row["clients"]![1]!.DeepClone());
        calls[1]!["cache"] = "other";
        calls[1]!["result"] = "refused";
        var boundary = new JsonObject { ["phase"] = "cold-restart", ["clients"] = calls, ["position"] = 5 };
        var end = new JsonObject { ["phase"] = "verified-cold-restart", ["clients"] = new JsonArray(), ["position"] = 6 };
        var result = Replay.Conditional([boundary.ToJsonString(), end.ToJsonString()], false, 3);
        Require(result.Count == 2 && !JsonNode.DeepEquals(result[0]!["namespace"], result[1]!["namespace"]), "Merged namespaces");
        Require(Same(result[1]!["events"]![1]!["type"]!.GetValue<string>(), "fail"), "Lost refusal");
        Reject(boundary, static _ => { }, static r => Replay.Conditional([r.ToJsonString()], false, 3));
    }

    private static void CommittedOrder()
    {
        var history = new SampleHistory(1, "process-chaos", "k");
        history.Add("k", 1, true);
        history.Add("k", 2, true, 2);
        const string first = "018f643aa15d7000aadb000100000001";
        const string second = "018f643aa15d7000aadb000100000003";
        var positions = new Dictionary<string, long>(StringComparer.Ordinal) { [first] = 8, [second] = 5 };
        var reverse = new Dictionary<string, long>(StringComparer.Ordinal) { [first] = 5, [second] = 8 };
        var missing = new Dictionary<string, long>(StringComparer.Ordinal) { [second] = 5 };
        history.Add("k", 3, false, 2);
        history.Add("k", 3);
        var late = history.Snapshot();
        Reject(late, static _ => { }, r => Campaign.CommittedOrder(Element(r), positions));
        Timeout(late);
        Campaign.CommittedOrder(Element(late), positions);
        history.Overlap();
        var race = history.Snapshot();
        race["reads"]!.AsArray().RemoveAt(0);
        Campaign.CommittedOrder(Element(race), positions);
        Reject(race, static _ => { }, r => Campaign.CommittedOrder(Element(r), reverse));
        Reject(race, Timeout, r => Campaign.CommittedOrder(Element(r), missing));

        var sequential = new SampleHistory(1, "process-chaos", "key");
        for (var value = 1; value <= 4; value++)
            sequential.Add("key", 1 + (value % 2), true, value);
        Reject(sequential.Snapshot(), static _ => { }, static r => Campaign.Contenders(Element(r).Rows("writes"), "key", 4));

        static void Timeout(JsonNode row)
        {
            row["writes"]![0]![4] = false;
            row["writes"]![0]![5]![4] = "info";
        }
    }
}
