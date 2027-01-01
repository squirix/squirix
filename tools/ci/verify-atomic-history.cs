#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include Evidence.cs

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using System.Xml;
using static Squirix.Tools.Evidence;

if (args is ["-Recovery", var recovery])
    Check(await LoadAsync(recovery).ConfigureAwait(false), true, false);
else if (args is ["-Trx", var trx])
    await VerifyAsync(trx).ConfigureAwait(false);
else if (args is ["--test"])
    Test();
else
    throw new ArgumentException("Expected -Recovery, -Trx or --test.", nameof(args));

static async Task VerifyAsync(string trx)
{
    var expected = new HashSet<string>(StringComparer.Ordinal);
    foreach (var name in new[] { "AtomicRetrySurvivesElection", "QueuedBatchSurvivesPartialMove" })
        foreach (var rf in new[] { 3, 5 })
            _ = expected.Add($"{name}({rf})");

    var passed = new HashSet<string>(StringComparer.Ordinal);
    using var reader = XmlReader.Create(trx, new XmlReaderSettings { Async = true });
    while (await reader.ReadAsync().ConfigureAwait(false))
    {
        if (reader.NodeType != XmlNodeType.Element || reader.Depth != 2 || !Same(reader.LocalName, "UnitTestResult"))
            continue;

        var scenario = reader.GetAttribute("testName");
        if (scenario == null || !expected.Contains(scenario))
            continue;

        Require(passed.Add(scenario) && Same(reader.GetAttribute("outcome"), "Passed"), scenario);
        using var entry = reader.ReadSubtree();
        Require(entry.ReadToFollowing("StdOut"), scenario);
        var lines = (await entry.ReadElementContentAsStringAsync().ConfigureAwait(false)).ReplaceLineEndings("\n").Split('\n');
        string? witness = null;
        foreach (var line in lines)
        {
            if (!line.StartsWith("atomic-history ", StringComparison.Ordinal))
                continue;

            Require(witness == null, scenario);
            witness = line;
        }

        Require(witness != null, scenario);
        var record = JsonElement.Parse(witness[15..]);
        var confirmation = $"atomic-retry id={record.Text("OperationId")} term={record.Number("previous")}->{record.Number("elected")} removed=2 replacements=2";
        Require(Array.IndexOf(lines, confirmation) >= 0, "Unconfirmed retry");
        var queued = scenario.StartsWith("QueuedBatch", StringComparison.Ordinal);
        if (queued)
        {
            System.Text.RegularExpressions.Match? match = null;
            foreach (var line in lines)
            {
                var cut = Squirix.Tools.Fence.Pattern.Match(line);
                if (!cut.Success)
                    continue;

                Require(match == null, scenario);
                match = cut;
            }

            Require(match != null, scenario);
            Require(long.Parse(match.Groups["next"].Value, CultureInfo.InvariantCulture) > long.Parse(match.Groups["old"].Value, CultureInfo.InvariantCulture), scenario);
            var prefix = $"atomic-recovery id={record.Text("OperationId")} term=";
            const string suffix = " removed=2 replacements=2";
            var found = false;
            foreach (var line in lines)
            {
                if (!line.StartsWith("atomic-recovery ", StringComparison.Ordinal))
                    continue;

                Require(!found && line.StartsWith(prefix, StringComparison.Ordinal) && line.EndsWith(suffix, StringComparison.Ordinal), scenario);
                var number = line.AsSpan(prefix.Length, line.Length - prefix.Length - suffix.Length);
                Require(long.TryParse(number, NumberStyles.None, CultureInfo.InvariantCulture, out var term) && term > record.Number("elected"), "Missing recovered authority");
                found = true;
            }

            Require(found, "Missing cold retry");
        }

        Check(record, false, queued);
    }

    Require(passed.SetEquals(expected), "Missing atomic histories");
}

static void Check(JsonElement record, bool recovery, bool queued)
{
    var events = record.Rows("events");
    var order = record.Rows("order");
    var positions = new HashSet<long>();
    var pending = new Dictionary<long, JsonElement>();
    var expected = queued ? 17 : 9;
    Require(events.Length == expected && order.Length == expected, "Incomplete atomic history");
    foreach (var item in events)
    {
        var start = item.Number("Start");
        var end = item.Number("End");
        Require(start > 0 && end > start && positions.Add(start) && positions.Add(end), "Invalid interval");
        pending.Add(start, item);
    }

    var kinds = Array.ConvertAll(events, static item => item.Number("Kind"));
    Array.Sort(kinds);
    if (recovery)
    {
        var keys = record.Rows("keys");
        Require(
            record.GetProperty("accepted").GetBoolean() && keys.Length == 2 && !string.IsNullOrEmpty(keys[0].GetString()) &&
                !string.IsNullOrEmpty(keys[1].GetString()) && !JsonElement.DeepEquals(keys[0], keys[1]) &&
                record.Number("recovery") == 15 && positions.Add(15),
            "Missing recovery");
        var recovered = new HashSet<long>();
        foreach (var item in events)
        {
            if (item.Number("Start") <= 15)
                continue;

            var kind = item.Number("Kind");
            Require(kind is 5 or 6 && item.Number("Result") == 0 && recovered.Add(kind), "Incomplete recovered pair");
        }

        Require(recovered.Count == 2, "Incomplete recovered pair");
        Require(kinds.AsSpan().SequenceEqual([0L, 0, 2, 5, 5, 5, 6, 6, 6]), "Recovery operations");
    }
    else
    {
        var start = record.Number("invoked");
        var lost = record.Number("lostAt");
        var retry = record.Number("retryAt");
        var remove = pending[start];
        var restart = queued ? record.Number("restart") : long.MaxValue;
        if (queued)
            Require(restart > remove.Number("End") && positions.Add(restart), "Invalid restart boundary");
        Require(
            !Same(record.Text("first"), record.Text("second")) && Identity(record.Text("OperationId")) &&
                record.Number("previous") >= 1 && record.Number("elected") > record.Number("previous") && remove.Number("Kind") == 0 &&
                remove.Number("Result") == 2 && start < lost && lost < retry && retry < remove.Number("End") &&
                positions.Add(lost) && positions.Add(retry),
            "Invalid lost reply or election");
        foreach (var kind in new[] { 5, 6 })
        {
            var before = 0;
            var during = 0;
            var after = 0;
            var reopened = 0;
            var writes = 0;
            foreach (var item in events)
            {
                var between = item.Number("Start") > lost && item.Number("End") < retry;
                if (between && item.Number("Kind") == kind - 2)
                    writes++;

                if (item.Number("Kind") != kind)
                    continue;

                var result = item.Number("Result");
                if (item.Number("Start") > start && item.Number("End") < lost && result == 0)
                    before++;

                if (between && result == 0)
                    during++;

                if (item.Number("Start") > remove.Number("End") && item.Number("End") < restart && result == kind - 4)
                    after++;

                if (item.Number("Start") > restart && result == kind - 4)
                    reopened++;
            }

            Require(before == 1 && during == 1 && after == 1 && writes == 1, "Missing replacement or retry observation");
            Require(reopened == (queued ? 1 : 0), "Missing restored replacement");
        }

        long[] wanted = queued ? [0, 2, 2, 3, 4, 5, 5, 5, 5, 5, 5, 6, 6, 6, 6, 6, 6] : [0, 3, 4, 5, 5, 5, 6, 6, 6];
        Require(kinds.AsSpan().SequenceEqual(wanted), "Unexpected operations");
    }

    for (var i = 1; i <= positions.Count; i++)
        Require(positions.Contains(i), "Missing position");

    var first = 1;
    var second = 2;
    long latest = 0;
    foreach (var item in order)
    {
        var start = item.GetInt64();
        Require(pending.Remove(start, out var call) && call.Number("End") > latest, "Duplicate or out-of-order call");
        latest = Math.Max(latest, start);
        var kind = call.Number("Kind");
        var result = kind switch
        {
            0 => Math.Sign(first) + Math.Sign(second),
            2 => 0,
            3 => 1,
            4 => 2,
            5 => first,
            6 => second,
            _ => throw new InvalidDataException("Unknown operation"),
        };
        if (kind is 0 or 3)
            first = kind == 0 ? 0 : 1;

        if (kind is 0 or 4)
            second = kind == 0 ? 0 : 2;

        Require(result == call.Number("Result"), "Impossible joint result");
    }
}

static void Test()
{
    var rows = new JsonArray();
    foreach (var (start, end, kind, value) in new[] { (1, 2, 2, 0), (3, 10, 0, 2), (4, 9, 0, 0), (5, 6, 5, 1), (7, 8, 6, 0), (11, 12, 5, 0), (13, 14, 6, 0), (16, 17, 5, 0), (18, 19, 6, 0) })
    {
        JsonNode row = new JsonObject { ["Start"] = start, ["End"] = end, ["Kind"] = kind, ["Result"] = value };
        rows.Add(row);
    }

    var baseline = new JsonObject
    {
        ["keys"] = new JsonArray("left", "right"),
        ["accepted"] = true,
        ["recovery"] = 15,
        ["order"] = new JsonArray(1, 5, 3, 7, 4, 11, 13, 16, 18),
        ["events"] = rows,
    };
    Check(JsonElement.Parse(baseline.ToJsonString()), true, false);
    Action<JsonNode>[] changes =
    [
        static r => r["events"]!.AsArray().RemoveAt(0),
        static r => r["events"]![2]!["Result"] = 2,
        static r => r["order"]![3] = 3,
        static r => r["order"] = new JsonArray(1, 5, 3, 7, 4, 13, 11, 16, 18),
        static r => r["events"]![8]!["Result"] = 2,
        static r => r["events"]![8]!["Kind"] = 5,
        static r => r["recovery"] = 14,
        static r => r["accepted"] = false,
    ];
    foreach (var change in changes)
    {
        var copy = baseline.DeepClone();
        change(copy);
        try
        {
            Check(JsonElement.Parse(copy.ToJsonString()), true, false);
        }
        catch (InvalidDataException)
        {
            continue;
        }

        throw new InvalidDataException("Accepted invalid atomic history");
    }

    Console.WriteLine($"Passed {changes.Length + 1} atomic controls");
}

namespace Squirix.Tools
{
    /// <summary>Partial batch fence witness.</summary>
    internal static partial class Fence
    {
        [System.Text.RegularExpressions.GeneratedRegex(@"^atomic-fence term=(?<old>\d+)->(?<next>\d+) attempt=[0-9a-f-]{36} revision=[1-9]\d* effects=0$", System.Text.RegularExpressions.RegexOptions.NonBacktracking)]
        internal static partial System.Text.RegularExpressions.Regex Pattern { get; }
    }
}
