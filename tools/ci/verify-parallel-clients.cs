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
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;
using static Squirix.Tools.Evidence;

if (args is ["--test"])
{
    Controls();
    return;
}

var files = args is ["-Path", var path] ? [path] : Directory.GetFiles(Option(args, "--root"), "parallel-*.jsonl");
Require(args is ["-Path", _] || files.Length == 13, "Expected thirteen client histories");
foreach (var file in files)
{
    var history = new ParallelHistory(file);
    await foreach (var line in File.ReadLinesAsync(file, CancellationToken.None).ConfigureAwait(false))
        history.Visit(Parse(Encoding.UTF8.GetBytes(line)));
    history.Complete();
}

static void Controls()
{
    var writes = new JsonArray();
    var reads = new JsonArray();
    foreach (var protocol in new[] { "Native", "RESP" })
        for (var slot = 0; slot < 2; slot++)
        {
            writes.Add(Call(1 + (2 * writes.Count), slot, protocol, "SET", "ack"));
            reads.Add(Call(22 + (2 * reads.Count), slot, protocol, "GET", "value"));
        }

    foreach (var protocol in new[] { "Native", "RESP" })
        foreach (var command in new[] { "GET", "SET" })
            writes.Add(Call(1 + (2 * writes.Count), 0, protocol, command, "refused"));

    var create = Call(17, 0, "Native", "ADD", "ack");
    create["key"] = "created";
    writes.Add(create);
    var baseline = new JsonArray(Row("both-frozen", 19, writes), Row("election", 20, []), Row("cold-restart", 21, []), Row("verified-cold-restart", 30, reads));
    Check(baseline);
    Action<JsonNode>[] changes =
    [
        static r => r[2]!["phase"] = "other",
        static r => r[3]!["clients"]![0]!["value"] = "old",
        static r => r[3]!["clients"]!.AsArray().RemoveAt(0),
        static r => r[0]!["clients"]![1]!["completed"] = 2,
        static r => r[3]!["clients"]![0]!["group"] = "b",
        static r => r[0]!["modelAccepted"] = false,
        static r => r[0]!.AsObject().Remove("modelAccepted"),
        static r => r[3]!["clients"]![0]!["slot"] = 1,
        static r => r[2]!["slots"]!.AsArray().RemoveAt(1),
        static r => r[0]!["slots"]![1]!["slot"] = 0,
        static r => r[3]!["slots"]![0]!["end"] = "99",
    ];
    foreach (var change in changes)
    {
        var copy = baseline.DeepClone();
        change(copy);
        try
        {
            Check(copy);
        }
        catch (InvalidDataException)
        {
            continue;
        }

        throw new InvalidDataException($"Accepted invalid history {copy}");
    }

    Console.WriteLine("All 12 client history controls passed");
}

static void Check(JsonNode input)
{
    var history = new ParallelHistory("control");
    foreach (var item in input.AsArray())
        history.Visit(JsonElement.Parse(item!.ToJsonString()));
    history.Complete();
}

static JsonNode Call(int index, int slot, string protocol, string command, string result)
{
    return new JsonObject
    {
        ["invoked"] = index,
        ["completed"] = index + 1,
        ["endpoint"] = "https://localhost:443",
        ["term"] = 2,
        ["protocol"] = protocol,
        ["slot"] = slot,
        ["group"] = "a",
        ["epoch"] = 2,
        ["attempt"] = Same(result, "refused") ? 1 : 0,
        ["cache"] = "scope",
        ["key"] = $"{protocol}-{slot}",
        ["command"] = command,
        ["result"] = result,
        ["value"] = $"value-{protocol}-{slot}",
    };
}

static JsonNode Row(string phase, int position, JsonArray clients)
{
    return new JsonObject
    {
        ["phase"] = phase,
        ["position"] = position,
        ["clients"] = clients,
        ["modelAccepted"] = true,
        ["slots"] = JsonNode.Parse("""[{"slot":0,"owner":"a","epoch":2,"start":0,"end":"100"},{"slot":1,"owner":"a","epoch":2,"start":9223372036854775811,"end":"18446744073709551616"}]"""),
    };
}

namespace Squirix.Tools
{
    /// <summary>Checks fencing, ownership and acknowledged values across a restart.</summary>
    internal sealed class ParallelHistory
    {
        private readonly Dictionary<string, string> _values = new(0, StringComparer.Ordinal);
        private readonly HashSet<string> _created = new(0, StringComparer.Ordinal);
        private readonly HashSet<string> _recovered = new(0, StringComparer.Ordinal);
        private readonly HashSet<string> _refusals = new(0, StringComparer.Ordinal);
        private readonly HashSet<long> _positions = [];
        private readonly Dictionary<long, (ulong Start, UInt128 End)> _bounds = [];
        private readonly Dictionary<string, long> _slots = new(0, StringComparer.Ordinal);
        private readonly string _file;
        private long _position;
        private string? _previous;
        private string? _phase;

        internal ParallelHistory(string file)
        {
            _file = file;
        }

        internal void Visit(JsonElement row)
        {
            _previous = _phase;
            _phase = row.Text("phase");
            var next = row.Number("position");
            Require(next > _position && _positions.Add(next), $"Invalid boundary at {_phase} in {_file}");
            if (!Same(_phase, "election"))
                CheckRanges(row);
            foreach (var call in row.Rows("clients"))
                Observe(row, call, next);
            _position = next;
        }

        internal void Complete()
        {
            Require(Same(_previous, "cold-restart") && Same(_phase, "verified-cold-restart"), $"Missing restart boundary in {_file}");
            Require(_positions.Count == _position && _values.Count == 2 * _bounds.Count && _recovered.SetEquals(_values.Keys) && _created.Count > 0, $"Incomplete client history in {_file}");
            Require(_refusals.IsSupersetOf(["Native/GET", "Native/SET", "RESP/GET", "RESP/SET"]), $"Missing fenced operation in {_file}");
        }

        private void CheckRanges(JsonElement row)
        {
            Require(row.TryGetProperty("modelAccepted", out var model) && model.ValueKind is JsonValueKind.True, $"Unconfirmed transition in {_file}");
            var seen = new HashSet<long>();
            foreach (var range in row.Rows("slots"))
            {
                var slot = range.Number("slot");
                var start = range.GetProperty("start").GetUInt64();
                var end = UInt128.Parse(range.Text("end"), CultureInfo.InvariantCulture);
                Require(seen.Add(slot) && start < end && end <= ((UInt128)1 << 64), $"Invalid range {slot} in {_file}");
                if (_position == 0)
                    _bounds.Add(slot, (start, end));
                Require(_bounds.TryGetValue(slot, out var bounds) && bounds == (start, end), $"Changed range {slot} in {_file}");
            }

            Require(seen.Count > 0 && seen.Count == _bounds.Count, $"Incomplete map in {_file}");
        }

        private void Observe(JsonElement row, JsonElement call, long next)
        {
            var start = call.Number("invoked");
            var end = call.Number("completed");
            var slot = call.Number("slot");
            var protocol = call.Text("protocol");
            var group = call.Text("group");
            var command = call.Text("command");
            var id = $"{call.Text("cache")}/{call.Text("key")}";
            var context = $"{_file} at {start} slot={slot} attempt={call.Number("attempt")} key={id}";
            _ = call.Text("endpoint");
            Require(start > _position && start < end && end < next && _positions.Add(start) && _positions.Add(end), $"Invalid position in {context}");
            Require(call.Number("term") > 0 && (Same(protocol, "Native") || Same(protocol, "RESP")), $"Invalid event in {context}");
            Require(_bounds.ContainsKey(slot) && (!_slots.TryGetValue(id, out var prior) || prior == slot), $"Wrong range in {context}");
            _slots[id] = slot;
            if (Same(call.Text("result"), "refused"))
            {
                if (call.Number("attempt") > 0)
                    _ = _refusals.Add($"{protocol}/{command}");
                return;
            }

            switch ($"{command}/{call.Text("result")}")
            {
                case "SET/ack":
                    Require(!Same(_phase, "verified-cold-restart"), $"Unexpected rewrite in {context}");
                    _values[id] = call.Text("value");
                    break;
                case "ADD/ack":
                    Require(_created.Add(id), $"Duplicate create in {context}");
                    break;
                case "GET/value":
                    Require(_values.TryGetValue(id, out var value) && Same(value, call.Text("value")), $"Stale read in {context}");
                    if (Same(_phase, "verified-cold-restart"))
                    {
                        var owner = Array.Find(row.Rows("slots"), range => range.Number("slot") == slot);
                        Require(Same(owner.Text("owner"), group) && owner.Number("epoch") == call.Number("epoch"), $"Wrong recovered owner in {context}");
                        _ = _recovered.Add(id);
                    }

                    break;
                default:
                    throw new InvalidDataException($"Unexpected client result in {context}");
            }
        }
    }
}
