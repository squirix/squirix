using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Nodes;
using static Squirix.Tools.Evidence;
using static Squirix.Tools.ObserverOrder;

namespace Squirix.Tools;

/// <content>History validation for recorded histories.</content>
internal static partial class Replay
{
    internal static JsonArray ConvertHistory(JsonElement history)
    {
        Require(history.GetPropertyCount() == 10 && history.Number("version") == 2 && Same(history.Text("scope"), "complete") && history.Number("initial") == 0, "Invalid history");
        var cache = history.Text("namespace");
        var keys = new Dictionary<string, List<JsonElement>>(StringComparer.Ordinal);
        foreach (var key in history.Rows("keys"))
        {
            var name = key.GetString();
            Require(!string.IsNullOrEmpty(name), "Empty register");
            keys.Add(name, []);
        }

        var calls = history.Rows("failedReadCalls");
        Require(keys.Count > 0 && calls.Length == history.Number("failedReads"), "Missing keys or failed reads");
        var operations = new HashSet<string>(StringComparer.Ordinal);
        var times = new Dictionary<long, long>();
        foreach (var table in new[] { "writes", "reads", "failedReadCalls" })
        {
            var write = Same(table, "writes");
            var failed = Same(table, "failedReadCalls");
            foreach (var row in history.Rows(table))
            {
                var size = failed ? 4 : 5;
                Require(row.GetArrayLength() == (write ? 6 : size), "Invalid row");
                var stamp = Stamp(row);
                var operation = stamp[1].GetString()!;
                Require(stamp.GetArrayLength() == 5 && Identity(stamp[0].GetString()!) && Identity(operation) && operations.Add(operation), "Duplicate or missing ID");
                var status = stamp[4].GetString();
                if (write)
                {
                    Require(operation[12] == '7' && operation[16] is '8' or '9' or 'a' or 'b' && row[1].GetInt64() > 0, "Invalid durable write");
                    Require(row[4].GetBoolean() ? Same(status, "ok") : Same(status, "fail") || Same(status, "info"), "Inconsistent SET result");
                }
                else
                {
                    Require(failed ? Same(status, "fail") : Same(status, "ok") && row[3].GetInt64() >= 0, "Invalid read");
                }

                var start = row[write ? 2 : 1].GetInt64();
                var end = row[write ? 3 : 2].GetInt64();
                Require(start >= 0 && end >= start && Invoke(row) > 0 && Response(row) > Invoke(row), "Invalid interval");
                Require(times.TryAdd(Invoke(row), start) && times.TryAdd(Response(row), end), "Duplicate event position");
                keys[row[0].GetString()!].Add(row);
            }
        }

        Require(times.Count == history.Number("eventCount"), "Missing events");
        long previous = 0;
        for (var i = 1; i <= times.Count; i++)
        {
            Require(times[i] >= previous, "Inconsistent observer order");
            previous = times[i];
        }

        var registers = new JsonArray();
        foreach (var (key, rows) in keys)
        {
            var processes = new Dictionary<string, long>(StringComparer.Ordinal);
            var last = new Dictionary<string, long>(StringComparer.Ordinal);
            var events = new SortedDictionary<long, JsonObject>();
            var readOk = false;
            var writeOk = false;
            rows.Sort(static (a, b) => Invoke(a).CompareTo(Invoke(b)));
            foreach (var row in System.Runtime.InteropServices.CollectionsMarshal.AsSpan(rows))
            {
                var stamp = Stamp(row);
                var client = stamp[0].GetString()!;
                var status = stamp[4].GetString()!;
                var write = row.GetArrayLength() == 6;
                var start = Invoke(row);
                var end = Response(row);
                Require(last.GetValueOrDefault(client) < start, "Overlapping calls by one client");
                last[client] = end;
                var process = processes.GetValueOrDefault(client, start);
                processes[client] = process;
                if (Same(status, "info"))
                    _ = processes.Remove(client);

                var valueIndex = write ? 1 : 3;
                long? value = row.GetArrayLength() == 4 ? null : row[valueIndex].GetInt64();
                foreach (var time in new[] { start, end })
                {
                    events.Add(time, new JsonObject
                    {
                        ["process"] = process,
                        ["client"] = client,
                        ["operation"] = stamp[1].GetString(),
                        ["f"] = write ? "write" : "read",
                        ["time"] = time,
                        ["type"] = time == start ? "invoke" : status,
                        ["value"] = time == start && !write ? null : value,
                    });
                }

                writeOk |= write && Same(status, "ok");
                readOk |= !write && Same(status, "ok");
            }

            Require(readOk && writeOk, $"Missing progress for {key}");
            Append(registers, new JsonObject { ["namespace"] = cache, ["key"] = key, ["initial"] = 0, ["events"] = new JsonArray([.. events.Values]) });
        }

        return registers;
    }

    internal static string Edn(JsonNode? value, string? field = null)
    {
        if (value == null)
            return "nil";

        if (value is JsonArray array)
        {
            var items = new List<string>(array.Count);
            foreach (var item in array)
                items.Add(Edn(item));

            return "[" + string.Join('\n', items) + "]";
        }

        if (value is JsonObject map)
        {
            var entries = new List<string>(map.Count);
            foreach (var (key, item) in map)
                entries.Add($":{key} {Edn(item, key)}");

            return "{" + string.Join(' ', entries) + "}";
        }

        return Same(field, "f") || Same(field, "type") ? ":" + value.GetValue<string>() : value.ToJsonString();
    }

    private static void Append(JsonArray array, JsonNode item) => array.Add(item);
}
