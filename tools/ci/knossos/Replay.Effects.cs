using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using static Squirix.Tools.Evidence;
using static Squirix.Tools.ObserverOrder;
using static Squirix.Tools.Replay;

namespace Squirix.Tools;

/// <content>Effects validation for recorded histories.</content>
internal static partial class Campaign
{
    internal static async Task<JsonElement[]> AttemptsAsync(string path, JsonElement history)
    {
        var records = await LoadAsync(path + ".attempts.json").ConfigureAwait(false);
        var writes = history.Rows("writes");
        Require(records.GetArrayLength() == writes.Length, "Missing attempts");
        for (var i = 0; i < writes.Length; i++)
        {
            var row = writes[i];
            var stamp = Stamp(row);
            var record = records[i];
            var key = row[0].GetString();
            var operation = Operation(row);
            var ack = row[4].GetBoolean();
            var calls = record.Rows("Attempts");
            Require(
                Same(record.Text("Client"), Guid.Parse(stamp[0].GetString()!).ToString("D")) &&
                    Same(record.Text("Operation"), operation) && Same(record.Text("Key"), key) &&
                    record.Number("Value") == row[1].GetInt64(),
                "SET identity or payload changed");
            Require(record.Number("Count") == calls.Length && (!ack || calls.Length > 0), "SET attempts missing");
            var previous = row[2].GetInt64();
            for (var n = 0; n < calls.Length; n++)
            {
                var call = calls[n];
                Require(
                    call.Number("Number") == n + 1 && Same(call.Text("Cache"), history.Text("namespace")) &&
                        Same(call.Text("Operation"), operation) && Same(call.Text("Key"), key),
                    "Invalid SET route");
                _ = call.Text("Endpoint");
                _ = call.GetProperty("Asking").GetBoolean();
                Require(previous <= call.Number("Start") && call.Number("Start") <= call.Number("End") && call.Number("End") <= row[3].GetInt64(), "SET interval");
                previous = call.Number("End");
                var outcome = call.Text("Outcome");
                var ok = Same(outcome, "ok");
                Require(
                    (ok || Same(outcome, "fail") || Same(outcome, "info") || Same(outcome, "unsent")) &&
                        ok == (ack && n == calls.Length - 1) && ok == (call.GetProperty("Error").ValueKind == JsonValueKind.Null) &&
                        !(Same(outcome, "info") && Same(stamp[4].GetString(), "fail")),
                    "Inconsistent SET outcome");
            }
        }

        return [.. records.EnumerateArray()];
    }

    internal static Dictionary<string, long> Effects(JsonElement[] writes, JsonElement[] records, JsonElement[] effects, JsonElement? groups = null)
    {
        var pending = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var i = 0; i < writes.Length; i++)
            pending.Add(Operation(writes[i]), i);

        var positions = new HashSet<(string Group, long Index)>();
        var indexes = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var effect in effects)
        {
            var group = effect.Text("Group");
            var index = effect.Number("Index");
            var term = effect.Number("Term");
            Require(index > 0 && term > 0 && positions.Add((group, index)), "Duplicate or invalid committed position");
            var id = effect.Text("Operation");
            Require(pending.Remove(id, out var i), "Unknown or repeated SET");
            indexes.Add(id, index);
            var row = writes[i];
            Require(
                !Same(Stamp(row)[4].GetString(), "fail") && Same(effect.Text("Key"), row[0].GetString()) &&
                    effect.Number("Value") == row[1].GetInt64() && Same(effect.Text("Receipt"), "0100000000"),
                "Invalid receipt or SET effect");
            var matched = false;
            foreach (var call in records[i].Rows("Attempts"))
            {
                var outcome = call.Text("Outcome");
                if (Same(outcome, "ok") || Same(outcome, "info"))
                    matched |= groups is { } owners ? Same(owners.Text(effect.Text("Key")), group) : Same(call.Text("Group"), group) && call.Number("Term") == term;
            }

            Require(matched, "No matching SET attempt or owner");
        }

        foreach (var index in pending.Values)
            Require(!writes[index][4].GetBoolean(), "Missing acknowledged SET");

        return indexes;
    }

    internal static void CommittedOrder(JsonElement history, Dictionary<string, long> positions)
    {
        var ranks = new Dictionary<(string Key, long Value), long>();
        var events = new SortedDictionary<long, (string Key, long Rank, bool Response)>();
        foreach (var row in history.Rows("writes"))
        {
            if (!positions.TryGetValue(Operation(row), out var index))
                continue;

            var key = row[0].GetString()!;
            var rank = checked(2 * index);
            ranks.Add((key, row[1].GetInt64()), rank);
            events.Add(Invoke(row), (key, rank, false));
            if (row[4].GetBoolean())
                events.Add(Response(row), (key, rank, true));
        }

        foreach (var row in history.Rows("reads"))
        {
            var key = row[0].GetString()!;
            var value = row[3].GetInt64();
            var rank = value == 0 ? 1 : checked(ranks[(key, value)] + 1);
            events.Add(Invoke(row), (key, rank, false));
            events.Add(Response(row), (key, rank, true));
        }

        var completed = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var (key, rank, response) in events.Values)
        {
            if (response)
                completed[key] = Math.Max(rank, completed.GetValueOrDefault(key));
            else
                Require(rank >= completed.GetValueOrDefault(key), "Observer order contradicts Raft");
        }
    }

    internal static async Task HandoffAsync(string folder, int rf, List<Input> inputs)
    {
        var prefix = Path.Join(folder, $"{rf}-replicas-handoff");
        var path = prefix + ".history.json";
        var beforePath = prefix + ".before-restart.history.json";
        var bytes = await File.ReadAllBytesAsync(path, CancellationToken.None).ConfigureAwait(false);
        var history = Parse(bytes);
        var before = await LoadAsync(beforePath).ConfigureAwait(false);
        var records = await AttemptsAsync(path, history).ConfigureAwait(false);
        var effects = await LoadAsync(prefix + ".effects.json").ConfigureAwait(false);
        _ = Effects(history.Rows("writes"), records, [.. effects.EnumerateArray()]);
        var prior = await AttemptsAsync(beforePath, before).ConfigureAwait(false);
        for (var i = 0; i < prior.Length; i++)
            Require(JsonElement.DeepEquals(prior[i], records[i]), "Divergent attempts");

        var restart = await LoadAsync(prefix + ".restart.json").ConfigureAwait(false);
        var fault = await LoadAsync(prefix + ".fault.json").ConfigureAwait(false);
        var keys = history.Rows("keys");
        Require(
            restart.Number("startedNodes") == rf + 1 && restart.GetProperty("seedless").GetBoolean() &&
                Same(history.Text("namespace"), "dynamic-history") && keys.Length == 2 && Same(keys[0].GetString(), fault.Text("movingKey")) &&
                Same(keys[1].GetString(), fault.Text("stationaryKey")),
            "Wrong restart or register set");
        Require(Same(before.Text("scope"), "prefix") && before.Number("failedReads") == before.Rows("failedReadCalls").Length, "Invalid prefix");
        foreach (var field in new[] { "version", "namespace", "keys", "initial" })
            Require(JsonElement.DeepEquals(before.GetProperty(field), history.GetProperty(field)), field);

        Require(Same(restart.Text("movingGroup"), fault.Text("targetGroup")) && restart.Number("movingEpoch") == fault.Number("targetEpoch"), "Wrong recovered range");
        var stop = restart.Number("stoppingAt");
        var start = restart.Number("startedAt");
        var verified = restart.Number("verifiedAt");
        Require(
            stop <= restart.Number("stoppedAt") && restart.Number("stoppedAt") <= restart.Number("startingAt") &&
                restart.Number("startingAt") <= start && start <= verified,
            "Restart chronology");
        var count = 0;
        var boundary = before.Number("eventCount");
        foreach (var table in Tables)
        {
            var old = before.Rows(table);
            var rows = history.Rows(table);
            var column = Same(table, "writes") ? 2 : 1;
            count += old.Length;
            Require(rows.Length >= old.Length, "Truncated history");
            for (var i = 0; i < rows.Length; i++)
            {
                var row = rows[i];
                var left = row[column].GetInt64();
                var right = row[column + 1].GetInt64();
                var valid = i < old.Length
                    ? JsonElement.DeepEquals(old[i], row) && Response(row) <= boundary && right <= stop
                    : left >= start && right <= verified;
                Require(left <= right && valid, "Divergent history or invalid restart window");
            }
        }

        Require(count > 0 && count * 2 == boundary, "Incomplete prefix");
        foreach (var key in keys)
            CheckReadback(key, before, history, boundary);

        inputs.Add(new Input(Path.GetFileName(path), bytes));
    }

    private static void CheckReadback(JsonElement key, JsonElement before, JsonElement history, long boundary)
    {
        Require(Confirmed("writes") && Confirmed("reads"), "No progress");

        bool Confirmed(string table)
        {
            foreach (var row in before.GetProperty(table).EnumerateArray())
            {
                if (Same(row[0].GetString(), key.GetString()) && Same(Stamp(row)[4].GetString(), "ok"))
                    return true;
            }

            return false;
        }

        List<JsonElement> AfterBoundary(string table)
        {
            var matches = new List<JsonElement>(2);
            foreach (var row in history.GetProperty(table).EnumerateArray())
            {
                if (Same(row[0].GetString(), key.GetString()) && Invoke(row) > boundary)
                    matches.Add(row);
            }

            return matches;
        }

        var reads = AfterBoundary("reads");
        var writes = AfterBoundary("writes");
        Require(
            reads.Count == 2 && writes.Count == 1 && reads[0][3].GetInt64() > 0 && writes[0][4].GetBoolean() &&
                Response(reads[0]) < Invoke(writes[0]) && Response(writes[0]) < Invoke(reads[1]) &&
                reads[1][3].GetInt64() == writes[0][1].GetInt64(),
            "Missing recovery readback");
    }
}
