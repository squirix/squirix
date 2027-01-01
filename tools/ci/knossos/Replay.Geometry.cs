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

/// <content>Geometry validation for recorded histories.</content>
internal static partial class Campaign
{
    internal static async Task GeometryAsync(string root, int rf, List<Input> inputs)
    {
        var prefix = Path.Join(root, $"geometry-rf{rf}");
        var path = prefix + ".history.json";
        var bytes = await File.ReadAllBytesAsync(path, CancellationToken.None).ConfigureAwait(false);
        var history = Parse(bytes);
        var records = await AttemptsAsync(path, history).ConfigureAwait(false);
        var effects = await LoadAsync(prefix + ".effects.json").ConfigureAwait(false);
        var positions = Effects(history.Rows("writes"), records, [.. effects.EnumerateArray()]);
        CommittedOrder(history, positions);
        var keys = history.Rows("keys");
        Require(
            keys.Length == 2 && !JsonElement.DeepEquals(keys[0], keys[1]) && Same(history.Text("namespace"), "geometry-history") &&
                Same(history.Text("scope"), "complete"),
            "Wrong geometry registers");
        var split = await LoadAsync(prefix + ".split.json").ConfigureAwait(false);
        var merge = await LoadAsync(prefix + ".merge.json").ConfigureAwait(false);
        var owner = Guid.Parse(split.Text("Owner")).ToString("N");
        foreach (var effect in effects.EnumerateArray())
            Require(Same(effect.Text("Group"), owner), "Wrong geometry owner");

        var ranges = new HashSet<string>(StringComparer.Ordinal);
        foreach (var id in split.Rows("parents"))
            _ = ranges.Add(id.GetString()!);

        foreach (var id in split.Rows("successors"))
            _ = ranges.Add(id.GetString()!);

        foreach (var id in merge.Rows("successors"))
            _ = ranges.Add(id.GetString()!);

        Require(
            Same(split.Text("Owner"), merge.Text("Owner")) && JsonElement.DeepEquals(split.GetProperty("boundary"), merge.GetProperty("boundary")) &&
                !Same(split.Text("Attempt"), merge.Text("Attempt")) && JsonElement.DeepEquals(split.GetProperty("successors"), merge.GetProperty("parents")) &&
                split.Rows("successors").Length == 2 && split.Rows("parents").Length == 1 && merge.Rows("successors").Length == 1 && ranges.Count == 4 &&
                split.Number("Released") < merge.Number("Reservation") && split.GetProperty("cleanup").Number("Index") < merge.GetProperty("fence").Number("Index") &&
                split.Number("verified") == merge.Number("active") && merge.Number("verified") == history.Number("eventCount"),
            "Disconnected geometry transitions");
        foreach (var (action, step) in new[] { ("split", split), ("merge", merge) })
        {
            var active = step.Number("active");
            var releasing = step.Number("releasing");
            var completed = step.Number("completed");
            var verified = step.Number("verified");
            var fence = step.GetProperty("fence").Number("Index");
            var applied = step.GetProperty("applied").Number("Index");
            var cleanup = step.GetProperty("cleanup").Number("Index");
            Require(
                Same(step.Text("operation"), action) && step.Number("replicas") == rf &&
                    JsonElement.DeepEquals(step.GetProperty("keys"), history.GetProperty("keys")) &&
                    step.Number("Reservation") > 0 && step.Number("Reservation") < step.Number("Decision") && step.Number("Decision") < step.Number("Published") &&
                    step.Number("Published") < step.Number("Released") && fence > 0 && fence < applied && applied < cleanup &&
                    active > 0 && active < releasing && releasing <= completed && completed < verified,
                "Invalid geometry schedule");
            foreach (var index in positions.Values)
                Require(index < fence || index > cleanup, "SET inside fence");

            foreach (var key in keys)
                CheckKey(key);

            void CheckKey(JsonElement key)
            {
                var beforeFence = false;
                var duringFence = false;
                var readback = false;
                foreach (var write in history.GetProperty("writes").EnumerateArray())
                {
                    if (!JsonElement.DeepEquals(write[0], key))
                        continue;

                    duringFence |= During(write);
                    if (Invoke(write) > active && positions.TryGetValue(Operation(write), out var index))
                        Require(index > cleanup, "Late SET before geometry release");

                    if (!write[4].GetBoolean())
                        continue;

                    beforeFence = beforeFence || (Response(write) <= active && positions[Operation(write)] < fence);
                    readback = readback || (Invoke(write) > completed && HasReadback(write));
                }

                Require(beforeFence, "Missing pre-fence SET");
                Require(duringFence && (HasRead("reads") || HasRead("failedReadCalls")), "Missing call during geometry fence");
                Require(readback, "Missing geometry readback");

                bool HasRead(string table)
                {
                    foreach (var read in history.GetProperty(table).EnumerateArray())
                    {
                        if (JsonElement.DeepEquals(read[0], key) && During(read))
                            return true;
                    }

                    return false;
                }

                bool HasReadback(JsonElement write)
                {
                    foreach (var read in history.GetProperty("reads").EnumerateArray())
                    {
                        if (JsonElement.DeepEquals(read[0], key) && Response(write) < Invoke(read) && Response(read) <= verified &&
                            read[3].GetInt64() == write[1].GetInt64())
                            return true;
                    }

                    return false;
                }
            }

            bool During(JsonElement row)
            {
                return active < Invoke(row) && Invoke(row) <= releasing && Response(row) <= completed;
            }
        }

        inputs.Add(new Input(Path.GetFileName(path), bytes));
    }
}
