using System;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using static Squirix.Tools.Evidence;

namespace Squirix.Tools;

/// <summary>Produces register histories with corresponding attempt and effect evidence.</summary>
internal sealed class SampleHistory
{
    private readonly JsonArray _writes = [];
    private readonly JsonArray _reads = [];
    private readonly int _identity;
    private readonly string _scope;
    private readonly string[] _keys;
    private int _count;

    internal SampleHistory(int identity, string scope, params string[] keys)
    {
        _identity = identity;
        _scope = scope;
        _keys = keys;
    }

    internal int Count => _count;

    internal static void Push(JsonArray array, JsonNode node) => array.Add(node);

    internal static Task WriteAsync(string path, JsonNode node) => File.WriteAllTextAsync(path, node.ToJsonString(), CancellationToken.None);

    internal void Add(string key, int client, bool write = false, int value = 1)
    {
        var index = _count + 1;
        _count += 2;
        var stamp = new JsonArray($"{client:x32}", $"018f643aa15d7000aadb{_identity:x4}{index:x8}", index, index + 1, "ok");
        if (write)
            Push(_writes, new JsonArray(key, value, index, index + 1, true, stamp));
        else
            Push(_reads, new JsonArray(key, index, index + 1, value, stamp));
    }

    internal void Overlap()
    {
        var left = _writes[^2]!;
        var right = _writes[^1]!;
        var start = left[2]!.GetValue<int>();
        left[3] = start + 3;
        left[5]![3] = start + 3;
        right[2] = start + 1;
        right[5]![2] = start + 1;
        right[3] = start + 2;
        right[5]![3] = start + 2;
    }

    internal JsonObject Snapshot(bool prefix = false)
    {
        return new JsonObject
        {
            ["version"] = 2,
            ["namespace"] = _scope,
            ["keys"] = new JsonArray(Array.ConvertAll(_keys, static key => (JsonNode)key)),
            ["initial"] = 0,
            ["scope"] = prefix ? "prefix" : "complete",
            ["writes"] = _writes.DeepClone(),
            ["reads"] = _reads.DeepClone(),
            ["failedReadCalls"] = new JsonArray(),
            ["failedReads"] = 0,
            ["eventCount"] = _count,
        };
    }

    internal async Task SaveAsync(string path, JsonArray effects, string owner = "group", int step = 0, int[]? indices = null, bool prefix = false)
    {
        var attempts = new JsonArray();
        for (var i = 0; i < _writes.Count; i++)
        {
            var row = _writes[i]!;
            var key = row[0]!.GetValue<string>();
            var value = row[1]!.GetValue<int>();
            var client = Guid.Parse(row[5]![0]!.GetValue<string>()).ToString("D");
            var operation = row[5]![1]!.GetValue<string>();
            var call = new JsonObject
            {
                ["Number"] = 1,
                ["Cache"] = _scope,
                ["Key"] = key,
                ["Operation"] = operation,
                ["Endpoint"] = "localhost:1",
                ["Asking"] = false,
                ["Group"] = owner,
                ["Term"] = 1,
                ["Start"] = row[2]!.DeepClone(),
                ["End"] = row[3]!.DeepClone(),
                ["Outcome"] = "ok",
                ["Error"] = null,
            };
            Push(attempts, new JsonObject
            {
                ["Client"] = client,
                ["Operation"] = operation,
                ["Key"] = key,
                ["Value"] = value,
                [nameof(Count)] = 1,
                ["Attempts"] = new JsonArray(call),
            });
            Push(effects, new JsonObject
            {
                ["Group"] = Same(_scope, "process-chaos") ? $"group-{Array.IndexOf(_keys, key)}" : owner,
                ["Index"] = indices?[i] ?? ((100 * step) + i + 1),
                ["Term"] = 1,
                ["Operation"] = operation,
                ["Key"] = key,
                ["Value"] = value,
                ["Receipt"] = "0100000000",
            });
        }

        await WriteAsync(path, Snapshot(prefix)).ConfigureAwait(false);
        await WriteAsync(path + ".attempts.json", attempts).ConfigureAwait(false);
    }
}
