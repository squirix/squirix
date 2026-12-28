using System;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using static Squirix.Tools.ArchiveChecks;
using static Squirix.Tools.Evidence;
using static Squirix.Tools.SampleHistory;

namespace Squirix.Tools;

internal static class GeometryChecks
{
    internal static async Task VerifyAsync(string folder)
    {
        var root = Directory.CreateDirectory(Path.Join(folder, "dynamic-histories")).FullName;
        var marker = Path.Join(folder, "revision.json");
        var report = new JsonObject();
        var inputs = new List<Replay.Input>();
        string[] args = ["--geometry", "--revision", SampleArchive.RevisionId];
        Task CheckAsync()
        {
            return Replay.CollectAsync(args, root, [], []);
        }

        await CreateAsync(root, 3).ConfigureAwait(false);
        await CreateAsync(root, 5).ConfigureAwait(false);
        await RejectAsync(CheckAsync).ConfigureAwait(false);
        var revision = new JsonObject { ["tested"] = SampleArchive.RevisionId, ["schedules"] = "fixed-regression" };
        await WriteAsync(marker, revision).ConfigureAwait(false);
        await MutateAsync(marker, static row => row["tested"] = new string('b', 40), CheckAsync).ConfigureAwait(false);
        await MutateAsync(marker, static row => row["schedules"] = "unrelated", CheckAsync).ConfigureAwait(false);
        await Replay.CollectAsync(args, root, inputs, report).ConfigureAwait(false);
        var bytes = await File.ReadAllBytesAsync(marker, CancellationToken.None).ConfigureAwait(false);
        Require(Same(report["revision"]!.ToString(), SampleArchive.RevisionId), "Wrong revision");
        Require(Same(report["revisionFileSha256"]!.ToString(), Convert.ToHexStringLower(SHA256.HashData(bytes))), "Marker hash mismatch");
        Require(inputs.Count == 2 && Same(inputs[0].Name, "geometry-rf3.history.json"), "Missing geometry cases");
        var merge = Path.Join(root, "geometry-rf3.merge.json");
        await MutateAsync(merge, static r => r["parents"] = new JsonArray("r", "l"), CheckAsync).ConfigureAwait(false);
        await MutateAsync(merge, static r => r["releasing"] = 26, CheckAsync).ConfigureAwait(false);
        await MutateAsync(merge, static r => r["verified"] = 38, CheckAsync).ConfigureAwait(false);
        await MutateAsync(merge, static r => r["Attempt"] = "a", CheckAsync).ConfigureAwait(false);
        await MutateAsync(Path.Join(root, "geometry-rf3.effects.json"), static r => r[2]!["Index"] = 4, CheckAsync).ConfigureAwait(false);
    }

    private static JsonArray One(string value) => [value];

    private static async Task CreateAsync(string root, int rf)
    {
        var prefix = Path.Join(root, $"geometry-rf{rf}");
        string[] keys = ["left", "right"];
        var history = new SampleHistory(rf, "geometry-history", keys);
        for (var value = 1; value <= 5; value++)
            foreach (var key in keys)
            {
                history.Add(key, 1, true, value);
                history.Add(key, 2, false, value);
            }

        var owner = new Guid(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 42);
        var effects = new JsonArray();
        await history.SaveAsync(prefix + ".history.json", effects, owner.ToString("N"), indices: [1, 2, 6, 7, 8, 9, 13, 14, 15, 16]).ConfigureAwait(false);
        await WriteAsync(prefix + ".effects.json", effects).ConfigureAwait(false);
        foreach (var split in new[] { true, false })
        {
            var operation = split ? "split" : "merge";
            var row = new JsonObject
            {
                ["operation"] = operation,
                ["replicas"] = rf,
                ["Owner"] = owner.ToString("D"),
                ["boundary"] = 11,
                ["keys"] = new JsonArray("left", "right"),
                ["Attempt"] = split ? "a" : "b",
                ["parents"] = split ? One("p") : new JsonArray("l", "r"),
                ["successors"] = split ? new JsonArray("l", "r") : One("m"),
                ["active"] = split ? 8 : 24,
                ["releasing"] = split ? 16 : 32,
                ["completed"] = split ? 16 : 32,
                ["verified"] = split ? 24 : 40,
                ["Reservation"] = split ? 1 : 5,
                ["Decision"] = split ? 2 : 6,
                ["Published"] = split ? 3 : 7,
                ["Released"] = split ? 4 : 8,
                ["fence"] = new JsonObject { ["Index"] = split ? 3 : 10 },
                ["applied"] = new JsonObject { ["Index"] = split ? 4 : 11 },
                ["cleanup"] = new JsonObject { ["Index"] = split ? 5 : 12 },
            };
            await WriteAsync(prefix + "." + operation + ".json", row).ConfigureAwait(false);
        }
    }
}
