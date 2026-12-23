using System;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.E2ETests.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cache.MultiNode.Failover;

/// <summary>Checks the original register bytes independently of the external checker's interpretation.</summary>
[Property("Suite", "ProcessChaos")]
public sealed class JointRegisterReplayTests
{
    /// <summary>Require both positive and negative controls and every complete register in the job manifest.</summary>
    /// <param name="token">Replay cancellation.</param>
    /// <exception cref="InvalidDataException">The manifest, evidence or expected verdict is invalid.</exception>
    [Test]
    [Explicit]
    public async Task ReplayCapturedBatch(CancellationToken token)
    {
        var directory = Environment.GetEnvironmentVariable("SQUIRIX_REGISTER_REPLAY") ?? MissingDirectory();
        using var manifest = JsonDocument.Parse(await File.ReadAllBytesAsync(Path.Join(directory, "cases.json"), token));
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var controls = new Dictionary<string, bool>(StringComparer.Ordinal)
        {
            ["overlap.control.json"] = true,
            ["unknown-omitted.control.json"] = true,
            ["unknown-late.control.json"] = true,
            ["refused.control.json"] = true,
            ["refusal-applied.control.json"] = false,
            ["stale.control.json"] = false,
            ["lost.control.json"] = false,
        };
        var real = 0;
        var verdicts = new List<HistoryJsonContext.Verdict>();
        foreach (var entry in manifest.RootElement.EnumerateArray())
        {
            var path = ReadPath(entry, seen);

            var bytes = await File.ReadAllBytesAsync(Path.Join(directory, path), token);
            var digest = Convert.ToHexStringLower(SHA256.HashData(bytes));
            if (!string.Equals(digest, entry.GetProperty("sha256").GetString(), StringComparison.Ordinal))
                throw new InvalidDataException($"History changed before replay: {path}.");

            using var document = JsonDocument.Parse(bytes);
            var root = document.RootElement;
            if (root.GetProperty("version").GetInt32() != 2 || !string.Equals(root.GetProperty("scope").GetString(), "complete", StringComparison.Ordinal))
                throw new InvalidDataException($"Incomplete history: {path}.");

            var expected = true;
            if (string.Equals(root.GetProperty("namespace").GetString(), "control", StringComparison.Ordinal))
            {
                if (!controls.Remove(Path.GetFileName(path), out expected))
                    throw new InvalidDataException($"Unexpected register control: {path}.");
            }
            else
            {
                real++;
            }

            if (expected != entry.GetProperty("expected").GetBoolean())
                throw new InvalidDataException($"Unexpected register expectation: {path}.");

            var violations = RegisterHistoryFile.ReplayCaptured(root, token);
            var accepted = violations.Count == 0;
            verdicts.Add(new HistoryJsonContext.Verdict(path, digest, expected, accepted, violations));
        }

        await File.WriteAllBytesAsync(Path.Join(directory, "internal.json"), JsonSerializer.SerializeToUtf8Bytes(verdicts, HistoryJsonContext.Default.Verdicts), token);
        _ = await Assert.That(controls.Count).IsEqualTo(0);
        _ = await Assert.That(real).IsGreaterThan(0);
        foreach (var result in verdicts)
            _ = await Assert.That(result.Accepted).IsEqualTo(result.Expected).Because(result.Path);
    }

    private static string MissingDirectory() => throw new InvalidDataException("Missing register replay directory.");

    private static string ReadPath(JsonElement entry, HashSet<string> seen)
    {
        var path = entry.GetProperty("path").GetString();
        if (string.IsNullOrEmpty(path) || Path.IsPathRooted(path) || path.Contains('\\', StringComparison.Ordinal) || !seen.Add(path))
            throw new InvalidDataException("Invalid or duplicate register history path.");

        foreach (var segment in path.AsSpan().Split('/'))
        {
            var part = path.AsSpan()[segment];
            if (part is [] or ['.'] or ['.', '.'])
                throw new InvalidDataException("Invalid or duplicate register history path.");
        }

        return path;
    }
}
