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
    [Test]
    [Explicit]
    public async Task ReplayCapturedBatch(CancellationToken token)
    {
        var directory = Environment.GetEnvironmentVariable("SQUIRIX_REGISTER_REPLAY") ??
            throw new InvalidDataException("Missing register replay directory.");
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
        var verdicts = new List<Verdict>();
        foreach (var entry in manifest.RootElement.EnumerateArray())
        {
            var path = entry.GetProperty("path").GetString();
            if (string.IsNullOrEmpty(path) || Path.IsPathRooted(path) || path.Contains('\\') ||
                Array.Exists(path.Split('/'), part => part is "" or "." or "..") || !seen.Add(path))
                throw new InvalidDataException("Invalid or duplicate register history path.");

            var bytes = await File.ReadAllBytesAsync(Path.Join(directory, path), token);
            var digest = Convert.ToHexStringLower(SHA256.HashData(bytes));
            if (digest != entry.GetProperty("sha256").GetString())
                throw new InvalidDataException($"History changed before replay: {path}.");

            using var document = JsonDocument.Parse(bytes);
            var root = document.RootElement;
            if (root.GetProperty("version").GetInt32() != 2 || root.GetProperty("scope").GetString() != "complete")
                throw new InvalidDataException($"Incomplete history: {path}.");

            var expected = true;
            if (root.GetProperty("namespace").GetString() == "control")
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
            verdicts.Add(new Verdict(path, digest, expected, accepted, violations));
        }

        await File.WriteAllBytesAsync(Path.Join(directory, "internal.json"), JsonSerializer.SerializeToUtf8Bytes(verdicts), token);
        _ = await Assert.That(controls.Count).IsEqualTo(0);
        _ = await Assert.That(real).IsGreaterThan(0);
        foreach (var result in verdicts)
            _ = await Assert.That(result.Accepted).IsEqualTo(result.Expected).Because(result.Path);
    }

    private sealed record Verdict(string Path, string Sha256, bool Expected, bool Accepted, List<string> Violations);
}
