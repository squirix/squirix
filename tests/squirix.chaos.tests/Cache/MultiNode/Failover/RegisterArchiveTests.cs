using System;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.RegisterTestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests.Cache.MultiNode.Failover;

/// <summary>Verifies the archive against the completed Knossos report without running the solver again.</summary>
[Property("Suite", "ProcessChaos")]
public sealed class RegisterArchiveTests
{
    /// <summary>Require both positive and negative controls and every complete register in the job manifest.</summary>
    /// <param name="token">Validation cancellation.</param>
    /// <exception cref="InvalidDataException">The manifest, evidence or expected verdict is invalid.</exception>
    [Test]
    [Explicit]
    public async Task VerifyCapturedBatch(CancellationToken token)
    {
        var directory = Environment.GetEnvironmentVariable("SQUIRIX_REGISTER_REPLAY") ?? MissingDirectory();
        using var document = JsonDocument.Parse(await File.ReadAllBytesAsync(Path.Join(directory, "report.json"), token));
        var report = document.RootElement;
        if (!string.Equals(report.GetProperty("verdict").GetString(), "PASS", StringComparison.Ordinal))
            throw new InvalidDataException("Register replay did not pass.");

        using var manifest = JsonDocument.Parse(await ReadVerifiedAsync(directory, "cases.json", report.GetProperty("manifestSha256"), token));
        _ = await ReadVerifiedAsync(directory, "events.edn", report.GetProperty("eventsSha256"), token);
        var cases = report.GetProperty("cases");
        var index = 0;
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
        foreach (var entry in manifest.RootElement.EnumerateArray())
        {
            var path = ReadPath(entry, seen);
            using var history = JsonDocument.Parse(await ReadVerifiedAsync(directory, path, entry.GetProperty("sha256"), token));
            var root = history.RootElement;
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

            var (writes, _) = RegisterHistoryFile.DecodeCaptured(root, token);
            var violations = RegisterLinearizability.ValidateWriters(RegisterHistory.NormalizeWrites(writes));
            _ = await Assert.That(violations).IsEmpty().Because(path);
            index = VerifyResults(root, path, cases, index, expected);
        }

        _ = await Assert.That(controls.Count).IsEqualTo(0);
        _ = await Assert.That(real).IsGreaterThan(0);
        _ = await Assert.That(index).IsEqualTo(cases.GetArrayLength());
    }

    private static string MissingDirectory() => throw new InvalidDataException("Missing register replay directory.");

    private static async Task<byte[]> ReadVerifiedAsync(string directory, string path, JsonElement expected, CancellationToken token)
    {
        var bytes = await File.ReadAllBytesAsync(Path.Join(directory, path), token);
        var digest = Convert.ToHexStringLower(SHA256.HashData(bytes));
        return string.Equals(digest, expected.GetString(), StringComparison.Ordinal)
            ? bytes
            : throw new InvalidDataException($"Register archive checksum mismatch: {path}.");
    }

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

    private static int VerifyResults(JsonElement history, string path, JsonElement cases, int index, bool expected)
    {
        var counts = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var table in new[] { "writes", "reads", "failedReadCalls" })
            foreach (var row in history.GetProperty(table).EnumerateArray())
            {
                var key = row[0].GetString()!;
                counts[key] = counts.GetValueOrDefault(key) + 2;
            }

        foreach (var key in history.GetProperty("keys").EnumerateArray())
        {
            if (index >= cases.GetArrayLength())
                throw new InvalidDataException($"Missing register verdict for {path}, key {key}.");
            var result = cases[index];
            if (!string.Equals(result.GetProperty("path").GetString(), path, StringComparison.Ordinal) ||
                !JsonElement.DeepEquals(result.GetProperty("namespace"), history.GetProperty("namespace")) ||
                !JsonElement.DeepEquals(result.GetProperty("key"), key) || result.GetProperty("events").GetInt32() != counts[key.GetString()!] ||
                !string.Equals(result.GetProperty("expected").GetString(), expected ? "PASS" : "REJECT", StringComparison.Ordinal) ||
                Knossos.ParseVerdict(result.GetProperty("actual").GetString(), index) != expected)
                throw new InvalidDataException($"Invalid register verdict for {path}, key {key}.");
            index++;
        }

        return index;
    }
}
