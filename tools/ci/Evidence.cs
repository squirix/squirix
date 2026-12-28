using System;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Tools;

internal static class Evidence
{
    internal const int ParallelHandoffCount = 13;

    private static readonly SearchValues<char> Hex = SearchValues.Create("0123456789abcdef");

    internal static string[] ParallelHistories(string root)
    {
        var files = Directory.GetFiles(root, "parallel-*.jsonl");
        Require(files.Length == ParallelHandoffCount, $"Expected {ParallelHandoffCount} parallel histories, found {files.Length}");
        return files;
    }

    internal static void Require([DoesNotReturnIf(false)] bool valid, string message, [CallerArgumentExpression(nameof(valid))] string? condition = null)
    {
        if (!valid)
            throw new InvalidDataException($"{message} ({condition})");
    }

    internal static bool Same(string? left, string? right) => string.Equals(left, right, StringComparison.Ordinal);

    internal static JsonElement Parse(ReadOnlySpan<byte> raw) => JsonElement.Parse(raw, new JsonDocumentOptions { AllowDuplicateProperties = false });

    internal static async Task<JsonElement> LoadAsync(string path)
    {
        var bytes = await File.ReadAllBytesAsync(path, CancellationToken.None).ConfigureAwait(false);
        return Parse(bytes);
    }

    internal static string Text(this JsonElement value, string key)
    {
        var text = value.GetProperty(key).GetString();
        Require(!string.IsNullOrEmpty(text), $"Missing {key}");
        return text;
    }

    internal static long Number(this JsonElement value, string key) => value.GetProperty(key).GetInt64();

    internal static double Metric(this JsonElement value, string key)
    {
        var result = value.GetProperty(key).GetDouble();
        Require(double.IsFinite(result), $"Invalid {key}");
        return result;
    }

    internal static JsonElement[] Rows(this JsonElement value, string key) => [.. value.GetProperty(key).EnumerateArray()];

    internal static bool Identity(string text) => text.Length == 32 && !text.AsSpan().ContainsAnyExcept(Hex) && !Same(text, Guid.Empty.ToString("N"));

    internal static bool Revision(string text) => text.Length == 40 && !text.AsSpan().ContainsAnyExcept(Hex);

    internal static string Option(string[] args, string name)
    {
        var index = Array.IndexOf(args, name);
        Require(index >= 0 && index < args.Length - 1, $"Expected {name}");
        return args[index + 1];
    }
}
