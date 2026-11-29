#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;

if (args.Length < 2)
{
    await Console.Error.WriteLineAsync("Expected the BenchmarkDotNet artifacts directory and at least one filter.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}

var results = new List<string>();
var failures = new List<string>();
var directory = Path.Join(args[0], "results");
var reports = Directory.Exists(directory) ? Directory.GetFiles(directory, "*.json") : [];
Array.Sort(reports, StringComparer.Ordinal);
foreach (var path in reports)
{
    const string compressedExtension = "-compressed.json";
    if (path.EndsWith(compressedExtension, StringComparison.Ordinal)
        && File.Exists(path[..^compressedExtension.Length] + ".json"))
        continue;

    var report = JsonNode.Parse(await File.ReadAllTextAsync(path, CancellationToken.None).ConfigureAwait(false));
    foreach (var benchmark in report?["Benchmarks"]?.AsArray() ?? [])
    {
        var name = $"{benchmark?["Type"]}.{benchmark?["Method"]}";
        if (benchmark?["Statistics"]?["Mean"] is JsonValue value && value.TryGetValue<double>(out var mean)
            && double.IsFinite(mean) && mean >= 0)
        {
            results.Add(name);
        }
        else
        {
            var parameters = benchmark?["Parameters"]?.ToString();
            failures.Add($"{name} ({(string.IsNullOrEmpty(parameters) ? "no parameters" : parameters)}) has no successful measurement in {path}.");
        }
    }
}

for (var index = 1; index < args.Length; index++)
{
    var pattern = args[index];
    var filter = CompileFilter(pattern);
    var matched = false;
    foreach (var name in CollectionsMarshal.AsSpan(results))
    {
        if (filter.IsMatch(name))
        {
            matched = true;
            break;
        }
    }

    if (!matched)
        failures.Add($"No successful benchmark result matches {pattern}.");
}

foreach (var failure in failures)
    await Console.Error.WriteLineAsync(failure.AsMemory(), CancellationToken.None).ConfigureAwait(false);

if (failures.Count != 0)
    return 1;

await Console.Out.WriteLineAsync(string.Create(CultureInfo.InvariantCulture, $"Benchmark smoke passed: {results.Count} results cover all {args.Length - 1} filters.").AsMemory(), CancellationToken.None).ConfigureAwait(false);
return 0;

static Regex CompileFilter(string pattern)
{
    var expression = new StringBuilder("\\A");
    var index = 0;
    while (index < pattern.Length)
    {
        var character = pattern[index++];
        switch (character)
        {
            case '*':
                _ = expression.Append(".*");
                break;
            case '?':
                _ = expression.Append('.');
                break;
            case '[':
                var end = AppendClass(expression, pattern, index);
                if (end < 0)
                    _ = expression.Append("\\[");
                else
                    index = end + 1;
                break;
            default:
                if (character is '\\' or '.' or '$' or '^' or '(' or ')' or '+' or '|' or '{' or '}')
                    _ = expression.Append('\\');
                _ = expression.Append(character);
                break;
        }
    }

    _ = expression.Append("\\z");
    return new Regex(expression.ToString(), RegexOptions.Singleline | RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));
}

static int AppendClass(StringBuilder expression, string pattern, int start)
{
    var inverted = start < pattern.Length && pattern[start] == '!';
    var first = inverted ? start + 1 : start;
    var afterFirst = first < pattern.Length && pattern[first] == ']' ? first + 1 : first;
    var end = pattern.IndexOf(']', afterFirst);
    if (end < 0)
        return -1;

    var characters = new StringBuilder("[");
    if (inverted)
        _ = characters.Append('^');

    for (var index = first; index < end; index++)
    {
        var character = pattern[index];
        if (character is '\\' or '^' or '[' or ']')
            _ = characters.Append('\\');

        _ = characters.Append(character);
    }

    _ = characters.Append(']');
    try
    {
        // Descending ranges represent an empty class in fnmatch.
        _ = new Regex(characters.ToString(), RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));
        _ = expression.Append(characters);
    }
    catch (RegexParseException)
    {
        _ = expression.Append(inverted ? "." : "(?!)");
    }

    return end;
}
