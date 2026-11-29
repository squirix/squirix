#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Xml;

if (args.Length != 2)
{
    await Console.Error.WriteLineAsync("Expected the TRX directory and the summary file.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}

var files = Directory.Exists(args[0]) ? Directory.GetFiles(args[0], "*.trx", SearchOption.AllDirectories) : [];
var results = new List<(TimeSpan Duration, string Name, string Text)>();
var skipped = 0;
foreach (var file in files)
{
    var rows = new List<(TimeSpan Duration, string Name, string Text)>();
    try
    {
        using var reader = XmlReader.Create(file, new XmlReaderSettings { Async = true });
        while (await reader.ReadAsync().ConfigureAwait(false))
        {
            if (reader.NodeType != XmlNodeType.Element || !string.Equals(reader.LocalName, "UnitTestResult", StringComparison.Ordinal))
                continue;

            var text = reader.GetAttribute("duration");
            if (text != null && TimeSpan.TryParseExact(text, "c", CultureInfo.InvariantCulture, out var duration)
                && duration >= TimeSpan.Zero)
            {
                var name = reader.GetAttribute("testName");
                rows.Add((duration, string.IsNullOrEmpty(name) ? "<unknown>" : name, text));
            }
        }

        results.AddRange(rows);
    }
    catch (Exception exception) when (exception is XmlException or IOException or UnauthorizedAccessException)
    {
        skipped++;
    }
}

var lines = new List<string> { "### Slowest tests (top 5)" };
if (files.Length == 0)
    lines.Add("_No TRX files were found._");
else if (results.Count == 0)
    lines.Add("_No per-test durations found in TRX files._");

results.Sort(static (first, second) =>
{
    var result = second.Duration.CompareTo(first.Duration);
    if (result == 0)
        result = string.CompareOrdinal(second.Name, first.Name);

    return result == 0 ? string.CompareOrdinal(second.Text, first.Text) : result;
});
for (var index = 0; index < Math.Min(results.Count, 5); index++)
{
    var (_, name, text) = results[index];
    lines.Add($"- {name} - {text}");
}

if (skipped > 0)
{
    lines.Add(string.Empty);
    lines.Add(string.Create(CultureInfo.InvariantCulture, $"_Skipped malformed TRX: {skipped}_"));
}

await File.AppendAllTextAsync(args[1], string.Join('\n', lines) + "\n", CancellationToken.None).ConfigureAwait(false);
return 0;
