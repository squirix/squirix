#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;

string? baseline = null;
string? candidate = null;
string? output = null;
for (var i = 0; i + 1 < args.Length; i += 2)
{
    switch (args[i])
    {
        case "--baseline":
            baseline = args[i + 1];
            break;
        case "--candidate":
            candidate = args[i + 1];
            break;
        case "--output":
            output = args[i + 1];
            break;
        default:
            await ErrorAsync($"Unknown option {args[i]}").ConfigureAwait(false);
            return 2;
    }
}

if (baseline == null || candidate == null || (args.Length % 2) != 0)
{
    await ErrorAsync("Expected --baseline and --candidate directories, and an optional --output file.").ConfigureAwait(false);
    return 2;
}

try
{
    baseline = Path.GetFullPath(baseline);
    candidate = Path.GetFullPath(candidate);
    var baselineNdar = FindLatest(baseline, "*.ndar");
    var candidateNdar = FindLatest(candidate, "*.ndar");
    var baselineXml = FindLatest(baseline, "CodeRuleResult.xml");
    var candidateXml = FindLatest(candidate, "CodeRuleResult.xml");
    var previous = await ReadIssuesAsync(baselineXml).ConfigureAwait(false);
    var current = await ReadIssuesAsync(candidateXml).ConfigureAwait(false);
    var added = new JsonArray();
    var worsened = new JsonArray();
    var newFailures = new JsonArray();
    var worsenedFailures = new JsonArray();
    foreach (var (key, issue) in current)
    {
        var matched = issue["matched"]!.GetValue<int>();
        if (!previous.TryGetValue(key, out var prior))
        {
            added.Insert(added.Count, issue);
            newFailures.Insert(newFailures.Count, JsonValue.Create(Describe("new", issue, matched)));
        }
        else if (matched > prior["matched"]!.GetValue<int>())
        {
            worsened.Insert(worsened.Count, issue);
            worsenedFailures.Insert(worsenedFailures.Count, JsonValue.Create(Describe("worsened", issue, matched)));
        }
    }

    foreach (var failure in worsenedFailures)
        newFailures.Add(failure?.DeepClone());

    var ok = newFailures.Count == 0;
    var report = new JsonObject
    {
        ["baselineNdar"] = baselineNdar,
        ["candidateNdar"] = candidateNdar,
        ["baselineXml"] = baselineXml,
        ["candidateXml"] = candidateXml,
        ["baselineIssueCount"] = previous.Count,
        ["candidateIssueCount"] = current.Count,
        ["newIssues"] = added,
        ["worsenedIssues"] = worsened,
        ["failures"] = newFailures,
        ["ok"] = ok,
    };
    var bytes = new MemoryStream();
    await using var byteScope = bytes.ConfigureAwait(false);
    var writer = new Utf8JsonWriter(bytes, new JsonWriterOptions { Indented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping });
    await using (writer.ConfigureAwait(false))
        report.WriteTo(writer);

    var text = Encoding.UTF8.GetString(bytes.ToArray()) + "\n";
    await Console.Out.WriteAsync(text.AsMemory(), CancellationToken.None).ConfigureAwait(false);
    if (output != null)
    {
        _ = Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(output))!);
        await File.WriteAllTextAsync(output, text, CancellationToken.None).ConfigureAwait(false);
    }

    return ok ? 0 : 2;
}
catch (Exception error) when (error is IOException or UnauthorizedAccessException or FormatException or System.Xml.XmlException)
{
    await ErrorAsync(error.Message).ConfigureAwait(false);
    return 1;
}

static Task ErrorAsync(string message)
{
    return Console.Error.WriteLineAsync(message.AsMemory(), CancellationToken.None);
}

static string FindLatest(string directory, string pattern)
{
    FileInfo? newest = null;
    foreach (var file in new DirectoryInfo(directory).EnumerateFiles(pattern, SearchOption.AllDirectories))
    {
        if (newest == null || file.LastWriteTimeUtc > newest.LastWriteTimeUtc)
            newest = file;
    }

    return newest?.FullName ?? MissingReport(directory, pattern);
}

static string MissingReport(string directory, string pattern)
{
    throw new FileNotFoundException($"{pattern} not found under {directory}");
}

static async Task<SortedDictionary<string, JsonObject>> ReadIssuesAsync(string path)
{
    var document = new XmlDocument();
    document.LoadXml(await File.ReadAllTextAsync(path, CancellationToken.None).ConfigureAwait(false));
    var issues = new SortedDictionary<string, JsonObject>(StringComparer.Ordinal);
    foreach (XmlElement query in document.GetElementsByTagName("Query"))
    {
        var matchedText = query.GetAttribute("NbNodeMatched");
        var matched = matchedText.Length == 0 ? 0 : int.Parse(matchedText, CultureInfo.InvariantCulture);
        var status = query.GetAttribute("Status");
        if (matched <= 0 || string.Equals(status, "Error", StringComparison.Ordinal) || string.Equals(status, "RuleError", StringComparison.Ordinal))
            continue;

        var id = query.GetAttribute("RuleId");
        var name = query.GetAttribute("Name");
        var fullName = query.GetAttribute("FullName");
        var parts = fullName.Split('\\', StringSplitOptions.TrimEntries);
        var group = string.Empty;
        if (parts.Length >= 2)
            group = parts[0].Contains("Rules", StringComparison.Ordinal) ? parts[1] : parts[0];

        issues[$"{id}|{name}"] = new JsonObject
        {
            ["ruleId"] = id,
            ["name"] = name,
            ["status"] = status,
            ["matched"] = matched,
            ["fullName"] = fullName,
            ["group"] = group,
        };
    }

    return issues;
}

static string Describe(string kind, JsonObject issue, int matched)
{
    return string.Create(CultureInfo.InvariantCulture, $"{kind} issue: {issue["ruleId"]} {issue["name"]} ({issue["status"]}, matched={matched}, group={issue["group"]})");
}
