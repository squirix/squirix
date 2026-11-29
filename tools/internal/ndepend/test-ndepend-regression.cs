#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

var options = new Dictionary<string, string>(StringComparer.Ordinal);
for (var i = 0; i + 1 < args.Length; i += 2)
    options[args[i]] = args[i + 1];

if ((args.Length % 2) != 0 || !options.TryGetValue("--output", out var output)
    || !options.TryGetValue("--ndepend-console", out var ndependConsole))
{
    await Console.Error.WriteLineAsync("Expected --ndepend-console and --output, and an optional --repo.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}

var toolDirectory = AppContext.GetData("EntryPointFileDirectoryPath") as string;
var defaultRepo = toolDirectory == null ? Environment.CurrentDirectory : Path.GetFullPath(Path.Join(toolDirectory, "..", "..", ".."));
var repo = Path.GetFullPath(options.GetValueOrDefault("--repo", defaultRepo));
var verifier = Path.Join(repo, "tools", "internal", "ndepend", "verify-ndepend-regression.cs");
var workspace = Directory.CreateDirectory(output).FullName;
var same = await CreateReportAsync("clean", 0).ConfigureAwait(false);
var dirty = await CreateReportAsync("dirty", 2).ConfigureAwait(false);
var improved = await CreateReportAsync("improved", 1).ConfigureAwait(false);
var (sameExit, _) = await RunAsync(same, same, "clean-vs-clean").ConfigureAwait(false);
var (dirtyExit, failures) = await RunAsync(same, dirty, "clean-vs-dirty").ConfigureAwait(false);
var (betterExit, _) = await RunAsync(dirty, improved, "dirty-vs-improved").ConfigureAwait(false);
var (worseExit, worseFailures) = await RunAsync(improved, dirty, "improved-vs-dirty").ConfigureAwait(false);
if (sameExit != 0 || dirtyExit != 2 || failures.Count != 3 || betterExit != 0
    || worseExit != 2 || worseFailures.Count != 1 || !worseFailures[0]!.GetValue<string>().StartsWith("worsened issue:", StringComparison.Ordinal))
{
    await Console.Error.WriteLineAsync("An NDepend regression control produced an unexpected result.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 1;
}

var evidencePath = Path.Join(workspace, "evidence.json");
var evidence = new JsonObject
{
    ["cleanVsCleanExit"] = sameExit,
    ["cleanVsDirtyExit"] = dirtyExit,
    ["dirtyVsImprovedExit"] = betterExit,
    ["failures"] = failures.DeepClone(),
    ["ndependConsole"] = ndependConsole,
};
await File.WriteAllTextAsync(evidencePath, evidence.ToJsonString() + "\n", CancellationToken.None).ConfigureAwait(false);
await Console.Out.WriteLineAsync($"Four NDepend regression controls passed. Wrote {evidencePath}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
return 0;

async Task<string> CreateReportAsync(string name, int matches)
{
    var dir = Path.Join(workspace, name);
    var xmlDir = Directory.CreateDirectory(Path.Join(dir, "XmlFilesUsedToBuildReport")).FullName;
    await File.WriteAllTextAsync(Path.Join(dir, "dummy.ndar"), "NDAR", CancellationToken.None).ConfigureAwait(false);
    var data = string.Empty;
    if (matches > 0)
    {
        data =
            string.Create(CultureInfo.InvariantCulture, $"""<Query Status="RuleWarn" Name="Avoid namespaces dependency cycles" RuleId="ND1400" FullName="Project Rules \ Architecture \ Avoid namespaces dependency cycles" NbNodeMatched="{matches}" />""")
            + """<Query Status="RuleWarn" Name="Types with too many methods" RuleId="ND1201" FullName="Project Rules \ Design \ Types with too many methods" NbNodeMatched="1" />"""
            + """<Query Status="RuleWarn" Name="API breaking" RuleId="ND1800" FullName="Project Rules \ Visibility \ Potentially dead types" NbNodeMatched="1" />""";
    }

    await File.WriteAllTextAsync(Path.Join(xmlDir, "CodeRuleResult.xml"), $"<RuleResult>{data}</RuleResult>", CancellationToken.None).ConfigureAwait(false);
    return dir;
}

async Task<(int ExitCode, JsonArray Failures)> RunAsync(string baseline, string candidate, string name)
{
    var start = new ProcessStartInfo("dotnet") { UseShellExecute = false, WorkingDirectory = repo };
    var resultPath = Path.Join(workspace, $"{name}.json");
    foreach (var argument in new[] { "run", "--file", verifier, "--", "--baseline", baseline, "--candidate", candidate, "--output", resultPath })
        start.ArgumentList.Add(argument);

    using var process = new Process { StartInfo = start };
    if (!process.Start())
        throw new InvalidOperationException("Could not start the NDepend verifier.");

    await process.WaitForExitAsync(CancellationToken.None).ConfigureAwait(false);
    var report = JsonNode.Parse(await File.ReadAllTextAsync(resultPath, CancellationToken.None).ConfigureAwait(false));
    return (process.ExitCode, report!["failures"]!.AsArray());
}
