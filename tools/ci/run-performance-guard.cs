#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include performance-guard/PerformanceComparison.cs
#:include performance-guard/PerformanceConfirmation.cs
#:include performance-guard/PerformanceProcess.cs

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;

if (args.Length is < 2 or > 3)
{
    await Console.Error.WriteLineAsync("Expected the manifest, artifact directory, and optional suite name.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}

using var stop = new CancellationTokenSource();
Task? cancellation = null;
ConsoleCancelEventHandler interrupt = (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    cancellation = stop.CancelAsync();
};
Console.CancelKeyPress += interrupt;
try
{
    return await RunAsync(args[0], args[1], args.Length == 3 ? args[2] : null, stop.Token).ConfigureAwait(false);
}
catch (Exception error) when (error is IOException or UnauthorizedAccessException or JsonException
    or InvalidOperationException or Win32Exception or TimeoutException or OperationCanceledException
    or ArgumentException or FormatException or InvalidDataException or NullReferenceException)
{
    await Console.Error.WriteLineAsync($"Performance guard failed: {error.Message}. See the preserved artifact logs.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 1;
}
finally
{
    Console.CancelKeyPress -= interrupt;
    if (cancellation != null)
        await cancellation.ConfigureAwait(false);
}

static async Task<int> RunAsync(string manifestPath, string artifactsPath, string? selectedSuite, CancellationToken cancellationToken)
{
    var entryDirectory = AppContext.GetData("EntryPointFileDirectoryPath") as string ?? Path.Join(Environment.CurrentDirectory, "tools", "ci");
    var root = ResolveLinks(Path.Join(entryDirectory, "..", ".."));
    var manifest = await PerformanceComparison.LoadManifestAsync(manifestPath).ConfigureAwait(false);
    var sourceSuites = manifest["suites"]!.AsArray();
    var firstSuiteIndex = selectedSuite == null ? 0 : PerformanceComparison.SelectSuite(manifest, selectedSuite);
    var artifacts = ResolveLinks(artifactsPath);
    if (ContainsPath(artifacts, root))
        throw new InvalidDataException("Artifacts must not be a checkout or its ancestor.");

    _ = Directory.CreateDirectory(artifacts);
    var reports = Path.Join(artifacts, "reports");
    if (Directory.Exists(reports) || File.Exists(reports))
        throw new InvalidDataException("Use a fresh artifact directory; stale reports must not satisfy the guard.");

    var logs = Path.Join(artifacts, "logs");
    var baselineCommit = manifest["baselineCommit"]!.GetValue<string>();
    var suites = manifest["suites"]!.AsArray();
    var sdkPin = Path.Join(root, "global.json");
    var markers = new List<string>();
    var currentCommit = await PerformanceProcess.GitCommitAsync(root, cancellationToken).ConfigureAwait(false);
    var releaseRoot = Path.GetFullPath(Path.Join(Environment.GetEnvironmentVariable("RUNNER_TEMP") ?? Path.GetTempPath(), $"squirix-perf-release-{Guid.NewGuid():N}"));
    var registered = false;
    try
    {
        await PerformanceProcess.ExecuteAsync(
            ["git", "worktree", "add", "--detach", releaseRoot, baselineCommit],
            root,
            Path.Join(logs, "checkout.log"),
            120,
            cancellationToken).ConfigureAwait(false);
        registered = true;
        File.Copy(sdkPin, Path.Join(releaseRoot, "global.json"), true);
        var server = Path.Join(releaseRoot, "src", "squirix.server");
        var legacyCluster = Directory.Exists(Path.Join(server, "Cluster")) && !Directory.Exists(Path.Join(server, "ClusterRuntime"));

        // Match the source tree used by the unsharded guard, including the other suites' shared sources.
        foreach (var suite in sourceSuites)
        {
            var project = RepoPath(root, suite!["project"]!.GetValue<string>());
            var projectDirectory = Path.GetDirectoryName(project)!;
            var relativeDirectory = Path.GetRelativePath(root, projectDirectory);
            foreach (var source in suite["sources"]!.AsArray())
            {
                var relative = source!.GetValue<string>();
                var original = RepoPath(projectDirectory, relative);
                var target = RepoPath(releaseRoot, Path.Join(relativeDirectory, relative));
                _ = Directory.CreateDirectory(Path.GetDirectoryName(target)!);
                if (relative.EndsWith(".cs", StringComparison.Ordinal))
                {
                    var code = await File.ReadAllTextAsync(original, cancellationToken).ConfigureAwait(false);
                    var adapted = PerformanceComparison.BaselineSource(code, legacyCluster);
                    if (!ReferenceEquals(code, adapted))
                    {
                        await File.WriteAllTextAsync(target, adapted, cancellationToken).ConfigureAwait(false);
                        continue;
                    }
                }

                File.Copy(original, target, true);
            }
        }

        for (var i = 0; i < suites.Count; i++)
            await RunPairAsync(i, suites[i]!, 1, reports).ConfigureAwait(false);

        var metadata = new JsonObject
        {
            ["baselineCommit"] = baselineCommit,
            ["currentCommit"] = currentCommit,
            ["manifest"] = manifest.DeepClone(),
            ["confirmationPolicy"] = new JsonObject
            {
                ["totalPairs"] = 3,
                ["requiredRegressions"] = 2,
                ["reverseOrderOnPair"] = 2,
            },
        };
        await WriteMetadataAsync(Path.Join(artifacts, "run.json"), metadata, cancellationToken).ConfigureAwait(false);
        var (markdown, failures, warnings) = await PerformanceConfirmation.ConfirmAsync(manifest, reports, RunPairAsync).ConfigureAwait(false);
        await File.WriteAllTextAsync(Path.Join(artifacts, "summary.md"), markdown, cancellationToken).ConfigureAwait(false);
        await Console.Out.WriteLineAsync(markdown.AsMemory(), cancellationToken).ConfigureAwait(false);
        var summary = Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY");
        if (!string.IsNullOrEmpty(summary))
            await File.AppendAllTextAsync(summary, markdown, cancellationToken).ConfigureAwait(false);

        await PerformanceComparison.WriteWarningsAsync(warnings, cancellationToken).ConfigureAwait(false);

        foreach (var (name, reasons) in failures)
            await Console.Error.WriteLineAsync($"{name}: {string.Join(", ", reasons)}.".AsMemory(), cancellationToken).ConfigureAwait(false);

        return failures.Count == 0 ? 0 : 1;
    }
    finally
    {
        foreach (var marker in CollectionsMarshal.AsSpan(markers))
            File.Delete(marker);

        if (registered)
        {
            await PerformanceProcess.ExecuteAsync(
                ["git", "worktree", "remove", "--force", releaseRoot],
                root,
                Path.Join(logs, "cleanup.log"),
                120,
                CancellationToken.None).ConfigureAwait(false);
        }
    }

    async Task RunPairAsync(int index, JsonNode suite, int attempt, string output)
    {
        var baselineFirst = ((firstSuiteIndex + index) % 2) == 0;
        if ((attempt % 2) == 0)
            baselineFirst = !baselineFirst;

        await RunOneAsync(suite, attempt, output, baselineFirst).ConfigureAwait(false);
        await RunOneAsync(suite, attempt, output, !baselineFirst).ConfigureAwait(false);
    }

    async Task RunOneAsync(JsonNode suite, int attempt, string output, bool baseline)
    {
        var checkout = baseline ? releaseRoot : root;
        var label = baseline ? "baseline" : "current";
        var project = RepoPath(checkout, suite["project"]!.GetValue<string>());
        var projectDirectory = Path.GetDirectoryName(project)!;
        var suiteName = suite["name"]!.GetValue<string>();
        var logPrefix = attempt == 1 ? $"{suiteName}-{label}" : $"{suiteName}-{label}-confirmation-{attempt}";
        var marker = RepoPath(projectDirectory, "global.json");
        if (!File.Exists(marker))
        {
            File.Copy(sdkPin, marker);
            markers.Add(marker);
        }

        string? program = null;
        byte[]? original = null;
        byte[]? replacement = null;
        if (suite["entryPoint"] is JsonNode entry)
        {
            var source = RepoPath(root, entry.GetValue<string>());
            program = RepoPath(projectDirectory, "Program.cs");
            original = await File.ReadAllBytesAsync(program, cancellationToken).ConfigureAwait(false);
            replacement = await File.ReadAllBytesAsync(source, cancellationToken).ConfigureAwait(false);
        }

        try
        {
            if (program != null && replacement != null)
                await File.WriteAllBytesAsync(program, replacement, cancellationToken).ConfigureAwait(false);

            await PerformanceProcess.ExecuteAsync(
                ["dotnet", "build", project, "-c", "Release", "-p:RunAnalyzers=false", "-p:EnforceCodeStyleInBuild=false"],
                checkout,
                Path.Join(logs, $"{logPrefix}-build.log"),
                600,
                cancellationToken).ConfigureAwait(false);
            var assembly = Path.Join(projectDirectory, "bin", "Release", "net10.0", $"{Path.GetFileNameWithoutExtension(project)}.dll");
            var iterationCount = manifest["minSamples"]!.GetValue<int>();
            var command = BenchmarkArguments(assembly, suite["filters"]!.AsArray(), Path.Join(output, label, suiteName), iterationCount);
            await PerformanceProcess.ExecuteAsync(command, projectDirectory, Path.Join(logs, $"{logPrefix}-benchmark.log"), 1800, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            if (program != null && original != null)
                await File.WriteAllBytesAsync(program, original, CancellationToken.None).ConfigureAwait(false);
        }
    }
}

static List<string> BenchmarkArguments(string assembly, JsonArray filters, string artifacts, int iterations)
{
    var arguments = new List<string> { "dotnet", assembly, "--filter" };
    foreach (var filter in filters)
        arguments.Add(filter!.GetValue<string>());

    arguments.AddRange([
        "--launchCount", "1", "--warmupCount", "10", "--iterationCount", iterations.ToString(CultureInfo.InvariantCulture),
        "--iterationTime", "500", "--outliers", "DontRemove", "--exporters", "json", "--artifacts", artifacts,
        "--buildTimeout", "600", "--stopOnFirstError",
    ]);
    return arguments;
}

static string RepoPath(string root, string relative)
{
    var target = ResolveLinks(Path.GetFullPath(relative, root));
    return ContainsPath(root, target) ? target : OutsideCheckout(relative);
}

static string OutsideCheckout(string relative)
{
    throw new InvalidDataException($"Path escapes the source checkout: {relative}");
}

static bool ContainsPath(string parent, string path)
{
    var relative = Path.GetRelativePath(parent, path);
    return !Path.IsPathRooted(relative)
        && !string.Equals(relative, "..", StringComparison.Ordinal)
        && !relative.StartsWith($"..{Path.DirectorySeparatorChar}", StringComparison.Ordinal);
}

static string ResolveLinks(string path)
{
    var full = Path.GetFullPath(path);
    var root = Path.GetPathRoot(full)!;
    var current = root;
    var relative = full.AsSpan(root.Length);
    foreach (var part in relative.Split(Path.DirectorySeparatorChar))
    {
        if (relative[part].IsEmpty)
            continue;

        current = Path.Join(current, relative[part].ToString());
        FileSystemInfo file = Directory.Exists(current) ? new DirectoryInfo(current) : new FileInfo(current);
        if (file.LinkTarget != null)
            current = file.ResolveLinkTarget(true)?.FullName ?? current;
    }

    return current;
}

static async Task WriteMetadataAsync(string path, JsonObject metadata, CancellationToken cancellationToken)
{
    var stream = new MemoryStream();
    await using var streamScope = stream.ConfigureAwait(false);
    var writer = new Utf8JsonWriter(stream, new JsonWriterOptions { Indented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping });
    await using (writer.ConfigureAwait(false))
        metadata.WriteTo(writer);

    stream.WriteByte(10);
    await File.WriteAllBytesAsync(path, stream.ToArray(), cancellationToken).ConfigureAwait(false);
}
