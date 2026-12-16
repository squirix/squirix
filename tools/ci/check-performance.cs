#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include performance-guard/PerformanceComparison.cs

using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using Squirix.Tools;

if (args.Length != 3 && (args.Length != 5 || !string.Equals(args[3], "--report", StringComparison.Ordinal)))
{
    await Console.Error.WriteLineAsync("Expected manifest, baseline, current and optional --report file.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}

try
{
    var manifest = await PerformanceComparison.LoadManifestAsync(args[0]).ConfigureAwait(false);
    var (report, failures, _, warnings) = await PerformanceComparison.CompareAsync(manifest, args[1], args[2]).ConfigureAwait(false);
    await PerformanceComparison.WriteWarningsAsync(warnings, CancellationToken.None).ConfigureAwait(false);
    await Console.Out.WriteLineAsync(report.AsMemory(), CancellationToken.None).ConfigureAwait(false);
    if (args.Length == 5)
        await File.WriteAllTextAsync(args[4], report, CancellationToken.None).ConfigureAwait(false);

    var summary = Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY");
    if (!string.IsNullOrEmpty(summary))
        await File.AppendAllTextAsync(summary, report, CancellationToken.None).ConfigureAwait(false);

    foreach (var (name, reasons) in failures)
        await Console.Error.WriteLineAsync($"{name}: {string.Join(", ", reasons)}.".AsMemory(), CancellationToken.None).ConfigureAwait(false);

    return failures.Count == 0 ? 0 : 1;
}
catch (Exception error) when (error is InvalidDataException or InvalidOperationException or IOException or JsonException or NullReferenceException or FormatException)
{
    await Console.Error.WriteLineAsync($"Performance guard could not validate its measurements: {error.Message}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 1;
}
