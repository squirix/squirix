#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include Evidence.cs

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Xml;
using Squirix.Tools;

if (args.Length < 2)
    throw new ArgumentException("Expected a TRX directory and at least one suite name.", nameof(args));

var suites = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
HashSet<string>? required = null;
foreach (var line in await File.ReadAllLinesAsync("tools/ci/required-chaos-tests.txt", CancellationToken.None).ConfigureAwait(false))
{
    if (line.Length == 0)
        continue;

    if (line is ['[', .., ']'])
    {
        var cases = new HashSet<string>(StringComparer.Ordinal);
        suites.Add(line[1..^1], cases);
        required = cases;
    }
    else if (required?.Add(line) != true)
    {
        throw new InvalidDataException($"Invalid or duplicate scenario: {line}");
    }
}

foreach (var suite in args[1..])
{
    var missing = suites[suite];
    if (missing.Count == 0)
        throw new InvalidDataException($"No required scenarios for {suite}.");

    var passed = 0;
    using var reader = XmlReader.Create(Path.Join(args[0], suite + ".trx"), new XmlReaderSettings { Async = true });
    while (await reader.ReadAsync().ConfigureAwait(false))
    {
        if (reader.NodeType != XmlNodeType.Element || reader.Depth != 2 ||
            !string.Equals(reader.LocalName, "UnitTestResult", StringComparison.Ordinal) ||
            !string.Equals(reader.GetAttribute("outcome"), "Passed", StringComparison.Ordinal))
            continue;

        _ = missing.Remove(reader.GetAttribute("testName")!);
        passed++;
    }

    if (missing.Count != 0)
        throw new InvalidDataException($"Missing or unsuccessful scenarios in {suite}: {string.Join(", ", missing)}");

    if (string.Equals(suite, "parallel-slots", StringComparison.Ordinal) && passed != Evidence.ParallelHandoffCount)
        throw new InvalidDataException($"Expected {Evidence.ParallelHandoffCount} parallel handoffs, got {passed}.");

    var message = $"{suite} passed {passed} tests";
    Console.WriteLine(message);
    if (Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY") is { Length: > 0 } summary)
        await File.AppendAllTextAsync(summary, message + Environment.NewLine, CancellationToken.None).ConfigureAwait(false);
}
