using System;
using System.Collections.Generic;
using System.IO;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.UnitTests.SourceScanning;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Architecture;

/// <summary>Architecture rules that keep loggers explicit: they arrive only through required constructor or method arguments.</summary>
[Immutable]
public sealed class LoggerArchitectureTests : ServerUnitTestBase
{
    private static readonly string AssemblyPath = Path.Join(AppContext.BaseDirectory, "Squirix.Server.dll");

    private static readonly Lazy<LoggerScanResult> Findings = new(static () => LoggerArchitectureScanner.Scan(AssemblyPath));

    private static readonly TimeSpan MatchTimeout = TimeSpan.FromSeconds(1);

    private static readonly Regex NullLoggerPattern = new(
        @"\bNullLogger(?:Factory|Provider)?\b|\bLoggerFactory\s*\.\s*Create\s*\(|\bnew\s+LoggerFactory\s*\(",
        RegexOptions.CultureInvariant,
        MatchTimeout);

    private static readonly string[] ProductionSourceRoots =
    [
        Path.Join("src", "squirix"),
        Path.Join("src", "squirix.server"),
        Path.Join("src", "squirix.server.host"),
        Path.Join("src", "shared"),
    ];

    /// <summary>Ensures logger parameters, fields and properties are required and immutable.</summary>
    [Test]
    public async Task LoggersShouldBeRequired()
    {
        var violations = Findings.Value.OptionalLoggers;

        _ = await Assert.That(violations.AsMemory()).IsEmpty().Because(string.Join(Environment.NewLine, violations.AsSpan()));
    }

    /// <summary>Ensures production sources never create a null logger or a logger factory of their own.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ProductionShouldNotCreateFallbackLoggers(CancellationToken cancellationToken)
    {
        var root = RepositoryPaths.FindRepositoryRoot();
        var violations = new List<string>();
        for (var rootIndex = 0; rootIndex < ProductionSourceRoots.Length; rootIndex++)
        {
            var directory = Path.Join(root, ProductionSourceRoots[rootIndex]);
            _ = await Assert.That(Directory.Exists(directory)).IsTrue().Because($"Expected source root '{directory}'.");

            foreach (var path in ServerSourceFiles.EnumerateUnder(directory, true))
            {
                var masked = CsharpSourceMasker.Mask(await File.ReadAllTextAsync(path, cancellationToken));
                var scanned = 0;
                var line = 1;
                for (var match = NullLoggerPattern.Match(masked); match.Success; match = match.NextMatch())
                {
                    line += masked.AsSpan(scanned, match.Index - scanned).Count('\n');
                    scanned = match.Index;
                    violations.Add($"{path}({line}): '{match.Value}' is banned in production code; take the logger as a required argument.");
                }
            }
        }

        _ = await Assert.That(violations).IsEmpty().Because(string.Join(Environment.NewLine, violations));
    }

    /// <summary>Ensures static classes take no logger parameters apart from source-generated logging methods.</summary>
    [Test]
    public async Task StaticClassesShouldNotTakeLoggers()
    {
        var violations = Findings.Value.StaticClassParameters;

        _ = await Assert.That(violations.AsMemory()).IsEmpty().Because(string.Join(Environment.NewLine, violations.AsSpan()));
    }

    /// <summary>Ensures no static field, property or method holds or returns a logger.</summary>
    [Test]
    public async Task StaticMembersShouldNotHoldLoggers()
    {
        var violations = Findings.Value.StaticMembers;

        _ = await Assert.That(violations.AsMemory()).IsEmpty().Because(string.Join(Environment.NewLine, violations.AsSpan()));
    }
}
