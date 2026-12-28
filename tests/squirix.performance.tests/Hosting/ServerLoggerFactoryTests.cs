using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.PerformanceTests.Hosting;

/// <summary>Checks request logging allocations with default settings.</summary>
[Category("RequestAllocation")]
public sealed class ServerLoggerFactoryTests
{
    /// <summary>Opening and closing the default disabled request scope allocates no managed memory.</summary>
    [Test]
    [Explicit]
    public async Task DisabledRequestScopeAllocatesNothing()
    {
        const int iterations = 1_000;
        using var directory = new TempDirectory("squirix-scope-allocation");
        using var settings = new ServerLoggingSettings(Path.Join(directory, "defaults.json"), directory, "Production");
        using IServerLoggerFactory factory = new ServerLoggerFactory(settings, static _ => { });
        var correlation = new ServerCallCorrelation(factory.CreateLogger<ServerCallCorrelation>(), "node-a");
        ExerciseScope(correlation, iterations);

        var before = GC.GetAllocatedBytesForCurrentThread();
        ExerciseScope(correlation, iterations);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        _ = await Assert.That(allocated).IsEqualTo(0L);
    }

    private static void ExerciseScope(ServerCallCorrelation correlation, int iterations)
    {
        for (var iteration = 0; iteration < iterations; iteration++)
            correlation.LogResult(correlation.CreateLogScope("/cache/GetValue", null), default);
    }
}
