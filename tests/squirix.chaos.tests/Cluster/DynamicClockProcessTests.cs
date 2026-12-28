using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ChaosTests.Fixtures.ProcessHosting;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Core;
using TUnit.Core.Enums;
using TUnit.Core.Exceptions;

namespace Squirix.ChaosTests.Cluster;

/// <summary>Exercises a wall-clock step on the process that owns an activated range.</summary>
public sealed class DynamicClockProcessTests
{
    /// <summary>A fast leader must refuse uncertain expiry. Its successor preserves the acknowledged value until explicit deletion.</summary>
    /// <param name="replicas">The number of data voters per group.</param>
    /// <param name="token">The test cancellation token.</param>
    /// <exception cref="SkipTestException">The host cannot run the Linux clock fault.</exception>
    /// <exception cref="InvalidOperationException">The required chaos image lacks libfaketime.</exception>
    [Test]
    [Explicit]
    [RunOn(OS.Linux)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(160_000)]
    public Task ExpirySurvivesFastLeaderExit(int replicas, CancellationToken token)
    {
        LinuxChaos.Require(File.Exists(DynamicProcessNode.ClockLibraryPath), "Clock faults require libfaketime.");
        return DynamicProcessScenario.RunAsync(replicas, DynamicProcessScenario.Scenario.ExpiryClockFault, token);
    }
}
