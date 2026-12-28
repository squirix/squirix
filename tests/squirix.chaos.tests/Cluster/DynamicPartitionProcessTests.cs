using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ChaosTests.Fixtures.ProcessHosting;
using TUnit.Core;
using TUnit.Core.Enums;
using TUnit.Core.Exceptions;

namespace Squirix.ChaosTests.Cluster;

/// <summary>Verifies that an admitted primary kept alive behind an OS peer partition cannot return a stale value or acknowledge a write.</summary>
public sealed class DynamicPartitionProcessTests
{
    /// <summary>Verifies both data quorum boundaries through the existing private TCP listeners without OS firewall access.</summary>
    /// <param name="replicas">The number of voters per data group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [RunOn(OS.Linux)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(160_000)]
    public Task AdmittedLeaderBehindPeerProxy(int replicas, CancellationToken token) =>
        DynamicProcessScenario.RunAsync(replicas, DynamicProcessScenario.Scenario.AdmittedProxyPartition, token);

    /// <summary>A higher-term original voter holds the only authority while the admitted primary's peer sockets are partitioned.</summary>
    /// <param name="replicas">The number of voters per data group.</param>
    /// <param name="token">The test cancellation token.</param>
    /// <exception cref="SkipTestException">The host is outside a Linux container.</exception>
    /// <exception cref="InvalidOperationException">The required chaos container is unavailable.</exception>
    [Test]
    [Explicit]
    [RunOn(OS.Linux)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(160_000)]
    public Task AdmittedLeaderLosesAuthority(int replicas, CancellationToken token)
    {
        LinuxChaos.Require(File.Exists("/.dockerenv"), "Peer firewall tests require a Linux chaos container.");
        return DynamicProcessScenario.RunAsync(replicas, DynamicProcessScenario.Scenario.AdmittedPeerPartition, token);
    }
}
