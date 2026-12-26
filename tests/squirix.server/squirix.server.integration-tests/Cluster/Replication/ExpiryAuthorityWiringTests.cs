using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Verifies expiry authority and opt-in worker selection.</summary>
public sealed class ExpiryAuthorityWiringTests : NodeIntegrationTestBase
{
    /// <summary>A foundation-only host keeps expiring on its local clock with the optional local worker.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FoundationKeepsLocalClock(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(
            "node-a",
            "node-b",
            new IntegrationStartOptions { FoundationOnly = true, ExpirationSweepInterval = TimeSpan.FromMilliseconds(250) },
            cancellationToken);

        await AssertWiringAsync(cluster["node-a"], CacheExpiryAuthority.LocalClock, false);
    }

    /// <summary>An RF=1 host keeps expiring on its local clock with the optional local worker.</summary>
    /// <param name="enabled">Whether to enable the background worker.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RfOneKeepsLocalClock(bool enabled, CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(
            "n1",
            new IntegrationStartOptions { EnableReplication = false, ExpirationSweepInterval = enabled ? TimeSpan.FromMilliseconds(250) : null },
            cancellationToken);

        await AssertWiringAsync(cluster["n1"], CacheExpiryAuthority.LocalClock, false, enabled);
    }

    /// <summary>An activated RF=2 host leaves expiry to committed records and runs the leader sweep.</summary>
    /// <param name="enabled">Whether to enable the background worker.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RfTwoUsesCommittedRecords(bool enabled, CancellationToken cancellationToken)
    {
        await using var cluster = CreateCluster([new ClusterNode("n1", GetNextHttpUri()), new ClusterNode("n2", GetNextHttpUri())]);
        var options = new IntegrationStartOptions
        {
            ReplicaCount = 2,
            UsePersistence = true,
            EnableReplication = true,
            ExpirationSweepInterval = enabled ? TimeSpan.FromMilliseconds(250) : null,
            ExtraScope = "rf2-expiry-authority",
        };
        var host = await cluster.StartNodeAsync("n1", options, cancellationToken);

        await AssertWiringAsync(host, CacheExpiryAuthority.CommittedRecords, true, enabled);
    }

    private static async Task AssertWiringAsync(ITestNodeHost host, CacheExpiryAuthority expected, bool replica, bool enabled = true)
    {
        var sweepRegistered = false;
        var localSweepRegistered = false;
        foreach (var service in host.GetServices<INodeService>())
        {
            sweepRegistered |= service is ReplicaExpirationSweepService;
            localSweepRegistered |= service is LocalExpirationSweepService;
        }

        _ = await Assert.That(host.GetRequiredService<CacheExpiryAuthority>()).IsEqualTo(expected);
        _ = await Assert.That(sweepRegistered).IsEqualTo(replica && enabled);
        _ = await Assert.That(localSweepRegistered).IsEqualTo(!replica && enabled);
    }
}
