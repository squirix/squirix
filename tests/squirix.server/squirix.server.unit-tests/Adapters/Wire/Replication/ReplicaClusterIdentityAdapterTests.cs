using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Adapters.Wire.Replication;

/// <summary>Checks cluster identity binding on the authenticated dynamic replica listener.</summary>
public sealed class ReplicaClusterIdentityAdapterTests : ServerUnitTestBase
{
    /// <summary>Authenticated peers cannot read dynamic replica progress using another cluster or generation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task DynamicStatusChecksClusterIdentity(CancellationToken token)
    {
        await using var follower = await FollowerAdapterHost.CreateFollowerScopeAsync("group", true, null, null, token, cluster: (true, null));
        var header = follower.Header;
        var request = new GetReplicaStatusRequest { Header = header };
        var original = header.TopologyFingerprint;
        header.TopologyFingerprint = new byte[32];
        var foreign = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            follower.Adapter.GetReplicaStatusAsync(request, follower.Context),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);
        _ = await Assert.That(foreign.StatusCode).IsEqualTo(FrameStatus.FailedPrecondition);
        header.TopologyFingerprint = original;
        header.ConfigurationGeneration++;
        var stale = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            follower.Adapter.GetReplicaStatusAsync(request, follower.Context),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);
        _ = await Assert.That(stale.StatusCode).IsEqualTo(FrameStatus.FailedPrecondition);

        header.ConfigurationGeneration--;
        var status = await follower.Adapter.GetReplicaStatusAsync(request, follower.Context);
        _ = await Assert.That((status.Readiness, status.RefusalCode)).IsEqualTo(("ready", string.Empty));
    }
}
