using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>The host gives its replica group logs the idempotency window of the replication policy, not the follower log defaults.</summary>
public sealed class GroupIdempotencyCapacityTests : NodeIntegrationTestBase
{
    /// <summary>The owned group log of a started RF=3 node holds as many outcomes as the policy hashed into the topology fingerprint.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task GroupLogUsesPolicyCapacity(CancellationToken cancellationToken)
    {
        var options = new IntegrationStartOptions { ReplicaCount = 3, UsePersistence = true, CleanTestDir = true, ExtraScope = "group-idempotency-capacity" };
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", options, cancellationToken);

        var served = cluster["node-a"].GetRequiredService<ReplicaGroupRegistry>().TryGetLog("node-a", out var log);

        _ = await Assert.That(served).IsTrue();
        _ = await Assert.That(log!.Idempotency.Capacity).IsEqualTo(PolicyOptions.RfIdempotencyMaxInFlightRecords);
        _ = await Assert.That(log.Idempotency.Retention).IsEqualTo(TimeSpan.FromTicks(PolicyOptions.RfIdempotencyRetentionTicks));
        _ = await Assert.That(log.Idempotency.MinRetention).IsEqualTo(TimeSpan.FromTicks(PolicyOptions.RfIdempotencyMinRetentionTicks));
        _ = await Assert.That(log.Idempotency.MaxOutcomeBytes).IsEqualTo(PolicyOptions.RfIdempotencyMaxOutcomeBytes);

        // The snapshot keeps room for the largest outcome one replication message can carry above the byte bound.
        _ = await Assert.That(PolicyOptions.ClosedSnapshotMaxBytes - log.Idempotency.MaxOutcomeBytes >= PolicyOptions.ClosedMessageMaxBytes).IsTrue();
    }
}
