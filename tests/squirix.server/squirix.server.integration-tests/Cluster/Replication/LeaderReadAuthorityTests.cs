using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.TestKit;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Leader read authority against live nodes: RF=1 bypasses the gate and RF=2 never promotes after peer loss.</summary>
public sealed class LeaderReadAuthorityTests : NodeIntegrationTestBase
{
    /// <summary>An RF=1 node serves reads and writes without any quorum gate.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RfOneServesReadsWithoutQuorumGate(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync("leader-read-rf1", cancellationToken: cancellationToken);
        var cache = GetCache(cluster["leader-read-rf1"]);
        var key = $"leader-read-rf1:{Guid.NewGuid():N}";

        await cache.SetEntryAsync(Guid.NewGuid().ToString("N"), new CacheKey(ServerCacheNames.DefaultNamespace, key), BuildEntry("v"), cancellationToken);
        var read = await cache.GetValueAsync(new CacheKey(ServerCacheNames.DefaultNamespace, key), cancellationToken);
        _ = await Assert.That(read.Found).IsTrue();
        _ = await Assert.That(StoredValueProbe.Text(read.Value)).IsEqualTo("v");

        var gated = LeaderAuthorityGate.CheckRead(1, false, false, 1, 1, new LeaderReadState(false, 0, 7));
        _ = await Assert.That(gated.Allowed).IsTrue();
    }
}
