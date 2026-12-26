using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Rejects mixed activation proofs from two sealed transfers after a target election.</summary>
    /// <param name="replicas">Voting replicas per data group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(180_000)]
    public Task ParallelProofsSurviveLeaderChanges(int replicas, CancellationToken token) =>
        ParallelSlots.VerifyAsync(replicas, false, false, ParallelSchedule.Proofs, token);
}
