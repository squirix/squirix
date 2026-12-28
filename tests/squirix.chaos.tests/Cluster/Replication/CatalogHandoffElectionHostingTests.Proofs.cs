using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.ChaosTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Rejects mixed activation proofs from two sealed transfers after a target election.</summary>
    /// <param name="replicas">Voting replicas per data group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Category("ParallelHandoff")]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(180_000)]
    public Task ParallelProofsSurviveLeaderChanges(int replicas, CancellationToken token) => ParallelSlots.VerifyAsync(replicas, false, false, ParallelSchedule.Proofs, token);
}
