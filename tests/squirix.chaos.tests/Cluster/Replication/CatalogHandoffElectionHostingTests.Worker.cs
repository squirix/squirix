using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.ChaosTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Recovers two in-flight slots with a single worker permit and a stalled activation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Category("ParallelHandoff")]
    [Explicit]
    [Timeout(90_000)]
    public Task ParallelWorkersSurviveLeaderChanges(CancellationToken token) => ParallelSlots.VerifyAsync(5, false, false, ParallelSchedule.Worker, token);
}
