using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Recovers two in-flight slots with a single worker permit and a stalled activation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(90_000)]
    public Task ParallelWorkersSurviveLeaderChanges(CancellationToken token) =>
        ParallelSlots.VerifyAsync(5, false, false, ParallelSchedule.Worker, token);
}
