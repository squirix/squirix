using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using TUnit.Core.Enums;
using static Squirix.Server.IntegrationTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

[ExecutionPriority(Priority.High)]
public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Retries an opposing claim across elections while an independent transfer remains frozen on RF5.</summary>
    /// <param name="replicas">Voting replicas per data group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(300_000)]
    public Task ParallelGroupsSurviveLeaderChanges(int replicas, CancellationToken token) => ParallelSlots.VerifyAsync(replicas, false, false, ParallelSchedule.Groups, token);
}
