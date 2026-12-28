using System.Threading;
using System.Threading.Tasks;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Elects new serving authorities while a real three-log handoff is still pending.</summary>
public sealed partial class CatalogHandoffElectionHostingTests : NodeIntegrationTestBase
{
    /// <summary>Finishes one slot while another is fenced, replacing catalog, source and target leaders before cold recovery.</summary>
    /// <param name="replicas">Voting replicas per data group.</param>
    /// <param name="reverse">Whether the second selected slot is held instead of the first.</param>
    /// <param name="targetFirst">Whether to replace the target leader before the source leader.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Category("ParallelHandoff")]
    [Explicit]
    [Arguments(3, false, false)]
    [Arguments(3, false, true)]
    [Arguments(3, true, false)]
    [Arguments(3, true, true)]
    [Arguments(5, false, false)]
    [Arguments(5, false, true)]
    [Arguments(5, true, false)]
    [Arguments(5, true, true)]
    [Timeout(300_000)]
    public Task ParallelSlotsSurviveLeaderChanges(int replicas, bool reverse, bool targetFirst, CancellationToken token) =>
        ParallelSlots.VerifyAsync(replicas, reverse, targetFirst, ParallelSchedule.Slots, token);
}
