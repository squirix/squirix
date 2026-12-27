using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.IntegrationTests.Support;
using TUnit.Core;
using TUnit.Core.Enums;
using static Squirix.Server.IntegrationTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks range handoff recovery after leader loss, restart, and storage faults.</summary>
[ExecutionPriority(Priority.High)]
public sealed class CatalogHandoffRecoveryHostingTests : NodeIntegrationTestBase
{
    /// <summary>Replays the original activation and chunk against the recovered target after a later acknowledged overwrite.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task ActivationReplayAfterSnapshot(CancellationToken token) => RecoveryScenarios.SnapshotReplayAsync(token);

    /// <summary>Data elects through a metadata outage while a previously frozen interval stays fenced.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(130_000)]
    public Task FrozenRangeSurvivesMetadataOutage(CancellationToken token) => RecoveryScenarios.MetadataOutageAsync(token);

    /// <summary>Delivers two previously successful replication replies after both participant groups elect new leaders.</summary>
    /// <param name="replicas">Data group size.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(130_000)]
    public Task LatePeerRepliesCannotRestoreAuthority(int replicas, CancellationToken token) => RecoveryScenarios.LatePeerRepliesAsync(replicas, token);

    /// <summary>Restarts every voter after target activation but before the catalog publishes the new owner.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task RestartBeforeActivationPublication(CancellationToken token) => RecoveryScenarios.BeforePublicationAsync(token);

    /// <summary>Restarts the whole RF3 cluster after a fourth member enters joint data voting.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task RestartDuringDataJointVoting(CancellationToken token) => RecoveryScenarios.DataJointAsync(token);

    /// <summary>Recovers an acknowledged target write when every voter restarts before source retirement.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task RestartWithPublishedCleanup(CancellationToken token) => RecoveryScenarios.AfterPublicationAsync(token);
}
