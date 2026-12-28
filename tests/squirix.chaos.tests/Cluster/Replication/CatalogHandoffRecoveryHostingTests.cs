using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.IntegrationTests.Support;
using TUnit.Core;
using TUnit.Core.Enums;
using static Squirix.Server.IntegrationTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Checks range handoff recovery after leader loss, restart, and storage faults.</summary>
[ExecutionPriority(Priority.High)]
public sealed class CatalogHandoffRecoveryHostingTests : NodeIntegrationTestBase
{
    /// <summary>Both data leaders exit while the same range has a published prefix and a decided, unpublished tail.</summary>
    /// <param name="replicas">Voting replicas in each group.</param>
    /// <param name="targetFirst">Whether to stop the target leader first.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3, false)]
    [Arguments(3, true)]
    [Arguments(5, false)]
    [Arguments(5, true)]
    [Timeout(120_000)]
    public Task CursorSurvivesBothExitsBeforePublication(int replicas, bool targetFirst, CancellationToken token) =>
        RecoveryScenarios.CursorBeforePublishAsync(replicas, targetFirst, token);

    /// <summary>Retains the first batch and both acknowledged tails across separate source and target elections.</summary>
    /// <param name="replicas">The number of voting replicas in each data group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(200_000)]
    public Task CursorSurvivesBothLeaderExits(int replicas, CancellationToken token) => RecoveryScenarios.CursorExitAsync(replicas, token);

    /// <summary>Activates from surviving target WALs after the sealing volume disappears and the source loses quorum.</summary>
    /// <param name="replicas">Data group size.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(120_000)]
    public Task DecidedTargetSurvivesSealingVolumeLoss(int replicas, CancellationToken token) => RecoveryScenarios.SealingVolumeAsync(replicas, token);

    /// <summary>Stops one target leader around receipt import, both key writes and applied-prefix publication.</summary>
    /// <param name="prefix">Interruption point in the activation sequence.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    [Arguments(5)]
    [Timeout(60_000)]
    public Task FiveVoterTargetStopsDuringApply(int prefix, CancellationToken token) => RecoveryScenarios.FiveVoterApplyAsync(prefix, token);

    /// <summary>Races directed creates across the source fence and a five-voter election.</summary>
    /// <param name="both">Whether the stopped node leads both groups after the decision.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(180_000)]
    public Task FiveVotersFenceCompetingCreates(bool both, CancellationToken token) => RecoveryScenarios.CompetingCreatesAsync(both, token);

    /// <summary>Finishes a pending handoff after election and verifies recovery from a compacted target.</summary>
    /// <param name="loseSource">Whether the old source stops before the decision or the old target stops after it.</param>
    /// <param name="loseBoth">Whether one stopped host holds both participant leaderships after the decision.</param>
    /// <param name="large">Whether to rebuild more active data than the closed snapshot limit.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(true, false, false)]
    [Arguments(false, false, false)]
    [Arguments(false, true, false)]
    [Arguments(false, false, true)]
    [Timeout(170_000)]
    public Task HandoffContinuesAfterLeaderLoss(bool loseSource, bool loseBoth, bool large, CancellationToken token) =>
        RecoveryScenarios.LeaderLossAsync(loseSource, loseBoth, large, token);

    /// <summary>Restarts the whole cluster with a frozen handoff before or after its catalog decision.</summary>
    /// <param name="decided">Whether the decision is durable before stopping the hosts.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(130_000)]
    public Task HandoffResumesAfterSeedlessRestart(bool decided, CancellationToken token) => RecoveryScenarios.SeedlessAsync(decided, token);

    /// <summary>Resumes a multi-chunk handoff after losing the target leader and access to its volume.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(300_000)]
    public Task LargeStagingSurvivesTargetDiskLoss(CancellationToken token) => RecoveryScenarios.TargetDiskLossAsync(token);

    /// <summary>A fresh learner restores the compacted destination after its original source leader has lost its disk.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(300_000)]
    public Task LearnerRestoresLargeMovedSlot(CancellationToken token) => RecoveryScenarios.LearnerAsync(token);

    /// <summary>Recovers a published prefix and a fenced tail after every voter restarts without genesis.</summary>
    /// <param name="decided">Whether the tail decision is durable before shutdown.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(155_000)]
    public Task RestartWithPartialCursor(bool decided, CancellationToken token) => RecoveryScenarios.PartialCursorAsync(decided, token);

    /// <summary>Stops one target leader around receipt import, both key writes and applied-prefix publication.</summary>
    /// <param name="prefix">Interruption point in the activation sequence.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    [Arguments(5)]
    [Timeout(60_000)]
    public Task TargetVoterStopsDuringApply(int prefix, CancellationToken token) => RecoveryScenarios.TargetApplyAsync(prefix, token);

    /// <summary>Replays the original activation and chunk against the recovered target after a later acknowledged overwrite.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(155_000)]
    public Task ActivationReplayAfterSnapshot(CancellationToken token) => RecoveryScenarios.SnapshotReplayAsync(token);

    /// <summary>Data elects through a metadata outage while a previously frozen interval stays fenced.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(130_000)]
    public Task FrozenRangeSurvivesMetadataOutage(CancellationToken token) => RecoveryScenarios.MetadataOutageAsync(token);

    /// <summary>Delivers two previously successful replication replies after both participant groups elect new leaders.</summary>
    /// <param name="replicas">Data group size.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(130_000)]
    public Task LatePeerRepliesCannotRestoreAuthority(int replicas, CancellationToken token) => RecoveryScenarios.LatePeerRepliesAsync(replicas, token);

    /// <summary>Restarts every voter after target activation but before the catalog publishes the new owner.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(155_000)]
    public Task RestartBeforeActivationPublication(CancellationToken token) => RecoveryScenarios.BeforePublicationAsync(token);

    /// <summary>Restarts the whole RF3 cluster after a fourth member enters joint data voting.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(155_000)]
    public Task RestartDuringDataJointVoting(CancellationToken token) => RecoveryScenarios.DataJointAsync(token);

    /// <summary>Recovers an acknowledged target write when every voter restarts before source retirement.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(155_000)]
    public Task RestartWithPublishedCleanup(CancellationToken token) => RecoveryScenarios.AfterPublicationAsync(token);
}
