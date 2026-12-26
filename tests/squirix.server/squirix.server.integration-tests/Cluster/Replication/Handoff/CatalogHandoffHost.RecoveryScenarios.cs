using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal static class RecoveryScenarios
    {
        internal static Task AfterPublicationAsync(CancellationToken token) =>
            TransferRunner.RunHandoffAsync(default, token, replicas: 5, interruption: (RestartPoint.Published, null));

        internal static Task BeforePublicationAsync(CancellationToken token) =>
            TransferRunner.RunHandoffAsync(default, token, replicas: 5, interruption: (RestartPoint.Activated, null));

        internal static Task CompetingCreatesAsync(bool both, CancellationToken token) => TransferRunner.RunHandoffAsync(new ScenarioOptions(!both, both), token, replicas: 5);

        internal static Task CursorBeforePublishAsync(int replicas, bool targetFirst, CancellationToken token)
        {
            var schedule = targetFirst ? CursorSchedule.TargetFirst : CursorSchedule.SourceFirst;
            return replicas == 3 ? CursorHandoff.RunExpandedAsync(schedule, token) : TransferRunner.RunHandoffAsync(default, token, replicas: replicas, cursor: schedule);
        }

        internal static Task CursorExitAsync(int replicas, CancellationToken token) =>
            TransferRunner.RunHandoffAsync(default, token, replicas: replicas, cursor: CursorSchedule.AfterPublication);

        internal static Task DataJointAsync(CancellationToken token) => DataJoint.RunAsync(token);

        internal static Task FiveVoterApplyAsync(int prefix, CancellationToken token) => FullRestart.RunInterruptedApplyAsync(5, prefix, token);

        internal static Task LatePeerRepliesAsync(int replicas, CancellationToken token) => TransferRunner.RunHandoffAsync(
            new ScenarioOptions(LoseBoth: true),
            token,
            new ReplicaNetworkFaults(),
            replicas);

        internal static Task LeaderLossAsync(bool loseSource, bool loseBoth, bool large, CancellationToken token) =>
            TransferRunner.RunHandoffAsync(new ScenarioOptions(loseSource, loseBoth, large), token);

        internal static Task LearnerAsync(CancellationToken token) => LargeBootstrap.VerifyAsync(token);

        internal static Task MetadataOutageAsync(CancellationToken token) => MetadataOutage.VerifyAsync(token);

        internal static Task PartialCursorAsync(bool decided, CancellationToken token) => TransferRunner.RunHandoffAsync(
            default,
            token,
            replicas: 5,
            cursor: decided ? CursorSchedule.RestartDecided : CursorSchedule.RestartFrozen);

        internal static Task SealingVolumeAsync(int replicas, CancellationToken token) => TransferRunner.RunHandoffAsync(
            default,
            token,
            new ReplicaNetworkFaults(),
            replicas,
            interruption: (RestartPoint.SealingLeader, null));

        internal static Task SeedlessAsync(bool decided, CancellationToken token) => FullRestart.VerifyAsync(decided, token);

        internal static Task SnapshotReplayAsync(CancellationToken token) => FullRestart.VerifyAsync(true, token, true);

        internal static Task TargetApplyAsync(int prefix, CancellationToken token) => FullRestart.RunInterruptedApplyAsync(3, prefix, token);

        internal static Task TargetDiskLossAsync(CancellationToken token) => TransferRunner.RunHandoffAsync(new ScenarioOptions(LoseVolume: true), token);
    }
}
