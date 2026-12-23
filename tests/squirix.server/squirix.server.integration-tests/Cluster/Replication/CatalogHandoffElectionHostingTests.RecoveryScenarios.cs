using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    internal static class RecoveryScenarios
    {
        internal static Task BeforePublicationAsync(CancellationToken token) =>
            Handoff.RunHandoffAsync(default, token, replicas: 5, interruption: (RestartPoint.Activated, null));

        internal static Task AfterPublicationAsync(CancellationToken token) =>
            Handoff.RunHandoffAsync(default, token, replicas: 5, interruption: (RestartPoint.Published, null));

        internal static Task LeaderLossAsync(bool loseSource, bool loseBoth, bool large, CancellationToken token) =>
            Handoff.RunHandoffAsync((loseSource, loseBoth, large, false), token);

        internal static Task TargetDiskLossAsync(CancellationToken token) =>
            Handoff.RunHandoffAsync((false, false, false, true), token);

        internal static Task MetadataOutageAsync(CancellationToken token) => MetadataOutage.VerifyAsync(token);

        internal static Task SeedlessAsync(bool decided, CancellationToken token) => FullRestart.VerifyAsync(decided, token);

        internal static Task LatePeerRepliesAsync(int replicas, CancellationToken token) =>
            Handoff.RunHandoffAsync((false, true, false, false), token, new ReplicaNetworkFaults(), replicas);

        internal static Task SnapshotReplayAsync(CancellationToken token) => FullRestart.VerifyAsync(true, token, true);

        internal static Task CompetingCreatesAsync(bool both, CancellationToken token) =>
            Handoff.RunHandoffAsync((!both, both, false, false), token, replicas: 5);

        internal static Task TargetApplyAsync(int prefix, CancellationToken token) =>
            FullRestart.RunInterruptedApplyAsync(3, prefix, token);

        internal static Task FiveVoterApplyAsync(int prefix, CancellationToken token) =>
            FullRestart.RunInterruptedApplyAsync(5, prefix, token);

        internal static Task CursorExitAsync(int replicas, CancellationToken token) =>
            Handoff.RunHandoffAsync(default, token, replicas: replicas, cursor: CursorSchedule.AfterPublication);

        internal static Task PartialCursorAsync(bool decided, CancellationToken token) =>
            Handoff.RunHandoffAsync(default, token, replicas: 5, cursor: decided ? CursorSchedule.RestartDecided : CursorSchedule.RestartFrozen);

        internal static Task SealingVolumeAsync(int replicas, CancellationToken token) =>
            Handoff.RunHandoffAsync(default, token, new ReplicaNetworkFaults(), replicas, interruption: (RestartPoint.SealingLeader, null));

        internal static Task CursorBeforePublishAsync(int replicas, bool targetFirst, CancellationToken token)
        {
            var schedule = targetFirst ? CursorSchedule.TargetFirst : CursorSchedule.SourceFirst;
            return replicas == 3
                ? CursorHandoff.RunExpandedAsync(schedule, token)
                : Handoff.RunHandoffAsync(default, token, replicas: replicas, cursor: schedule);
        }

        internal static Task LearnerAsync(CancellationToken token) => LargeBootstrap.VerifyAsync(token);

        internal static Task DataJointAsync(CancellationToken token) => DataJoint.RunAsync(token);
    }
}
